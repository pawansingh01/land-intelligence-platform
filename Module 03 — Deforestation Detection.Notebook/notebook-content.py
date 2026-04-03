# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7c38a3a5-7209-4b34-9c22-7c75b725d4db",
# META       "default_lakehouse_name": "geospatial_borneo",
# META       "default_lakehouse_workspace_id": "27c82cd6-c708-47d0-a4bf-672d6f3ac766",
# META       "known_lakehouses": [
# META         {
# META           "id": "7c38a3a5-7209-4b34-9c22-7c75b725d4db"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

%pip install rasterio geopandas --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 0 - Load Configuration from Cache**

# CELL ********************

# ============================================================
# Load Configuration from Cache
# ============================================================
# Load all configuration variables from config_cache Delta table
# created in 00_Config. No need to re-run 00_Config.
# ============================================================

import json

config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

# Decode JSON strings back to original types
BBOX = json.loads(config['BBOX'])
YEARS = json.loads(config['YEARS'])

# Assign variables needed by Module 02
PLATFORM_NAME = config['PLATFORM_NAME']
CLIENT_NAME = config['CLIENT_NAME']
REGION_LABEL = config['REGION_LABEL']
PROCESSED_PATH = config['PROCESSED_PATH']
MAP_LAYERS_PATH = config['MAP_LAYERS_PATH']
region_slug = config['region_slug']
AREA_CONVERSION = config['AREA_CONVERSION']
AREA_UNIT = config['AREA_UNIT']
UTM_CRS = config['UTM_CRS']
YEAR_START = config['YEAR_START']
YEAR_END = config['YEAR_END']
LAYER_NDVI = config['LAYER_NDVI']
SEARCH_MONTHS_START = config['SEARCH_MONTHS_START']
SEARCH_MONTHS_END = config['SEARCH_MONTHS_END']
MAX_CLOUD_PCT = config['MAX_CLOUD_PCT']
OVERVIEW_LEVEL = config['OVERVIEW_LEVEL']
MAP_CENTER_LON = config['MAP_CENTER_LON']
MAP_CENTER_LAT = config['MAP_CENTER_LAT']
HANSEN_YEAR_START = config['HANSEN_YEAR_START']
HANSEN_YEAR_END = config['HANSEN_YEAR_END']

# Verify/derive UTM CRS
# ============================================================
# Sensor: Sentinel-2 L2A (2016+), Landsat-8 (2013-2015), Landsat-7 (2000-2012)
# Outputs:
# /processed/{slug}_ndvi_{year}.tif (float32 UTM)
# /map_layers/{slug}_ndvi_{year}_rgb.tif (RGB COG EPSG:3857)
# Delta table: ndvi_stats
# ============================================================
utm_zone = int((MAP_CENTER_LON + 180) / 6) + 1
utm_epsg = 32600 + utm_zone if MAP_CENTER_LAT >= 0 else 32700 + utm_zone
UTM_CRS = f'EPSG:{utm_epsg}'

print('✓ Configuration loaded from cache')
print(f'Region: {REGION_LABEL}')
print(f'BBOX: {BBOX}')
print(f'UTM_CRS: {UTM_CRS}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Import Libraries**

# CELL ********************

import numpy as np
import pandas as pd
import rasterio
import rasterio.merge
from rasterio.windows import from_bounds as window_from_bounds
from rasterio.features import shapes as rasterio_shapes
import geopandas as gpd
from shapely.geometry import shape
import matplotlib.pyplot as plt
import os, warnings
warnings.filterwarnings('ignore')

print('Imports OK')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Hansen Tile Helpers**

# CELL ********************

# ============================================================
# Hansen Global Forest Change v1.11 Helper Functions
# ============================================================
# Hansen GFC data is stored as 10x10 degree tiles on Google Cloud Storage
# Each tile contains:
#   - lossyear: Year of forest loss (0 = no loss, 1-23 = year 2001-2023)
#   - treecover2000: Forest cover in year 2000 (0-100%)
# We use windowed reads to extract only data within our study area BBOX
# This avoids downloading entire tiles, saving bandwidth and time.
# ============================================================

HANSEN_BASE = ('https://storage.googleapis.com/earthenginepartners-hansen/'
'GFC-2023-v1.11/Hansen_GFC-2023-v1.11')

def get_hansen_tiles(bbox):
    min_lon, min_lat, max_lon, max_lat = bbox
    tiles = []
    for lat_bot in range(int(np.floor(min_lat/10))*10,
    int(np.ceil(max_lat/10))*10, 10):
        lat_top = lat_bot + 10
        lat_str = f'{lat_top:02d}N' if lat_top>0 else ('00N' if lat_top==0
        else f'{abs(lat_top):02d}S')
        for lon_l in range(int(np.floor(min_lon/10))*10,
        int(np.ceil(max_lon/10))*10, 10):
            lon_str = f'{lon_l:03d}E' if lon_l>=0 else f'{abs(lon_l):03d}W'
            tiles.append(f'{lat_str}_{lon_str}')
    return tiles

def read_hansen_layer(layer, tiles, bbox):
    from rasterio.io import MemoryFile
    datasets, mfiles = [], []
    for tile in tiles:
        url = f'/vsicurl/{HANSEN_BASE}_{layer}_{tile}.tif'
        try:
            with rasterio.open(url) as src:
                win = window_from_bounds(*bbox, src.transform)
                win = win.intersection(
                rasterio.windows.Window(0,0,src.width,src.height))
                if win.width<=0 or win.height<=0:
                    print(f' {tile}: no overlap'); continue
                data = src.read(1, window=win)
                tf = src.window_transform(win)
                mf = MemoryFile()
                h,w = data.shape
                with mf.open(driver='GTiff',height=h,width=w,count=1,
                dtype=data.dtype,crs=src.crs,transform=tf,
                nodata=src.nodata) as ds:
                    ds.write(data,1)
                mfiles.append(mf); datasets.append(mf.open())
                print(f' {tile}: {w}x{h}px')
        except Exception as e:
            print(f' {tile}: {e}')
    if not datasets: raise RuntimeError('No Hansen data found.')
    if len(datasets)==1:
        d = datasets[0]
        arr = d.read(1); tf = d.transform; crs = d.crs
        d.close(); mfiles[0].close()
        return arr,tf,crs
    merged,tf = rasterio.merge.merge(datasets)
    crs = datasets[0].crs
    for d in datasets: d.close()
    for mf in mfiles: mf.close()
    return merged[0],tf,crs

tiles = get_hansen_tiles(BBOX)
print(f'Tiles needed: {tiles}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 - Download Hansen Data**

# CELL ********************

# ============================================================
# Download Hansen Data from Google Cloud Storage
# ============================================================
# This cell reads two Hansen layers:
#   1. lossyear: Year of forest loss (2001-2023)
#   2. treecover2000: Forest canopy cover in year 2000 (0-100%)
# We use windowed reads to fetch only data within our BBOX
# This avoids downloading entire 10x10 degree tiles.
# ============================================================

print('Reading lossyear...')
lossyear_data, lossyear_tf, hansen_crs = read_hansen_layer('lossyear',
tiles, BBOX)

print('Reading treecover2000...')
treecover_data, treecover_tf, _ = read_hansen_layer('treecover2000',
tiles, BBOX)

print(f'Shape: {lossyear_data.shape}')
print(f'Loss years present: {np.unique(lossyear_data[lossyear_data>0])}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 - Save Raw Hansen Rasters**

# CELL ********************

# ============================================================
# Save Hansen Rasters to Lakehouse
# ============================================================
# Save the raw Hansen layers as GeoTIFF files for reference
# and future use. These are lossless analytical rasters.
# ============================================================

def save_raster(data, tf, crs, path, dtype='uint8', nodata=255):
    with rasterio.open(path, 'w', driver='GTiff',
    height=data.shape[0], width=data.shape[1],
    count=1, dtype=dtype, crs=crs, transform=tf,
    nodata=nodata, compress='LZW') as dst:
        dst.write(data.astype(dtype), 1)

lossyear_path = f'{PROCESSED_PATH}/{region_slug}_hansen_lossyear.tif'
treecover_path = f'{PROCESSED_PATH}/{region_slug}_hansen_treecover2000.tif'

save_raster(lossyear_data, lossyear_tf, hansen_crs, lossyear_path)
save_raster(treecover_data, treecover_tf, hansen_crs, treecover_path)

print(f'Saved: {lossyear_path}')
print(f'Saved: {treecover_path}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Compute Annual Deforestation Statistics**

# CELL ********************

# ============================================================
# Calculate Annual Deforestation Loss
# ============================================================
# This cell computes:
#   - Annual forest loss (hectares per year)
#   - Cumulative loss (total since 2000)
#   - Remaining forest (forest still standing)
#   - Loss as percentage of original forest
# Uses 30% canopy cover threshold to define "forest"
# ============================================================

FOREST_COVER_THRESHOLD = 30  # % canopy cover

forest_2000 = (treecover_data >= FOREST_COVER_THRESHOLD)
total_forest_px = int(np.sum(forest_2000))

lat_mid = (BBOX[1]+BBOX[3])/2
px_deg = abs(lossyear_tf.a)
px_m = px_deg * 111320 * np.cos(np.radians(lat_mid))
px_area_ha = (px_m**2) / 10000

rows, cumul = [], 0.0

for year in range(max(YEAR_START, HANSEN_YEAR_START), min(YEAR_END, HANSEN_YEAR_END)+1):
    code_ = year - 2000
    loss_px = int(np.sum((lossyear_data==code_) & forest_2000))
    loss_ha = loss_px * px_area_ha * AREA_CONVERSION
    cumul += loss_ha
    remain = max((total_forest_px*px_area_ha*AREA_CONVERSION)-cumul, 0)
    rows.append({'platform':PLATFORM_NAME,'client':CLIENT_NAME,
    'region':REGION_LABEL,'year':year,
    'annual_loss_ha':round(loss_ha,2),
    'cumulative_loss_ha':round(cumul,2),
    'forest_remaining_ha':round(remain,2),
    'area_unit':AREA_UNIT,
    'annual_loss_pct':round((loss_ha/max(total_forest_px*px_area_ha*AREA_CONVERSION,1))*100,4)})

deforestation_df = pd.DataFrame(rows)

print(deforestation_df[['year','annual_loss_ha','cumulative_loss_ha']].to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 7 - Build Deforestation GeoJSON**

# CELL ********************

# ============================================================
# Convert Forest Loss Raster to Vector Polygons
# ============================================================
# This cell converts raster loss pixels to polygon geometries
# for visualization in Fabric Maps. Filters by minimum size (0.5 ha).
# ============================================================

def raster_to_polygons(data, mask, tf, crs, year, min_ha=0.5):
    geoms = []
    for gd, val in rasterio_shapes(mask.astype(np.uint8), transform=tf):
        if val==1:
            geom = shape(gd)
            area_ha = geom.area*(111320**2)/10000
            if area_ha >= min_ha:
                geoms.append({'geometry':geom,'year':year,
                'area_ha':round(area_ha*AREA_CONVERSION,4),
                'area_unit':AREA_UNIT,'loss_class':'Deforestation'})
    if not geoms: return None
    return gpd.GeoDataFrame(geoms,crs=crs).to_crs('EPSG:4326')

gdfs = []
for year in YEARS:
    if year<2001 or year>2023: continue
    mask = (lossyear_data==(year-2000)) & forest_2000
    if not np.any(mask): continue
    gdf = raster_to_polygons(lossyear_data, mask, lossyear_tf,
    str(hansen_crs), year)
    if gdf is not None:
        gdfs.append(gdf)
        print(f' {year}: {len(gdf):,} polygons | {gdf["area_ha"].sum():,.0f} {AREA_UNIT}')

if gdfs:
    out = gpd.pd.concat(gdfs, ignore_index=True)
    gj = f'{MAP_LAYERS_PATH}/{region_slug}_deforestation.geojson'
    out.to_file(gj, driver='GeoJSON')
    print(f'Saved: {gj}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 8 - Write Delta Table**

# CELL ********************

# ============================================================
# Save Deforestation Statistics to Delta Table
# ============================================================
# This cell writes the annual deforestation statistics
# (annual loss, cumulative loss, forest remaining) to a Delta table
# for use in Power BI dashboards and reports.
# ============================================================

spark.createDataFrame(deforestation_df).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true') \
.saveAsTable('deforestation_stats')

print(f'deforestation_stats written: {len(deforestation_df)} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 9 - Validation**

# CELL ********************

# ============================================================
# Validate Module 03 Outputs
# ============================================================
# This cell checks that all required output files exist:
#   1. Hansen lossyear raster
#   2. Hansen treecover2000 raster
#   3. Deforestation GeoJSON (for Fabric Maps)
# Raises error if any file is missing.
# ============================================================

checks = [lossyear_path, treecover_path,
f'{MAP_LAYERS_PATH}/{region_slug}_deforestation.geojson']

fails = [p for p in checks if not os.path.exists(p)]

for f in fails: print(f'MISSING: {f}')

if fails: raise RuntimeError('Module 03 validation failed.')

print(f'Module 03 complete.')
print(f'Total loss: {deforestation_df["cumulative_loss_ha"].iloc[-1]:,.0f} {AREA_UNIT}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
