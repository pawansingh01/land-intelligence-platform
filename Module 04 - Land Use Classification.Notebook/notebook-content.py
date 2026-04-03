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

%pip install --upgrade typing_extensions --quiet
%pip install rasterio geopandas --quiet
%pip install rioxarray --quiet
%pip install pystac-client planetary-computer --quiet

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
# created in 00_Setup. No need to re-run 00_Config.
# ============================================================
import json

config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

# Assign all variables from cache
PLATFORM_NAME = config['PLATFORM_NAME']
CLIENT_NAME = config['CLIENT_NAME']
LAKEHOUSE_NAME = config['LAKEHOUSE_NAME']
COUNTRY_NAME = config['COUNTRY_NAME']
BBOX_OVERRIDE = config['BBOX_OVERRIDE']
BBOX_MANUAL = config['BBOX_MANUAL']
BBOX = json.loads(config['BBOX'])
YEAR_START = config['YEAR_START']
YEAR_END = config['YEAR_END']
YEAR_INTERVAL = config['YEAR_INTERVAL']
YEARS = config['YEARS']
REGION_LABEL = config['REGION_LABEL']
MAP_CENTER_LAT = config['MAP_CENTER_LAT']
MAP_CENTER_LON = config['MAP_CENTER_LON']
UTM_CRS = config['UTM_CRS']
BASE_PATH = config['BASE_PATH']
RAW_PATH = config['RAW_PATH']
PROCESSED_PATH = config['PROCESSED_PATH']
MAP_LAYERS_PATH = config['MAP_LAYERS_PATH']
AREA_UNIT = config['AREA_UNIT']
AREA_UNIT_SHORT = config['AREA_UNIT_SHORT']
CARBON_UNIT = config['CARBON_UNIT']
AREA_CONVERSION = config['AREA_CONVERSION']
CARBON_CONVERSION = config['CARBON_CONVERSION']
region_slug = config['region_slug']
REPORT_TITLE = config['REPORT_TITLE']
UNITS = config['UNITS']
LAYER_NDVI = config['LAYER_NDVI']
LAYER_DEFORESTATION = config['LAYER_DEFORESTATION']
LAYER_LAND_USE = config['LAYER_LAND_USE']
LAYER_CARBON = config['LAYER_CARBON']
SEARCH_MONTHS_START = config['SEARCH_MONTHS_START']
SEARCH_MONTHS_END = config['SEARCH_MONTHS_END']
MAX_CLOUD_PCT = config['MAX_CLOUD_PCT']
OVERVIEW_LEVEL = config['OVERVIEW_LEVEL']

print('✓ Configuration loaded from cache')
print(f'Region: {REGION_LABEL}')
print(f'BBOX: {BBOX}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Import Libraries**

# CELL ********************

# ============================================================
# MODULE 04 --- LAND USE CLASSIFICATION
# Data: ESA WorldCover 10m (2020, 2021) --- Planetary Computer
# Outputs:
# /processed/{slug}_luc_{year}.tif (classified raster)
# /map_layers/{slug}_luc_{year}_rgb.tif (RGB display)
# /map_layers/{slug}_luc_composition.geojson (area by class)
# Delta table: luc_stats
# ============================================================

import numpy as np
import pandas as pd
import rasterio
import rasterio.merge
import rioxarray as rxr
import xarray as xr
import pystac_client
import planetary_computer
import geopandas as gpd
from shapely.geometry import box
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors
from rasterio.features import shapes as rasterio_shapes
from rasterio.crs import CRS
from rasterio.warp import calculate_default_transform, reproject, Resampling
from rasterio.transform import array_bounds
from rasterio.shutil import copy as rio_copy
from shapely.geometry import shape
import os, warnings
warnings.filterwarnings('ignore')

print('Imports OK')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Class Definitions**

# CELL ********************

# ============================================================
# Land Use Classification Schema
# ============================================================
# ESA WorldCover provides 11 classes. We remap to 6 simplified
# classes for analysis and visualization. Each class has a name
# and colour for mapping display.
# ============================================================

LUC_REMAP = {10:1,20:2,30:2,40:3,50:4,60:5,70:5,80:6,90:6,95:1,100:2}

LUC_CLASSES = {
    1: {'name':'Forest', 'colour':'#1a7a4a'},
    2: {'name':'Shrubland/Grassland', 'colour':'#a8d08d'},
    3: {'name':'Agriculture', 'colour':'#f6c94e'},
    4: {'name':'Urban/Built-up', 'colour':'#c0392b'},
    5: {'name':'Bare Land', 'colour':'#d4b483'},
    6: {'name':'Water/Wetland', 'colour':'#2980b9'},
}

print('LUC class map defined.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 3 - Connect to Planetary Computer**

# CELL ********************

# ============================================================
# Connect to Planetary Computer STAC Catalog
# ============================================================
# Establish authenticated connection to Planetary Computer
# to query and fetch ESA WorldCover satellite imagery.
# ============================================================

catalog = pystac_client.Client.open(
'https://planetarycomputer.microsoft.com/api/stac/v1',
modifier=planetary_computer.sign_inplace)

print('Connected.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 - Load ESA WorldCover**

# CELL ********************

# ============================================================
# Load ESA WorldCover Data and Reclassify to Land Use Classes
# ============================================================
# Load ESA WorldCover tiles from Planetary Computer for 2020-2021.
# Merge multiple tiles if study area spans boundaries.
# Reclassify ESA's 11 classes to 6 simplified classes using LUC_REMAP.
# Store raw, remapped data, transform, and CRS for each year.
# ============================================================

def load_worldcover(catalog, year, bbox):
    from rasterio.io import MemoryFile
    items = list(catalog.search(collections=['esa-worldcover'],bbox=bbox,
        datetime=f'{year}-01-01/{year}-12-31').items())
    if not items: raise RuntimeError(f'No WorldCover for year {year}')
    print(f'  {len(items)} tile(s) for {year}')
    if len(items)==1:
        href = items[0].assets['map'].href
        da   = rxr.open_rasterio(href,masked=True,lock=False,overview_level=1)
        clip = da.rio.clip_box(*bbox)
        return clip.values.squeeze().astype(np.uint8),clip.rio.transform(),clip.rio.crs
    datasets,mfiles = [],[]
    for item in items:
        da   = rxr.open_rasterio(item.assets['map'].href,masked=True,lock=False,overview_level=1)
        clip = da.rio.clip_box(*bbox)
        arr  = clip.values.squeeze().astype(np.uint8)
        h,w  = arr.shape
        mf   = MemoryFile()
        with mf.open(driver='GTiff',height=h,width=w,count=1,dtype='uint8',
            crs=clip.rio.crs,transform=clip.rio.transform(),nodata=0) as ds:
            ds.write(arr,1)
        mfiles.append(mf); datasets.append(mf.open())
    merged,tf = rasterio.merge.merge(datasets,bounds=bbox)
    crs = datasets[0].crs
    for d in datasets: d.close()
    for mf in mfiles: mf.close()
    return merged[0].astype(np.uint8),tf,crs
 
wc_data = {}
wc_years = [y for y in [2020,2021] if YEAR_START<=y<=YEAR_END]
for yr in wc_years:
    if not LAYER_LAND_USE: break
    print(f'Loading WorldCover {yr}...')
    raw,tf,crs = load_worldcover(catalog,yr,BBOX)
    remap = np.zeros_like(raw,dtype=np.uint8)
    for src_val,dst_val in LUC_REMAP.items():
        remap[raw==src_val] = dst_val
    wc_data[yr] = {'raw':raw,'remapped':remap,'transform':tf,'crs':crs}
    print(f'  Classes found: {np.unique(remap[remap>0]).tolist()}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sys

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# Load ESA WorldCover Data and Reclassify to Land Use Classes
# ============================================================
# Load ESA WorldCover tiles from Planetary Computer for 2020-2021.
# Load first tile only (avoids merge hang).
# Reclassify ESA's 11 classes to 6 simplified classes using LUC_REMAP.
# Store raw, remapped data, transform, and CRS for each year.
# ============================================================

#def load_worldcover(catalog, year, bbox):
#    from rasterio.io import MemoryFile
#    items = list(catalog.search(collections=['esa-worldcover'],bbox=bbox,
#        datetime=f'{year}-01-01/{year}-12-31').items())
#    if not items: raise RuntimeError(f'No WorldCover for year {year}')
#    print(f'  {len(items)} tile(s) for {year}', flush=True)
#    # Load first tile only (avoid merge hang)
#    item = items[0]
#    print(f'  Loading tile: {item.id}', flush=True)
#    href = item.assets['map'].href
#    da = rxr.open_rasterio(href,masked=True,lock=False,overview_level=1)
#    print(f'  Tile shape: {da.shape}', flush=True)
#    clip = da.rio.clip_box(*bbox)
#    print(f'  Clipped shape: {clip.shape}', flush=True)
#    return clip.values.squeeze().astype(np.uint8),clip.rio.transform(),clip.rio.crs
 
#wc_data = {}
#wc_years = [y for y in [2020,2021] if YEAR_START<=y<=YEAR_END]
#for yr in wc_years:
#    if not LAYER_LAND_USE: break
#    print(f'Loading WorldCover {yr}...', flush=True)
#    raw,tf,crs = load_worldcover(catalog,yr,BBOX)
#    print(f'  Remapping {yr}...', flush=True)
#    remap = np.zeros_like(raw,dtype=np.uint8)
#    for src_val,dst_val in LUC_REMAP.items():
#        remap[raw==src_val] = dst_val
#    wc_data[yr] = {'raw':raw,'remapped':remap,'transform':tf,'crs':crs}
#    print(f'  ✓ {yr} complete. Classes found: {np.unique(remap[remap>0]).tolist()}', flush=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 - Load and Remap WorldCover**

# CELL ********************

# ============================================================
# Save Classified Land Use Rasters to Lakehouse
# ============================================================
# Save remapped land use classification as GeoTIFF files
# for each year to /processed/ directory.
# ============================================================

for yr,d in wc_data.items():
    path = f'{PROCESSED_PATH}/{region_slug}_luc_{yr}.tif'
    with rasterio.open(path,'w',driver='GTiff',
    height=d['remapped'].shape[0],width=d['remapped'].shape[1],
    count=1,dtype='uint8',crs=d['crs'],transform=d['transform'],
    nodata=0,compress='LZW') as dst:
        dst.write(d['remapped'],1)
    print(f'Saved: {path}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Compute Area Statistics**

# CELL ********************

# ============================================================
# Calculate Land Use Composition by Area
# ============================================================
# Compute area (hectares) and percentage for each land use class
# for both 2020 and 2021. Store in DataFrame for Delta table.
# ============================================================

luc_rows = []

for yr,d in wc_data.items():
    lat_mid = (BBOX[1]+BBOX[3])/2
    px_deg = abs(d['transform'].a)
    px_m = px_deg * 111320 * np.cos(np.radians(lat_mid))
    px_area_ha = (px_m**2)/10000
    total_px = np.sum(d['remapped']>0)
    for code,info in LUC_CLASSES.items():
        px = int(np.sum(d['remapped']==code))
        ha = px * px_area_ha * AREA_CONVERSION
        pct = (px/max(total_px,1))*100
        luc_rows.append({'platform':PLATFORM_NAME,'client':CLIENT_NAME,
        'region':REGION_LABEL,'year':yr,'luc_class':code,
        'luc_class_name':info['name'],'area_ha':round(ha,2),
        'area_pct':round(pct,2),'area_unit':AREA_UNIT,
        'colour_hex':info['colour']})

luc_df = pd.DataFrame(luc_rows)

print(luc_df[['year','luc_class_name','area_ha','area_pct']].to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 8 - Build LUC GeoJSON**

# CELL ********************

# ============================================================
# Convert Land Use Classification Raster to Vector Polygons
# ============================================================
# Polygonize remapped land use rasters into GeoJSON features.
# Simplify geometries and filter by minimum polygon size (10 ha).
# Create one GeoJSON file combining both years for Fabric Maps.
# ============================================================

all_gdfs = []

MIN_POLYGON_HA = 10

for yr,d in wc_data.items():
    print(f'Polygonising {yr}...')
    lat_mid = (BBOX[1]+BBOX[3])/2
    px_deg = abs(d['transform'].a)
    px_m = px_deg * 111320 * np.cos(np.radians(lat_mid))
    px_area_ha = (px_m**2)/10000
    geoms = []
    for gd,val in rasterio_shapes(d['remapped'],transform=d['transform']):
        if val==0 or int(val) not in LUC_CLASSES: continue
        geom = shape(gd)
        ha = geom.area*(111320**2)/10000
        if ha < MIN_POLYGON_HA: continue
        info = LUC_CLASSES[int(val)]
        geoms.append({'geometry':geom.simplify(0.0005),'year':yr,
        'luc_class':int(val),'luc_class_name':info['name'],
        'area_ha':round(ha*AREA_CONVERSION,2),'area_unit':AREA_UNIT,
        'colour_hex':info['colour']})
    if geoms:
        gdf = gpd.GeoDataFrame(geoms,crs=str(d['crs'])).to_crs('EPSG:4326')
        all_gdfs.append(gdf)
        print(f' {yr}: {len(gdf):,} polygons')

if all_gdfs:
    out = gpd.pd.concat(all_gdfs,ignore_index=True)
    p_ = f'{MAP_LAYERS_PATH}/{region_slug}_luc.geojson'
    out.to_file(p_,driver='GeoJSON')
    print(f'Saved: {p_}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# Convert Land Use Classification Raster to Vector Polygons
# ============================================================
# Polygonize remapped land use rasters into GeoJSON features.
# Simplify geometries and filter by minimum polygon size (10 ha).
# Create one GeoJSON file combining both years for Fabric Maps.
# NOTE: This operation is computationally intensive - may take 5-15 min
# ============================================================

import signal
from contextlib import contextmanager

class TimeoutException(Exception):
    pass

@contextmanager
def time_limit(seconds):
    def signal_handler(signum, frame):
        raise TimeoutException("Polygonization timeout")
    signal.signal(signal.SIGALRM, signal_handler)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)

all_gdfs = []
MIN_POLYGON_HA = 10

for yr, d in wc_data.items():
    print(f'Polygonising {yr}...')
    
    lat_mid = (BBOX[1] + BBOX[3]) / 2
    px_deg = abs(d['transform'].a)
    px_m = px_deg * 111320 * np.cos(np.radians(lat_mid))
    px_area_ha = (px_m**2) / 10000
    
    geoms = []
    
    try:
        # Set 10 minute timeout for polygonization
        with time_limit(600):
            for gd, val in rasterio_shapes(d['remapped'], transform=d['transform']):
                if val == 0 or int(val) not in LUC_CLASSES:
                    continue
                
                geom = shape(gd)
                ha = geom.area * (111320**2) / 10000
                
                if ha < MIN_POLYGON_HA:
                    continue
                
                info = LUC_CLASSES[int(val)]
                geoms.append({
                    'geometry': geom.simplify(0.0005),
                    'year': yr,
                    'luc_class': int(val),
                    'luc_class_name': info['name'],
                    'area_ha': round(ha * AREA_CONVERSION, 2),
                    'area_unit': AREA_UNIT,
                    'colour_hex': info['colour']
                })
        
        if geoms:
            gdf = gpd.GeoDataFrame(geoms, crs=str(d['crs'])).to_crs('EPSG:4326')
            all_gdfs.append(gdf)
            print(f'  ✓ {yr}: {len(gdf):,} polygons')
        else:
            print(f'  ⚠ {yr}: No valid polygons found')
    
    except TimeoutException:
        print(f'  ⚠ {yr}: Polygonization timeout - skipping GeoJSON for this year')
        continue

if all_gdfs:
    out = gpd.pd.concat(all_gdfs, ignore_index=True)
    p_ = f'{MAP_LAYERS_PATH}/{region_slug}_luc.geojson'
    out.to_file(p_, driver='GeoJSON')
    print(f'\n✓ Saved: {p_}')
else:
    print('\n⚠ No GeoJSON created - all years skipped')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 9 - Write Delta Table and Validate**

# CELL ********************

# ============================================================
# Write LUC Statistics to Delta Table and Validate Outputs
# ============================================================
# Save luc_df to Delta table. Validate all output files exist.
# ============================================================

spark.createDataFrame(luc_df).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true') \
.saveAsTable('luc_stats')

print(f'luc_stats written: {len(luc_df)} rows')

checks = [f'{PROCESSED_PATH}/{region_slug}_luc_{yr}.tif' for yr in
wc_data]

checks += [f'{MAP_LAYERS_PATH}/{region_slug}_luc.geojson']

fails = [c for c in checks if not os.path.exists(c)]

if fails: raise RuntimeError(f'Module 04 failed: {fails}')

print('Module 04 complete.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
