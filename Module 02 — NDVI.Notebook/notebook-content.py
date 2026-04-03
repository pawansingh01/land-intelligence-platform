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

%pip install pystac-client planetary-computer --quiet
%pip install rioxarray --quiet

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

# ### **Cell 1 - Helper Functions**

# CELL ********************

def get_sensor_for_year(year):
    if year >= 2016:
        return {'collection':'sentinel-2-l2a','red':'B04','nir':'B08',
                'cloud':'SCL','sensor':'Sentinel-2','scale':10000.0}
    elif year >= 2013:
        return {'collection':'landsat-c2-l2','red':'red','nir':'nir08',
                'cloud':'qa_pixel','sensor':'Landsat-8','scale':10000.0,
                'platform':'landsat-8'}
    else:
        return {'collection':'landsat-c2-l2','red':'red','nir':'nir08',
                'cloud':'qa_pixel','sensor':'Landsat-7','scale':10000.0,
                'platform':'landsat-7'}

def get_cloud_mask(cloud_band, sensor):
    if sensor == 'Sentinel-2':
        return cloud_band.isin([4, 5, 6, 7, 11])
    else:
        qa = cloud_band.values.astype(np.uint16)
        clear = ~((qa & (1 << 3)) != 0) & ~((qa & (1 << 4)) != 0)
        return xr.DataArray(clear, dims=cloud_band.dims,
        coords=cloud_band.coords)

def compute_ndvi(red_da, nir_da, cloud_mask_da, scale):
    red = red_da.astype(float) / scale
    nir = nir_da.astype(float) / scale
    denom = nir + red
    ndvi = xr.where(denom > 0.001, (nir - red) / denom, np.nan)
    return ndvi.where(cloud_mask_da).astype(np.float32)

def ndvi_to_rgb(ndvi_array, vmin=-0.1, vmax=0.8):
    cmap = plt.cm.RdYlGn
    norm = mcolors.Normalize(vmin=vmin, vmax=vmax)
    arr = np.where(np.isnan(ndvi_array), -9999, ndvi_array)
    nan_mask = (arr == -9999)
    rgba = cmap(norm(arr))
    rgb = (rgba[:,:,:3]*255).astype(np.uint8)
    rgb[nan_mask] = 0
    return np.moveaxis(rgb, -1, 0)

def save_cog(rgb_array, src_crs, src_transform, output_path):
    src_crs_obj = CRS.from_user_input(src_crs)
    dst_crs = CRS.from_epsg(3857)
    bands, h, w = rgb_array.shape
    src_bounds = array_bounds(h, w, src_transform)
    dst_tf, dst_w, dst_h = calculate_default_transform(
        src_crs_obj, dst_crs, w, h, *src_bounds)
    tmp = output_path.replace('.tif','_tmp.tif')
    try:
        with rasterio.open(tmp,'w',driver='GTiff',height=dst_h,width=dst_w,
            count=3,dtype=np.uint8,crs=dst_crs,transform=dst_tf,nodata=0) as dst:
            for i in range(3):
                reproject(source=rgb_array[i],destination=rasterio.band(dst,i+1),
                    src_transform=src_transform,src_crs=src_crs_obj,
                    dst_transform=dst_tf,dst_crs=dst_crs,
                    resampling=Resampling.bilinear)
        rio_copy(tmp,output_path,driver='COG',compress='LZW',
            overview_resampling='average',copy_src_overviews=False)
    finally:
        if os.path.exists(tmp): os.remove(tmp)
    return output_path

print('Helper functions defined.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 - Connect to Planetary Computer**

# CELL ********************

# ============================================================
# Connect to Planetary Computer STAC Catalog
# ============================================================
# Import satellite data access libraries and establish
# authenticated connection to Planetary Computer STAC catalog.
# ============================================================

import pystac_client
import planetary_computer

catalog = pystac_client.Client.open(
    'https://planetarycomputer.microsoft.com/api/stac/v1',
    modifier=planetary_computer.sign_inplace,
)

print('Connected to Planetary Computer.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 - Process NDVI Per Year**

# CELL ********************

# overview_level=2 → 4x downsampled (faster). Set to 0 for full resolution.
OVERVIEW_LEVEL = 2
#MAX_CLOUD_PCT = 30

#SEARCH_MONTHS_START = '05-01'  # dry season for Borneo
#SEARCH_MONTHS_END = '10-31'    # dry season for Borneo
ndvi_stats_rows = []

if not LAYER_NDVI:
    print('LAYER_NDVI=False --- skipping.')
else:
    for year in YEARS:
        print(f'\nProcessing year {year}...')
        cfg = get_sensor_for_year(year)
        kw = {'collections':[cfg['collection']],'bbox':BBOX,
        'datetime':f'{year}-{SEARCH_MONTHS_START}/{year}-{SEARCH_MONTHS_END}',
        'sortby':'eo:cloud_cover',
        'query':{'eo:cloud_cover':{'lt':MAX_CLOUD_PCT}}}
        if 'platform' in cfg:
            kw['query']['platform'] = {'eq':cfg['platform']}
        items = list(catalog.search(**kw).items())
        if not items:
            kw['datetime'] = f'{year}-01-01/{year}-12-31'
            items = list(catalog.search(**kw).items())
        if not items:
            print(f'⚠️  {year}: No scenes found')
            continue
        print(f'✓ {year}: {len(items)} scenes')

# Clear the list to prepare for recalculation
ndvi_stats_rows = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ****

# MARKDOWN ********************

# ### **Cell 6 - Compute NDVI for Each Year**

# CELL ********************

###################################################################
# NDVI - Normalized Difference Vegetation Index #
# NDVI = (NIR - Red) / (NIR + Red)
# NDVI = 1.0 → Very healthy, dense vegetation (dark green forest)
# NDVI = 0.5 → Moderate vegetation (fields, grasslands)
# NDVI = 0.0 → No vegetation (bare soil, rocks, water)
# NDVI = -0.5 → Water or built-up areas
###################################################################
import os
import rioxarray as rxr
import numpy as np
import xarray as xr
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors
import rasterio
from rasterio.crs import CRS
from rasterio.transform import array_bounds
from rasterio.warp import calculate_default_transform, reproject, Resampling
from rasterio.shutil import copy as rio_copy

# Clear previous rows to avoid duplicates
ndvi_stats_rows = []

for year in YEARS:
    print(f'\nProcessing year {year}...')
    cfg = get_sensor_for_year(year)
    kw = {'collections':[cfg['collection']],'bbox':BBOX,
    'datetime':f'{year}-{SEARCH_MONTHS_START}/{year}-{SEARCH_MONTHS_END}',
    'sortby':'eo:cloud_cover',
    'query':{'eo:cloud_cover':{'lt':MAX_CLOUD_PCT}}}
    if 'platform' in cfg:
        kw['query']['platform'] = {'eq':cfg['platform']}
    items = list(catalog.search(**kw).items())
    if not items:
        kw['datetime'] = f'{year}-01-01/{year}-12-31'
        kw['query']['eo:cloud_cover'] = {'lt':60}
        items = list(catalog.search(**kw).items())
    if not items:
        print(f' No scenes found for {year} --- skipping'); continue
    item = items[0]
    cld = item.properties.get('eo:cloud_cover',0)
    dt = item.datetime.strftime('%Y-%m-%d') if item.datetime else str(year)
    print(f' Scene: {item.id} | Date: {dt} | Cloud: {cld:.1f}%')
    red_da = rxr.open_rasterio(item.assets[cfg['red']].href,
        masked=True,lock=False,overview_level=OVERVIEW_LEVEL).squeeze()
    nir_da = rxr.open_rasterio(item.assets[cfg['nir']].href,
        masked=True,lock=False,overview_level=OVERVIEW_LEVEL).squeeze()
    cloud_da = rxr.open_rasterio(item.assets[cfg['cloud']].href,
        masked=True,lock=False,overview_level=OVERVIEW_LEVEL).squeeze()
    if cloud_da.shape != red_da.shape:
        cloud_da = cloud_da.rio.reproject_match(red_da)
    mask = get_cloud_mask(cloud_da, cfg['sensor'])
    ndvi = compute_ndvi(red_da, nir_da, mask, cfg['scale'])
    #ndvi_c = ndvi.rio.clip_box(*BBOX)
    ndvi_c = ndvi.rio.reproject('EPSG:4326').rio.clip_box(*BBOX)
    vals = ndvi_c.values.flatten()
    valid = vals[~np.isnan(vals)]
    veg_p = (np.sum(valid>0.3)/max(len(valid),1))*100
    ndvi_stats_rows.append({'platform':PLATFORM_NAME,'client':CLIENT_NAME,
    'region':REGION_LABEL,'year':year,'scene_date':dt,
    'sensor':cfg['sensor'],'cloud_cover_pct':round(cld,2),
    'clear_pixel_pct':round((len(valid)/max(len(vals),1))*100,2),
    'ndvi_mean':round(float(np.nanmean(valid)),4) if len(valid)>0 else None,
    'ndvi_median':round(float(np.nanmedian(valid)),4) if len(valid)>0 else None,
    'ndvi_std':round(float(np.nanstd(valid)),4) if len(valid)>0 else None,
    'vegetation_pct':round(veg_p,2)})
    # Save analytical raster
    a_path = f'{PROCESSED_PATH}/{region_slug}_ndvi_{year}.tif'
    ndvi_c.rio.reproject(UTM_CRS).rio.to_raster(
        a_path,driver='GTiff',dtype='float32',compress='LZW')
    # Save display COG
    rgb = ndvi_to_rgb(ndvi_c.values.squeeze())
    c_path = f'{MAP_LAYERS_PATH}/{region_slug}_ndvi_{year}_rgb.tif'
    save_cog(rgb, ndvi_c.rio.crs, ndvi_c.rio.transform(), c_path)
    print(f' NDVI mean={ndvi_stats_rows[-1]["ndvi_mean"]} | Veg={veg_p:.1f}%')
    print(f' Saved: {a_path}')
    print(f' COG : {c_path}')

# DEBUG
print(f'  Red shape: {red_da.shape}, CRS: {red_da.rio.crs}')
print(f'  NIR shape: {nir_da.shape}, CRS: {nir_da.rio.crs}')
print(f'  Cloud shape: {cloud_da.shape}, CRS: {cloud_da.rio.crs}')
print(f'  Mask unique values: {np.unique(mask.values)}')
ndvi_test = compute_ndvi(red_da, nir_da, mask, cfg['scale'])
print(f'  NDVI shape: {ndvi_test.shape}, min: {float(np.nanmin(ndvi_test.values))}, max: {float(np.nanmax(ndvi_test.values))}')
print(f'  NDVI NaN count: {np.sum(np.isnan(ndvi_test.values))}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 7 - Write Delta Table**

# CELL ********************

import pandas as pd
if ndvi_stats_rows:
    df = pd.DataFrame(ndvi_stats_rows)
    
    # Define explicit schema to handle None values
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
    
    schema = StructType([
        StructField('platform', StringType(), True),
        StructField('client', StringType(), True),
        StructField('region', StringType(), True),
        StructField('year', IntegerType(), True),
        StructField('scene_date', StringType(), True),
        StructField('sensor', StringType(), True),
        StructField('cloud_cover_pct', DoubleType(), True),
        StructField('clear_pixel_pct', DoubleType(), True),
        StructField('ndvi_mean', DoubleType(), True),
        StructField('ndvi_median', DoubleType(), True),
        StructField('ndvi_std', DoubleType(), True),
        StructField('vegetation_pct', DoubleType(), True)
    ])
    
    spark.createDataFrame(df, schema=schema).write.format('delta') \
    .mode('overwrite').option('overwriteSchema','true') \
    .saveAsTable('ndvi_stats')
    
    print(f'ndvi_stats written: {len(df)} rows')
    print(df[['year','sensor','ndvi_mean','vegetation_pct']].to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 8 - Validation**

# CELL ********************

fails = []

for year in YEARS:
    for path in [f'{PROCESSED_PATH}/{region_slug}_ndvi_{year}.tif',
    f'{MAP_LAYERS_PATH}/{region_slug}_ndvi_{year}_rgb.tif']:
        if not os.path.exists(path):
            fails.append(path)

for p in fails: print(f'MISSING: {p}')

if fails: raise RuntimeError('Module 02 validation failed.')

print(f'Module 02 complete. {len(ndvi_stats_rows)} years processed.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
