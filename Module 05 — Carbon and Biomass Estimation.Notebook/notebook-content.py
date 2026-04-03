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

%pip install rasterio rioxarray --quiet
%pip install rasterio rioxarray geopandas matplotlib --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Load Configuration from Cache**

# CELL ********************

# ============================================================
# MODULE 05 --- CARBON AND BIOMASS ESTIMATION
# ============================================================
# Method:
# AGB (t/ha) = 22.3 x exp(2.8 x NDVI) [Brown 1997]
# Carbon = AGB x 0.47 x (1 + 0.37) [IPCC 2006]
# CO2e = Carbon x 3.67
# Requires: Module 02 NDVI rasters + Module 03 Hansen rasters
# ============================================================

import json

config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

# Decode JSON strings
BBOX = json.loads(config['BBOX'])
YEARS = json.loads(config['YEARS'])

# Load variables needed by Module 05
PLATFORM_NAME = config['PLATFORM_NAME']
CLIENT_NAME = config['CLIENT_NAME']
REGION_LABEL = config['REGION_LABEL']
MAP_CENTER_LAT = config['MAP_CENTER_LAT']
MAP_CENTER_LON = config['MAP_CENTER_LON']
PROCESSED_PATH = config['PROCESSED_PATH']
MAP_LAYERS_PATH = config['MAP_LAYERS_PATH']
region_slug = config['region_slug']
AREA_UNIT = config['AREA_UNIT']
AREA_CONVERSION = config['AREA_CONVERSION']
CARBON_UNIT = config['CARBON_UNIT']
LAYER_CARBON = config['LAYER_CARBON']
YEAR_START = config['YEAR_START']
YEAR_END = config['YEAR_END']

# Carbon coefficients (constants)
IPCC_CF = 0.47
IPCC_RS = 0.37
CO2_MULT = 3.67
BROWN_A = 22.3
BROWN_B = 2.8

# Compute UTM CRS
utm_zone = int((MAP_CENTER_LON + 180) / 6) + 1
utm_epsg = 32600 + utm_zone if MAP_CENTER_LAT >= 0 else 32700 + utm_zone
UTM_CRS = f'EPSG:{utm_epsg}'

print('✓ Configuration loaded from cache')
print(f'Region: {REGION_LABEL}')
print(f'IPCC CF={IPCC_CF} RS={IPCC_RS}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Import Libraries**

# CELL ********************

# ============================================================
# Import Libraries for Module 05
# ============================================================

import numpy as np
import pandas as pd
import rasterio
import rioxarray as rxr
import geopandas as gpd
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors
from rasterio.crs import CRS
from rasterio.warp import calculate_default_transform, reproject, Resampling
from rasterio.transform import array_bounds
from rasterio.shutil import copy as rio_copy
from shapely.geometry import box, shape
import os
import warnings
warnings.filterwarnings('ignore')

print('✓ Imports OK')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 3 - Helper Functions**

# CELL ********************

# ============================================================
# Helper Functions for Carbon Estimation
# ============================================================
# compute_agb: Calculate Above-Ground Biomass from NDVI
# compute_carbon: Convert AGB to carbon stock using IPCC factors
# save_float_raster: Save float32 rasters with proper metadata
# float_to_cog: Create Cloud-Optimized GeoTIFF with visualization
# ============================================================

def compute_agb(ndvi):
    agb = np.where(ndvi>0.3, BROWN_A*np.exp(BROWN_B*ndvi), 0.0)
    return np.clip(agb,0,500).astype(np.float32)

def compute_carbon(agb):
    return (agb * IPCC_CF * (1+IPCC_RS)).astype(np.float32)

def save_float_raster(arr,tf,crs,path):
    h,w = arr.shape
    with rasterio.open(path,'w',driver='GTiff',height=h,width=w,
    count=1,dtype='float32',crs=crs,transform=tf,
    nodata=-9999,compress='LZW') as dst:
        dst.write(np.where(np.isnan(arr),-9999,arr).astype(np.float32),1)

def float_to_cog(arr,src_crs,src_tf,path,cmap='YlGn',vmin=0,vmax=300):
    norm = mcolors.Normalize(vmin=vmin,vmax=vmax)
    nan_m = np.isnan(arr)|(arr==0)
    rgba = plt.cm.get_cmap(cmap)(norm(np.nan_to_num(arr,nan=0.0)))
    rgb = (rgba[:,:,:3]*255).astype(np.uint8)
    rgb[nan_m] = 0
    bands = np.moveaxis(rgb,-1,0)
    sc = CRS.from_user_input(src_crs)
    dc = CRS.from_epsg(3857)
    h,w = arr.shape
    sb = array_bounds(h,w,src_tf)
    dt,dw,dh = calculate_default_transform(sc,dc,w,h,*sb)
    tmp = path.replace('.tif','_tmp.tif')
    try:
        with rasterio.open(tmp,'w',driver='GTiff',height=dh,width=dw,
        count=3,dtype=np.uint8,crs=dc,transform=dt,nodata=0) as dst:
            for i in range(3):
                reproject(source=bands[i],destination=rasterio.band(dst,i+1),
                src_transform=src_tf,src_crs=sc,dst_transform=dt,dst_crs=dc,
                resampling=Resampling.bilinear)
        rio_copy(tmp,path,driver='COG',compress='LZW',
        overview_resampling='average',copy_src_overviews=False)
    finally:
        if os.path.exists(tmp): os.remove(tmp)

print('Helpers defined.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 - Process Carbon Per Year**

# CELL ********************

# ============================================================
# Process Carbon and Biomass for Each Year
# ============================================================
# Load NDVI rasters, compute AGB and carbon stock.
# Calculate forest area, total carbon, CO2e, and carbon loss.
# Save biomass and carbon rasters for each year.
# ============================================================

carbon_rows = []

if not LAYER_CARBON:
    print('LAYER_CARBON=False --- skipping.')
else:
    for year in YEARS:
        print(f'\nYear {year}...')
        ndvi_path = f'{PROCESSED_PATH}/{region_slug}_ndvi_{year}.tif'
        if not os.path.exists(ndvi_path):
            print(f' NDVI raster not found: {ndvi_path} --- run Module 02 first')
            continue
        with rasterio.open(ndvi_path) as src:
            nd = src.read(1).astype(np.float32)
            nd = np.where(nd==src.nodata,np.nan,nd) if src.nodata else nd
            rtf = src.transform
            rcrs = src.crs
        agb = compute_agb(nd)
        car = compute_carbon(agb)
        px_ha = (abs(rtf.a)*abs(rtf.e))/10000
        valid = ~np.isnan(nd) & (agb>0)
        fha = float(np.sum(valid))*px_ha*AREA_CONVERSION
        tc = float(np.nansum(car[valid]))*px_ha*AREA_CONVERSION
        tco2e = tc*CO2_MULT
        mc = tc/max(fha,1)
        closs = 0.0
        hp = f'{PROCESSED_PATH}/{region_slug}_hansen_lossyear.tif'
        if os.path.exists(hp) and 1<=(year-2000)<=23:
            with rasterio.open(hp) as src2:
                la = src2.read(1)
            if la.shape != car.shape:
                from rasterio.warp import reproject as rp
                lr = np.zeros(car.shape,dtype=np.uint8)
                with rasterio.open(hp) as src2:
                    rp(source=rasterio.band(src2,1),destination=lr,
                    src_transform=src2.transform,src_crs=src2.crs,
                    dst_transform=rtf,dst_crs=rcrs,resampling=Resampling.nearest)
                la = lr
            closs = float(np.nansum(car[la==(year-2000)]))*px_ha*AREA_CONVERSION
        print(f' Forest: {fha:,.0f} {AREA_UNIT} | Carbon: {tc:,.0f} | CO2e: {tco2e:,.0f} | Loss: {closs:,.0f}')
        save_float_raster(agb,rtf,rcrs,f'{PROCESSED_PATH}/{region_slug}_biomass_{year}.tif')
        save_float_raster(car,rtf,rcrs,f'{PROCESSED_PATH}/{region_slug}_carbon_{year}.tif')
        vmax95 = float(np.nanpercentile(car[car>0],95)) if np.any(car>0) else 300
        float_to_cog(car,str(rcrs),rtf,f'{MAP_LAYERS_PATH}/{region_slug}_carbon_{year}_rgb.tif',
        cmap='YlGn',vmin=0,vmax=vmax95)
        carbon_rows.append({'platform':PLATFORM_NAME,'client':CLIENT_NAME,
        'region':REGION_LABEL,'year':year,
        'forest_area_ha':round(fha,2),'total_agb':round(tc/IPCC_CF/(1+IPCC_RS),2),
        'total_carbon':round(tc,2),'total_co2e':round(tco2e,2),
        'mean_carbon_per_ha':round(mc,2),'carbon_loss':round(closs,2),
        'area_unit':AREA_UNIT,'carbon_unit':CARBON_UNIT})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 - Build Carbon Grid GeoJSON**

# CELL ********************

# ============================================================
# Build Carbon Stock Grid GeoJSON
# ============================================================
# Create 0.25° grid cells with mean carbon values for mapping.
# Classify cells as High/Medium/Low carbon stock.
# Combine all years into single GeoJSON.
# ============================================================

GRID_DEG = 0.25
grid_gdfs = []

for year in YEARS:
    cp = f'{PROCESSED_PATH}/{region_slug}_carbon_{year}.tif'
    if not os.path.exists(cp): continue
    with rasterio.open(cp) as src:
        cdata = src.read(1).astype(np.float32)
        rtf = src.transform
    rows = []
    lon = BBOX[0]
    while lon < BBOX[2]:
        lat = BBOX[1]
        while lat < BBOX[3]:
            try:
                from rasterio.windows import from_bounds as fb
                win = fb(lon,lat,lon+GRID_DEG,lat+GRID_DEG,rtf)
                win = win.intersection(rasterio.windows.Window(0,0,cdata.shape[1],cdata.shape[0]))
                if win.width<1 or win.height<1: lat+=GRID_DEG; continue
                patch = cdata[int(win.row_off):int(win.row_off+win.height),
                int(win.col_off):int(win.col_off+win.width)]
                patch = patch[(patch>0)&~np.isnan(patch)]
                if len(patch)==0: lat+=GRID_DEG; continue
                mc = float(np.mean(patch))
                rows.append({'geometry':box(lon,lat,lon+GRID_DEG,lat+GRID_DEG),
                'year':year,'mean_carbon_t_ha':round(mc*CARBON_CONVERSION,2),
                'carbon_class':('High (>150)' if mc>150 else 'Medium (50-150)'
                if mc>50 else 'Low (<50)'),
                'carbon_unit':CARBON_UNIT})
            except: pass
            lat += GRID_DEG
        lon += GRID_DEG
    if rows: grid_gdfs.append(gpd.GeoDataFrame(rows,crs='EPSG:4326'))

if grid_gdfs:
    out = gpd.pd.concat(grid_gdfs,ignore_index=True)
    p_ = f'{MAP_LAYERS_PATH}/{region_slug}_carbon_stock.geojson'
    out.to_file(p_,driver='GeoJSON')
    print(f'Carbon GeoJSON: {len(out)} cells | {p_}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Write Delta Table and Validate**

# CELL ********************

# ============================================================
# Write Carbon Statistics to Delta Table and Validate
# ============================================================
# Save carbon_stats to Delta table.
# Validate all output files exist.
# ============================================================

if carbon_rows:
    cdf = pd.DataFrame(carbon_rows)
    spark.createDataFrame(cdf).write.format('delta') \
    .mode('overwrite').option('overwriteSchema','true') \
    .saveAsTable('carbon_stats')
    print(f'carbon_stats written: {len(cdf)} rows')
    print(cdf[['year','forest_area_ha','total_carbon','total_co2e','carbon_loss']].to_string(index=False))

fails = []
for yr in YEARS:
    for f in [f'{PROCESSED_PATH}/{region_slug}_biomass_{yr}.tif',
    f'{PROCESSED_PATH}/{region_slug}_carbon_{yr}.tif',
    f'{MAP_LAYERS_PATH}/{region_slug}_carbon_{yr}_rgb.tif']:
        if not os.path.exists(f): fails.append(f)

if fails: raise RuntimeError(f'Module 05 failed: {fails}')

print('Module 05 complete.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
