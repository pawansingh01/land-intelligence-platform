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

%pip install folium --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 — Load Configuration from Cache**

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

# ### **Cell 2 - Create Study Area GeoDataFrame**

# CELL ********************

# ============================================================
# Fetch Study Area Boundary from Natural Earth
# ============================================================
# Download world boundaries and extract the study area
# (Malaysia in this case) to get actual country geometry.
# ============================================================

import geopandas as gpd
from shapely.geometry import box

# Download world boundaries
world = gpd.read_file(
    'https://naciscdn.org/naturalearth/110m/cultural/ne_110m_admin_0_countries.zip'
)

# Match country by name
match = world[world['NAME'].str.lower() == COUNTRY_NAME.lower()]
if match.empty:
    match = world[world['NAME'].str.lower().str.contains(COUNTRY_NAME.lower())]

if match.empty:
    # Fallback: use BBOX if country not found
    study_area = gpd.GeoDataFrame(
        {'NAME': [REGION_LABEL]},
        geometry=[box(*BBOX)],
        crs='EPSG:4326'
    )
else:
    study_area = match[['NAME', 'geometry']].reset_index(drop=True)

print(f'Study area: {REGION_LABEL}')
print(f'Geometry type: {study_area.geometry.type.values[0]}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 3 - Vector Demonstration**

# CELL ********************

# Build point dataset from country centroids to show vector structure
centroids = []
for _, row in study_area.iterrows():
    c = row.geometry.centroid
    centroids.append({'country': row['NAME'], 'lon': round(c.x,4),
    'lat': round(c.y,4), 'geometry': c})

points_gdf = gpd.GeoDataFrame(centroids, crs='EPSG:4326')
print('Vector dataset (points):')
print(points_gdf[['country','lon','lat']].to_string())
print(f'CRS: {points_gdf.crs}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4: CRS Reprojection**

# CELL ********************

# Show coordinate values in degrees vs metres
study_utm = study_area.to_crs(UTM_CRS)

print(f'EPSG:4326 (degrees):')
for _, row in study_area.iterrows():
    c = row.geometry.centroid
    print(f' {row["NAME"]:20s} lon={c.x:.3f} lat={c.y:.3f}')

print(f'\n{UTM_CRS} (metres):')
for _, row in study_utm.iterrows():
    c = row.geometry.centroid
    print(f' {row["NAME"]:20s} x={c.x:,.0f}m y={c.y:,.0f}m')

area_km2 = study_utm.geometry.area.sum() / 1e6
print(f'\nTotal area: {area_km2:,.0f} km2')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5: Interactive Map (Sanity Check)**

# CELL ********************

import folium

m = folium.Map(location=[MAP_CENTER_LAT, MAP_CENTER_LON],
    zoom_start=6, tiles='CartoDB positron')

folium.GeoJson(study_area.__geo_interface__, name=f'{REGION_LABEL} Boundary',
    style_function=lambda f: {'fillColor':'#2d6a4f','color':'#1b4332',
    'weight':2,'fillOpacity':0.3},
    tooltip=folium.GeoJsonTooltip(fields=['NAME'],aliases=['Country:'])
).add_to(m)

folium.Rectangle(bounds=[[BBOX[1],BBOX[0]],[BBOX[3],BBOX[2]]],
    color='#e76f51', weight=2, fill=False,
    tooltip='Study area bounding box').add_to(m)

folium.LayerControl().add_to(m)

m

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Save Boundary Files to Lakehouse**

# CELL ********************

import os
paths = {
    'raw': f'{RAW_PATH}/{region_slug}_boundary.geojson',
    'processed': f'{PROCESSED_PATH}/{region_slug}_boundary_utm.geojson',
    'map_layers': f'{MAP_LAYERS_PATH}/{region_slug}_boundary.geojson',
}

study_area.to_crs('EPSG:4326').to_file(paths['raw'], driver='GeoJSON')
study_area.to_crs(UTM_CRS).to_file(paths['processed'], driver='GeoJSON')
study_area.to_crs('EPSG:4326').to_file(paths['map_layers'], driver='GeoJSON')

for label, path in paths.items():
    size_kb = os.path.getsize(path) / 1024
    print(f'{label:12s} -> {path} ({size_kb:.1f} KB)')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 7 - Write study_area_config Delta Table**

# CELL ********************

import pandas as pd
rows = []

for _, row in study_area.to_crs(UTM_CRS).iterrows():
    area_ha = row.geometry.area / 10000
    rows.append({'platform':PLATFORM_NAME,'client':CLIENT_NAME,
    'region':REGION_LABEL,'country':row['NAME'],
    'area_ha':round(area_ha*AREA_CONVERSION,2),'area_unit':AREA_UNIT,
    'bbox_min_lon':BBOX[0],'bbox_min_lat':BBOX[1],
    'bbox_max_lon':BBOX[2],'bbox_max_lat':BBOX[3],'utm_crs':UTM_CRS,
    'year_start':YEAR_START,'year_end':YEAR_END,'year_interval':YEAR_INTERVAL})

spark.createDataFrame(pd.DataFrame(rows)).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true') \
.saveAsTable('study_area_config')

print('Delta table study_area_config written.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 8 -  Validation**

# CELL ********************

all_pass = True

for label, path in paths.items():
    ok = os.path.exists(path)
    print(f'{"PASS" if ok else "FAIL"} {label}: {path}')
    if not ok: all_pass = False

if not all_pass:
    raise RuntimeError('Module 01 validation failed. Check errors above.')

print('\nModule 01 complete.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
