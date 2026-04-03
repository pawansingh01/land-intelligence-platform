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

%pip install geopandas pandas --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Load Configuration from Cache**

# CELL ********************

# ============================================================
# MODULE 06B --- POWER BI SEMANTIC MODEL PREPARATION
# ============================================================
# Outputs:
# Delta tables: pbi_fact_land_intelligence, pbi_dim_date,
# pbi_dim_geography, pbi_luc_composition
# /map_layers/{slug}_pbi_reference.geojson
# /processed/{slug}_dax_measures.txt
# ============================================================

import json
import pandas as pd

config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

BBOX = json.loads(config['BBOX'])
YEARS = json.loads(config['YEARS'])

PLATFORM_NAME = config['PLATFORM_NAME']
CLIENT_NAME = config['CLIENT_NAME']
REGION_LABEL = config['REGION_LABEL']
MAP_LAYERS_PATH = config['MAP_LAYERS_PATH']
PROCESSED_PATH = config['PROCESSED_PATH']
AREA_UNIT = config['AREA_UNIT']
CARBON_UNIT = config['CARBON_UNIT']
YEAR_START = config['YEAR_START']
YEAR_END = config['YEAR_END']
YEAR_INTERVAL = config['YEAR_INTERVAL']

region_slug = config['region_slug']

print(f'Config loaded.')
print(f'Region: {REGION_LABEL}')
print(f'Years: {YEAR_START}-{YEAR_END} (interval: {YEAR_INTERVAL})')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Build Unified Fact Table**

# CELL ********************

# ============================================================
# Build Unified Fact Table for Power BI
# ============================================================
# Merge NDVI, deforestation, and carbon stats into one fact table.
# Safe load handles missing modules gracefully.
# ============================================================

import pandas as pd

def safe_load(name):
    """Load Delta table, return empty DataFrame if not found"""
    try:
        return spark.table(name).toPandas()
    except:
        print(f' WARNING: {name} not found --- run earlier modules first')
        return pd.DataFrame()

ndvi_df = safe_load('ndvi_stats')
def_df = safe_load('deforestation_stats')
carbon_df = safe_load('carbon_stats')
luc_df = safe_load('luc_stats')

# Create base fact table with all years
base = pd.DataFrame({
    'region': REGION_LABEL,
    'year': list(range(YEAR_START, YEAR_END+1, YEAR_INTERVAL)),
    'client': CLIENT_NAME,
    'platform': PLATFORM_NAME
})

def merge_cols(base, df, on, cols):
    """Merge available columns from df into base"""
    avail = [c for c in cols if c in df.columns]
    return base.merge(df[avail], on=on, how='left') if not df.empty else base

# Merge each stats table
base = merge_cols(base, ndvi_df, ['region','year'],
    ['region','year','ndvi_mean','ndvi_median','vegetation_pct','sensor','cloud_cover_pct'])

base = merge_cols(base, def_df, ['region','year'],
    ['region','year','annual_loss_ha','cumulative_loss_ha','forest_remaining_ha','annual_loss_pct'])

base = merge_cols(base, carbon_df, ['region','year'],
    ['region','year','forest_area_ha','total_carbon','total_co2e','carbon_loss','mean_carbon_per_ha'])

# Add date and units columns
base['date'] = pd.to_datetime(base['year'].astype(str)+'-01-01')
base['area_unit'] = AREA_UNIT
base['carbon_unit'] = CARBON_UNIT

# Write to Delta table
spark.createDataFrame(base).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true') \
.saveAsTable('pbi_fact_land_intelligence')

print(f'pbi_fact_land_intelligence: {len(base)} rows x {len(base.columns)} cols')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 3 - Build Date Dimension**

# CELL ********************

# ============================================================
# Build Date Dimension Table
# ============================================================
# Create dimension table with all years and metadata.
# Mark years included in analysis with in_analysis flag.
# ============================================================

dates = [
    {
        'date': pd.Timestamp(f'{y}-01-01'),
        'year': y,
        'year_label': str(y),
        'decade': f'{(y//10)*10}s',
        'in_analysis': y in list(range(YEAR_START, YEAR_END+1, YEAR_INTERVAL))
    }
    for y in range(YEAR_START, YEAR_END+1)
]

dim_date = pd.DataFrame(dates)

spark.createDataFrame(dim_date).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true').saveAsTable('pbi_dim_date')

print(f'pbi_dim_date: {len(dim_date)} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 - Build Geography Dimension**

# CELL ********************

# ============================================================
# Build Geography Dimension Table
# ============================================================
# Extract country centroids from Natural Earth data.
# Clip to study area BBOX and extract metadata.
# ============================================================

import geopandas as gpd
from shapely.geometry import box

world = gpd.read_file(
    'https://naturalearth.s3.amazonaws.com/110m_cultural/ne_110m_admin_0_countries.zip')

# Create bounding box and clip
bbox_geom = box(*BBOX)
sa = world[world.geometry.intersects(bbox_geom)]

geo_rows = []

for _, row in sa.iterrows():
    c = row.geometry.centroid
    geo_rows.append({
        'region': REGION_LABEL,
        'country': row['NAME'],
        'continent': row.get('CONTINENT', ''),
        'centroid_lat': round(c.y, 4),
        'centroid_lon': round(c.x, 4)
    })

geo_df = pd.DataFrame(geo_rows)

spark.createDataFrame(geo_df).write.format('delta') \
.mode('overwrite').option('overwriteSchema','true').saveAsTable('pbi_dim_geography')

print(f'pbi_dim_geography: {len(geo_df)} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 - Build LUC Composition Table**

# CELL ********************

# ============================================================
# Build LUC Composition Table
# ============================================================
# Extract land use classification data with area and percentage.
# Include color codes for visualization.
# ============================================================

if not luc_df.empty:
    lp = luc_df[['region','year','luc_class_name','area_ha','area_pct','colour_hex']].copy()
    lp['area_unit'] = AREA_UNIT
    
    spark.createDataFrame(lp).write.format('delta') \
    .mode('overwrite').option('overwriteSchema','true').saveAsTable('pbi_luc_composition')
    
    print(f'pbi_luc_composition: {len(lp)} rows')
else:
    print('⚠ luc_df is empty --- skipping pbi_luc_composition')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Build Reference GeoJSON for Azure Maps**

# CELL ********************

# ============================================================
# Build Reference GeoJSON for Azure Maps
# ============================================================
# Load boundary GeoJSON and add centroid coordinates.
# Used as reference layer in Power BI Azure Maps visual.
# ============================================================

import json

bp = f'{MAP_LAYERS_PATH}/{region_slug}_boundary.geojson'

with open(bp) as f:
    bj = json.load(f)

for feat in bj['features']:
    nm = feat['properties'].get('NAME', '')
    m = geo_df[geo_df['country'] == nm]
    
    if not m.empty:
        feat['properties']['centroid_lat'] = float(m.iloc[0]['centroid_lat'])
        feat['properties']['centroid_lon'] = float(m.iloc[0]['centroid_lon'])
        feat['properties']['region'] = REGION_LABEL

ref_path = f'{MAP_LAYERS_PATH}/{region_slug}_pbi_reference.geojson'

with open(ref_path, 'w') as f:
    json.dump(bj, f)

print(f'Reference GeoJSON: {ref_path}')
print(f'Upload this file in Power BI Desktop → Azure Maps → Reference Layer')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 7 - Generate DAX Measures File**

# CELL ********************

# ============================================================
# Generate DAX Measures File for Power BI
# ============================================================
# Create all DAX measures for semantic model.
# Includes KPIs, YoY calculations, and formatting.
# ============================================================

dax = f'''
// ================================================
// LAND INTELLIGENCE PLATFORM --- DAX MEASURES
// Table: pbi_fact_land_intelligence
// ================================================

Mean NDVI =
AVERAGE(pbi_fact_land_intelligence[ndvi_mean])

NDVI YoY Change =
VAR cy = SELECTEDVALUE(pbi_dim_date[year])
VAR cn = CALCULATE(AVERAGE(pbi_fact_land_intelligence[ndvi_mean]), pbi_dim_date[year]=cy)
VAR pn = CALCULATE(AVERAGE(pbi_fact_land_intelligence[ndvi_mean]), pbi_dim_date[year]=cy-{YEAR_INTERVAL})
RETURN IF(NOT ISBLANK(pn) && pn<>0, DIVIDE(cn-pn, pn)*100, BLANK())

Vegetation Coverage % =
AVERAGE(pbi_fact_land_intelligence[vegetation_pct])

Annual Forest Loss ({AREA_UNIT}) =
SUM(pbi_fact_land_intelligence[annual_loss_ha])

Annual Loss Label =
VAR l = SUM(pbi_fact_land_intelligence[annual_loss_ha])
RETURN IF(l>=1000000, FORMAT(DIVIDE(l, 1000000), "0.0") & "M {AREA_UNIT}",
IF(l>=1000, FORMAT(DIVIDE(l, 1000), "0.0") & "K {AREA_UNIT}", FORMAT(l, "0") & " {AREA_UNIT}"))

Cumulative Forest Loss ({AREA_UNIT}) =
SUM(pbi_fact_land_intelligence[cumulative_loss_ha])

Forest Remaining ({AREA_UNIT}) =
SUM(pbi_fact_land_intelligence[forest_remaining_ha])

Mean Carbon per Ha ({CARBON_UNIT}) =
AVERAGE(pbi_fact_land_intelligence[mean_carbon_per_ha])

Total Carbon ({CARBON_UNIT}) =
SUM(pbi_fact_land_intelligence[total_carbon])

Total CO2e ({CARBON_UNIT}) =
SUM(pbi_fact_land_intelligence[total_co2e])

Carbon Loss ({CARBON_UNIT}) =
SUM(pbi_fact_land_intelligence[carbon_loss])

Forest Area ({AREA_UNIT}) =
SUM(pbi_fact_land_intelligence[forest_area_ha])

Cloud Cover % =
AVERAGE(pbi_fact_land_intelligence[cloud_cover_pct])
'''

# Save DAX measures to file
dax_file = f'{PROCESSED_PATH}/{region_slug}_dax_measures.txt'
with open(dax_file, 'w') as f:
    f.write(dax)

print('DAX Measures Generated:\n')
print('='*100)
print(dax)
print('='*100)
print(f'\n✓ Saved to: {dax_file}')
print(f'\nTo use in Power BI:')
print(f'1. Open Power BI Desktop')
print(f'2. Create relationships between tables')
print(f'3. Copy-paste each measure into the semantic model')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 8 - Validate**

# CELL ********************

# ============================================================
# Validate Module 06B Outputs
# ============================================================
# Verify all Delta tables exist and have correct structure.
# Check that all output files are created.
# ============================================================

import os

print('Validation Report:\n')
print('='*100)

# Validate Delta tables
tables = ['pbi_fact_land_intelligence', 'pbi_dim_date', 'pbi_dim_geography', 'pbi_luc_composition']

for table_name in tables:
    try:
        df = spark.table(table_name).toPandas()
        print(f'✓ {table_name}: {len(df)} rows × {len(df.columns)} cols')
    except Exception as e:
        print(f'✗ {table_name}: {str(e)[:80]}')

# Validate output files
print()
files_to_check = [
    f'{MAP_LAYERS_PATH}/{region_slug}_pbi_reference.geojson',
    f'{PROCESSED_PATH}/{region_slug}_dax_measures.txt',
    f'{PROCESSED_PATH}/{region_slug}_kql_queries.txt'
]

for file_path in files_to_check:
    if os.path.exists(file_path):
        file_size = os.path.getsize(file_path)
        print(f'✓ {file_path} ({file_size:,} bytes)')
    else:
        print(f'✗ {file_path}: NOT FOUND')

print('\n' + '='*100)
print('Module 06B validation complete.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
