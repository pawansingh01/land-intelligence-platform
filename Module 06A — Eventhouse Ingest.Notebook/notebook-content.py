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

%pip install pandas requests --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Load Configuration from Cache**

# CELL ********************

# ============================================================
# MODULE 06A --- EVENTHOUSE INGEST
# ============================================================
# Ingest Delta tables into existing KQL database.
# Eventhouse: land_intelligence_eventhouse
# Database: land_intelligence_db
# Tables: ndvi_stats, deforestation_stats, luc_stats, carbon_stats
# ============================================================

import json
import pandas as pd

config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

PLATFORM_NAME = config['PLATFORM_NAME']
CLIENT_NAME = config['CLIENT_NAME']
REGION_LABEL = config['REGION_LABEL']
region_slug = config['region_slug']

EVENTHOUSE_NAME = 'land_intelligence_eventhouse'
KQL_DATABASE = 'land_intelligence_db'
KUSTO_CLUSTER = 'trd-9pbbytxjm2wctbt9cn'
KUSTO_CLUSTER_URL = f'https://{KUSTO_CLUSTER}.kusto.fabric.microsoft.com'

print(f'Eventhouse: {EVENTHOUSE_NAME}')
print(f'Database: {KQL_DATABASE}')
print(f'Cluster: {KUSTO_CLUSTER_URL}')
print(f'Region: {REGION_LABEL}')

# Read all Delta tables into DataFrames
ndvi_df = spark.table('ndvi_stats').toPandas()
deforestation_df = spark.table('deforestation_stats').toPandas()
luc_df = spark.table('luc_stats').toPandas()
carbon_df = spark.table('carbon_stats').toPandas()

print(f'\n✓ ndvi_stats: {len(ndvi_df)} rows')
print(f'✓ deforestation_stats: {len(deforestation_df)} rows')
print(f'✓ luc_stats: {len(luc_df)} rows')
print(f'✓ carbon_stats: {len(carbon_df)} rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# Verify CSV Files Exist in Lakehouse
# ============================================================

import os

lakehouse_path = '/lakehouse/default/Files'
ingest_folder = f'{lakehouse_path}/ingest'

print(f'Checking: {ingest_folder}\n')

if os.path.exists(ingest_folder):
    files = os.listdir(ingest_folder)
    print(f'Files found: {len(files)}\n')
    for f in files:
        file_path = os.path.join(ingest_folder, f)
        file_size = os.path.getsize(file_path)
        print(f'  ✓ {f} ({file_size} bytes)')
else:
    print(f'⚠ Folder does not exist: {ingest_folder}')

# Also check the root Files folder
print(f'\n\nChecking: {lakehouse_path}\n')
if os.path.exists(lakehouse_path):
    files = os.listdir(lakehouse_path)
    print(f'Items in /Files: {len(files)}\n')
    for f in files[:10]:  # Show first 10
        print(f'  - {f}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Ingest Delta Tables into KQL**

# CELL ********************

# ============================================================
# Save Complete KQL Commands to Lakehouse Files
# ============================================================

import io
import os

# Reload DataFrames
ndvi_df = spark.table('ndvi_stats').toPandas()
deforestation_df = spark.table('deforestation_stats').toPandas()
luc_df = spark.table('luc_stats').toPandas()
carbon_df = spark.table('carbon_stats').toPandas()

# Correct Lakehouse path (same as before)
output_folder = '/lakehouse/default/Files/kql_commands'
os.makedirs(output_folder, exist_ok=True)

print(f'Saving KQL commands to: {output_folder}\n')

# Generate and save commands
tables = [
    (ndvi_df, 'ndvi_stats'),
    (deforestation_df, 'deforestation_stats'),
    (luc_df, 'luc_stats'),
    (carbon_df, 'carbon_stats')
]

for df, table_name in tables:
    # Generate CSV content
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    csv_content = csv_buffer.getvalue()
    
    # Create KQL command
    kql_cmd = f'.ingest inline into table {table_name} <|\n{csv_content}'
    
    # Save to file
    file_path = f'{output_folder}/{table_name}_ingest.kql'
    with open(file_path, 'w') as f:
        f.write(kql_cmd)
    
    print(f'✓ {table_name}_ingest.kql ({len(kql_cmd):,} bytes)')

print(f'\n✓ All KQL commands saved to /lakehouse/default/Files/kql_commands/')
print(f'\nTo access in Fabric UI:')
print(f'1. Open your Lakehouse')
print(f'2. Click "Files" in left panel')
print(f'3. Navigate to "kql_commands" folder')
print(f'4. Download each .kql file')
print(f'5. Copy-paste content into KQL Query Editor and run')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 - Generate KQL Queries for Dashboard**

# CELL ********************

# ============================================================
# Generate KQL Queries for Power BI Dashboard
# ============================================================
# Create parameterized KQL queries for visualization.
# Save to file for reference.
# ============================================================

import json

# Reload config
config_df = spark.table('config_cache').toPandas()
config = config_df.iloc[0].to_dict()

REGION_LABEL = config['REGION_LABEL']
PROCESSED_PATH = config['PROCESSED_PATH']
region_slug = config['region_slug']

# Generate queries
queries = {
    'NDVI by Year': f'ndvi_stats | where region=="{REGION_LABEL}" | where year==_year | project year,sensor,ndvi_mean,vegetation_pct',
    
    'Deforestation by Year': f'deforestation_stats | where region=="{REGION_LABEL}" | where year==_year | project year,annual_loss_ha,cumulative_loss_ha,forest_remaining_ha',
    
    'LUC by Year': f'luc_stats | where region=="{REGION_LABEL}" | where year==_year | project luc_class_name,area_ha,area_pct,colour_hex | order by area_pct desc',
    
    'Carbon by Year': f'carbon_stats | where region=="{REGION_LABEL}" | where year==_year | project year,forest_area_ha,total_carbon,total_co2e,carbon_loss',
    
    'All Years Deforestation': f'deforestation_stats | where region=="{REGION_LABEL}" | project year,annual_loss_ha,cumulative_loss_ha | order by year asc',
    
    'All Years NDVI': f'ndvi_stats | where region=="{REGION_LABEL}" | project year,ndvi_mean,vegetation_pct | order by year asc',
    
    'All Years Carbon': f'carbon_stats | where region=="{REGION_LABEL}" | project year,total_carbon,total_co2e,carbon_loss | order by year asc',
}

# Save queries to file
queries_file = f'{PROCESSED_PATH}/{region_slug}_kql_queries.txt'
with open(queries_file, 'w') as f:
    for title, query in queries.items():
        f.write(f'-- {title}\n')
        f.write(f'{query}\n\n')

print('KQL Queries Generated and Saved:\n')
print('='*100)

for title, query in queries.items():
    print(f'\n-- {title}')
    print(query)

print('\n' + '='*100)
print(f'\n✓ Saved to: {queries_file}')
print(f'\nUse these queries in Power BI KQL connector for dashboard')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
