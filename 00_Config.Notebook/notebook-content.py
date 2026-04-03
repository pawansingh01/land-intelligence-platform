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

# MARKDOWN ********************

# ### **Cell 0 - Install ALL Libraries**

# CELL ********************

# ============================================================
# Install All Required Libraries for Land Intelligence Platform
# ============================================================
# Install all Python packages needed for Modules 01-06 upfront.
# Ensures no repeated installations or kernel restarts in modules.
# Fixes pydantic/typing_extensions compatibility issues.
# Run this ONCE at the start of the entire solution.
# ============================================================

import subprocess
import sys

# Upgrade pip first
subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--upgrade', 'pip', '--quiet'])

libraries = [
    # Geospatial & Vector Operations
    'geopandas',              # Vector geospatial operations
    'shapely',                # Geometry operations
    'rasterio',               # Raster I/O and manipulation
    'rioxarray',              # Raster operations with xarray
    
    # Visualization & Mapping
    'folium',                 # Interactive web maps
    'mapclassify',            # Classification schemes for mapping
    'matplotlib',             # Plotting library
    
    # Satellite Data & Remote Sensing
    'pystac-client',          # STAC client for satellite data
    'planetary-computer',     # Planetary Computer API access
    
    # Scientific Computing
    'numpy',                  # Numerical computing
    'scipy>=1.13.0',          # Scientific functions
    'pandas',                 # Data frames and analysis
    'scikit-learn',           # Machine learning
    'xarray',                 # Multi-dimensional arrays
    
    # Azure & Cloud
    'azure-kusto-data',       # Azure Kusto (KQL) data access
    'azure-kusto-ingest',     # Azure Kusto data ingestion
    
    # Compatibility
    'typing_extensions>=4.9.0',  # Type hints compatibility
    'pydantic>=2.0.0',           # Data validation
    'pydantic_core>=2.18.0'      # Data validation
]

subprocess.check_call([sys.executable, '-m', 'pip', 'install'] + libraries + ['--quiet'])

print('✓ All libraries installed successfully')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 1 - Import All Libraries (GLOBAL)**

# CELL ********************

# ============================================================
# Import All Libraries Globally
# ============================================================
# Import all libraries used across Modules 01-06B in one place.
# This cell must run before any other cell in 00_Config.
# ============================================================

# Scientific Computing
import numpy as np                          # Numerical arrays and operations
import pandas as pd                         # Data frames and analysis
import xarray as xr                         # Multi-dimensional labeled arrays

# Geospatial & Vector Operations
import geopandas as gpd                     # Vector geospatial operations
from shapely.geometry import shape, box     # Geometry creation and manipulation

# Raster Operations & I/O
import rasterio                             # Read/write raster files
import rasterio.merge                       # Merge multiple rasters
from rasterio.features import shapes as rasterio_shapes  # Convert raster to polygons
from rasterio.windows import from_bounds as window_from_bounds  # Windowed raster reading
from rasterio.crs import CRS                # Coordinate Reference System handling
from rasterio.warp import calculate_default_transform, reproject, Resampling  # CRS reprojection
from rasterio.transform import array_bounds  # Calculate bounds from transform
from rasterio.shutil import copy as rio_copy  # Copy rasters as COG

# Raster Analysis with xarray
import rioxarray as rxr                     # Raster operations with xarray integration

# Satellite Data Access
import pystac_client                        # STAC catalog client for satellite data
#import planetary_computer                   # Planetary Computer API authentication

# Visualization & Mapping
import folium                               # Interactive web maps
#import mapclassify                          # Classification schemes for choropleth maps
import matplotlib.pyplot as plt             # Plotting library
import matplotlib.colors as mcolors         # Color handling for visualizations

# Azure Cloud & Data Ingestion
#from azure.kusto.data import KustoClient, KustoConnectionStringBuilder  # Query KQL database
#from azure.kusto.ingest import QueuedIngestClient, IngestionProperties, BlobDescriptor  # Ingest data to Kusto

# Utilities
import json                                 # JSON encoding/decoding
import os                                   # Operating system operations
import warnings                             # Warning handling
warnings.filterwarnings('ignore')           # Suppress warnings

print('✓ All libraries imported successfully')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 2 — Parameters**

# PARAMETERS CELL ********************

# ============================================================
# LAND INTELLIGENCE PLATFORM — CONFIGURATION
# ============================================================
# HOW TO USE:
#   1. Edit the values below for your region and client
#   2. Run all cells to validate
#   3. Every other notebook starts with: %run './00_Config'
# ============================================================
 
# ── Platform Identity ─────────────────────────────────────
PLATFORM_NAME   = 'Land Intelligence Platform'
CLIENT_NAME     = 'Demo'
LAKEHOUSE_NAME  = 'geospatial_borneo'
 
# ── Region ────────────────────────────────────────────────
# Option A: Set country name (auto-resolves bounding box)
COUNTRY_NAME    = 'Malaysia'
BBOX_OVERRIDE   = False
 
# Option B: Set BBOX_OVERRIDE = True and enter manual coords
# Format: [min_lon, min_lat, max_lon, max_lat]
BBOX_MANUAL     = [108.0, -4.5, 119.5, 7.5]   # Borneo
 
# ── Time Range ────────────────────────────────────────────
YEAR_START      = 2000
YEAR_END        = 2024
YEAR_INTERVAL   = 2      # Process every N years
 
# ── Layer Toggles ─────────────────────────────────────────
LAYER_NDVI          = True
LAYER_DEFORESTATION = True
LAYER_LAND_USE      = True
LAYER_CARBON        = True

# ── Search Parameters ─────────────────────────────────────
SEARCH_MONTHS_START = '05-01'  # Start of satellite search window
SEARCH_MONTHS_END = '10-31'    # End of satellite search window
MAX_CLOUD_PCT = 30             # Maximum cloud cover threshold
OVERVIEW_LEVEL = 2             # 2 = 4x downsampled (faster); 0 = full resolution

# ── Units ─────────────────────────────────────────────────
UNITS = 'metric'   # 'metric' or 'imperial'

# ── Hansen GFC Parameters ──────────────────────────────────
HANSEN_YEAR_START = 2001  # Hansen GFC data starts in 2001
HANSEN_YEAR_END = 2023    # Latest Hansen GFC data available

# ── Validation Output ──────────────────────────────────────
print("=" * 60)
print("✓ CONFIGURATION LOADED")
print("=" * 60)
print(f"Platform:     {PLATFORM_NAME}")
print(f"Client:       {CLIENT_NAME}")
print(f"Country:      {COUNTRY_NAME}")
print(f"BBOX Override: {BBOX_OVERRIDE}")
print(f"Years:        {YEAR_START} to {YEAR_END} (interval: {YEAR_INTERVAL})")
print(f"Units:        {UNITS}")
print(f"Layers:       NDVI={LAYER_NDVI}, Deforest={LAYER_DEFORESTATION}, LUC={LAYER_LAND_USE}, Carbon={LAYER_CARBON}")
print(f'Search Window: {SEARCH_MONTHS_START} to {SEARCH_MONTHS_END}')
print(f'Max Cloud %:   {MAX_CLOUD_PCT}')
print(f'Overview Level: {OVERVIEW_LEVEL}')
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 3 — Resolve Bounding Box**

# CELL ********************

# ============================================================
# Resolve Study Area Bounding Box
# ============================================================
# If BBOX_OVERRIDE is False, query Natural Earth world boundaries
# from S3 to get the precise bounding box for the country.
# Otherwise, use BBOX_MANUAL provided in parameters.
# Calculate map center and region label for display.
# ============================================================
# Defensive: check required variables
required_vars = ['BBOX_OVERRIDE', 'BBOX_MANUAL', 'COUNTRY_NAME']
for var in required_vars:
    if var not in globals():
        raise RuntimeError(f"Missing required configuration variable: {var}. Please run the parameter cell first.")

world = gpd.read_file(
    'https://naturalearth.s3.amazonaws.com/110m_cultural/ne_110m_admin_0_countries.zip'
)

if BBOX_OVERRIDE:
    BBOX = BBOX_MANUAL
    REGION_LABEL = f'Custom Region ({BBOX[0]}_{BBOX[1]} to {BBOX[2]}_{BBOX[3]})'
    study_area = world.clip_by_rect(*BBOX)
else:
    match = world[world['NAME'].str.lower() == COUNTRY_NAME.lower()]
    if match.empty:
        match = world[world['NAME'].str.lower().str.contains(COUNTRY_NAME.lower())]
    if match.empty:
        raise ValueError(f'Country not found: {COUNTRY_NAME}. Set BBOX_OVERRIDE=True.')
    bounds = match.total_bounds
    BBOX = list(bounds)
    REGION_LABEL = COUNTRY_NAME
    study_area = match

print(f'Region    : {REGION_LABEL}')
print(f'BBOX      : {[round(x, 3) for x in BBOX]}')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 4 — Derive Runtime Constants**

# CELL ********************

# ============================================================
# Derive Runtime Constants from Configuration
# ============================================================
# Calculate dependent variables based on parameters:
# - YEARS: List of years from YEAR_START to YEAR_END by YEAR_INTERVAL
# - UTM_CRS: Compute UTM zone from study area center
# - File paths: BASE_PATH, RAW_PATH, PROCESSED_PATH, MAP_LAYERS_PATH
# - Area conversion factor: hectares or km2
# ============================================================
YEARS = list(range(YEAR_START, YEAR_END + 1, YEAR_INTERVAL))
 
MAP_CENTER_LAT = (BBOX[1] + BBOX[3]) / 2
MAP_CENTER_LON = (BBOX[0] + BBOX[2]) / 2
 
# Auto-derive UTM CRS from study area centre
utm_zone = int((MAP_CENTER_LON + 180) / 6) + 1
utm_epsg = 32600 + utm_zone if MAP_CENTER_LAT >= 0 else 32700 + utm_zone
UTM_CRS  = f'EPSG:{utm_epsg}'
 
# Lakehouse paths
BASE_PATH       = '/lakehouse/default/Files'
RAW_PATH        = f'{BASE_PATH}/raw'
PROCESSED_PATH  = f'{BASE_PATH}/processed'
MAP_LAYERS_PATH = f'{BASE_PATH}/map_layers'
 
# Units
if UNITS == 'metric':
    AREA_UNIT = 'hectares'; AREA_UNIT_SHORT = 'ha'
    CARBON_UNIT = 'tonnes'
    AREA_CONVERSION = 1.0; CARBON_CONVERSION = 1.0
else:
    AREA_UNIT = 'acres'; AREA_UNIT_SHORT = 'ac'
    CARBON_UNIT = 'short tons'
    AREA_CONVERSION = 2.47105; CARBON_CONVERSION = 1.10231
 
region_slug  = REGION_LABEL.lower().replace(' ', '_').replace(',', '')
REPORT_TITLE = f'{PLATFORM_NAME} | {CLIENT_NAME} | {REGION_LABEL} | {YEAR_START}-{YEAR_END}'
print(f'Years     : {YEARS}')
print(f'UTM CRS   : {UTM_CRS}')
print(f'Centre    : {MAP_CENTER_LAT:.3f}N {MAP_CENTER_LON:.3f}E')
print(f'Area unit : {AREA_UNIT}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 5 — Create Folder Structure**

# CELL ********************

# ============================================================
# Create Lakehouse Folder Structure
# ============================================================
# Create /raw/, /processed/, and /map_layers/ directories
# in the Lakehouse for storing intermediate and output files.
# ============================================================
for folder in [RAW_PATH, PROCESSED_PATH, MAP_LAYERS_PATH]:
    os.makedirs(folder, exist_ok=True)
    print(f'Ready: {folder}')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Cell 6 - Cache Configuration to Delta Table**

# CELL ********************

# ============================================================
# Cache Configuration Variables to Delta Table
# ============================================================
# Store all configuration variables in a Delta table so other
# modules can load from cache instead of re-running 00_Config.
# This eliminates redundant downloads and kernel restarts.
# ============================================================
import json

config_dict = {
    'PLATFORM_NAME': PLATFORM_NAME,
    'CLIENT_NAME': CLIENT_NAME,
    'LAKEHOUSE_NAME': LAKEHOUSE_NAME,
    'COUNTRY_NAME': COUNTRY_NAME,
    'BBOX_OVERRIDE': BBOX_OVERRIDE,
    'BBOX_MANUAL': json.dumps(BBOX_MANUAL),
    'BBOX': json.dumps(BBOX),
    'YEAR_START': YEAR_START,
    'YEAR_END': YEAR_END,
    'YEAR_INTERVAL': YEAR_INTERVAL,
    'YEARS': json.dumps(YEARS),
    'REGION_LABEL': REGION_LABEL,
    'MAP_CENTER_LAT': MAP_CENTER_LAT,
    'MAP_CENTER_LON': MAP_CENTER_LON,
    'UTM_CRS': UTM_CRS,
    'BASE_PATH': BASE_PATH,
    'RAW_PATH': RAW_PATH,
    'PROCESSED_PATH': PROCESSED_PATH,
    'MAP_LAYERS_PATH': MAP_LAYERS_PATH,
    'AREA_UNIT': AREA_UNIT,
    'AREA_UNIT_SHORT': AREA_UNIT_SHORT,
    'CARBON_UNIT': CARBON_UNIT,
    'AREA_CONVERSION': AREA_CONVERSION,
    'CARBON_CONVERSION': CARBON_CONVERSION,
    'region_slug': region_slug,
    'REPORT_TITLE': REPORT_TITLE,
    'UNITS': UNITS,
    'LAYER_NDVI': LAYER_NDVI,
    'LAYER_DEFORESTATION': LAYER_DEFORESTATION,
    'LAYER_LAND_USE': LAYER_LAND_USE,
    'LAYER_CARBON': LAYER_CARBON,
    'SEARCH_MONTHS_START': SEARCH_MONTHS_START,
    'SEARCH_MONTHS_END': SEARCH_MONTHS_END,
    'MAX_CLOUD_PCT': MAX_CLOUD_PCT,
    'OVERVIEW_LEVEL': OVERVIEW_LEVEL,
    'HANSEN_YEAR_START': HANSEN_YEAR_START,
    'HANSEN_YEAR_END': HANSEN_YEAR_END,
}

config_df = pd.DataFrame([config_dict])
spark.createDataFrame(config_df).write.format('delta') \
    .mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable('config_cache')

print('✓ Configuration cached to Delta table: config_cache')
print(f'Variables cached: {len(config_dict)}')
print(f'Region: {REGION_LABEL}')
print(f'BBOX: {BBOX}')
print('00_Config complete.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
