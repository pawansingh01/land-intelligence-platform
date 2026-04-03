# land-intelligence-platform
End-to-end geospatial analytics solution on Microsoft Fabric for monitoring forest health, carbon stock, and deforestation across Malaysia (2000-2024).

## Overview

- **Platform:** Microsoft Fabric (Notebooks, Lakehouse, KQL Database)
- **Region:** Malaysia
- **Time Period:** 2000-2024
- **Data Sources:** 
  - Planetary Computer (Sentinel-2 NDVI)
  - Hansen/USGS (Forest loss)
  - ESA WorldCover (Land use classification)

## Architecture

### Modules
1. **Module 00** - Configuration & Setup
2. **Module 01** - Geospatial Fundamentals
3. **Module 02** - NDVI Analysis (13 years)
4. **Module 03** - Deforestation Tracking (23 years)
5. **Module 04** - Land Use Classification
6. **Module 05** - Carbon & Biomass Estimation
7. **Module 06A** - Eventhouse Ingestion (KQL)
8. **Module 06B** - Power BI Semantic Model

### Data Pipeline
Satellite Imagery (Planetary Computer)
↓
Python/Spark Processing (Fabric Notebooks)
↓
Delta Lake (Lakehouse Tables)
↓
KQL Database (Eventhouse)
↓
Power BI Semantic Model
↓
Interactive Dashboards & Reports

## Key Outputs

- **Delta Tables:** 13 tables with analysis results
- **KQL Tables:** 4 tables in Eventhouse (ndvi_stats, deforestation_stats, luc_stats, carbon_stats)
- **Maps:** GeoJSON reference layers for Azure Maps
- **Queries:** 7 parameterized KQL queries for Power BI
- **DAX Measures:** 11+ measures for analytics

## Results Summary

| Metric | Value |
|--------|-------|
| NDVI Years | 13 (2000-2024) |
| Peak Carbon Stock | 58.5M tonnes (2008) |
| Deforestation Years | 23 (2001-2023) |
| Land Use Years | 2 (2020-2021) |
| Countries Analyzed | Malaysia + neighbors |

## Setup & Installation

### Prerequisites
- Microsoft Fabric workspace with capacity
- Lakehouse: `geospatial_borneo`
- KQL Database: `land_intelligence_db`
- Power BI (Pro license for publishing)

### Configuration

Edit `00_Config` notebook parameters:
```python
COUNTRY_NAME = 'Malaysia'
YEAR_START = 2000
YEAR_END = 2024
REGION_LABEL = 'Malaysia'
BBOX_MANUAL = [100.0857, 0.7731, 119.1819, 6.9281]
```

## Running the Pipeline

Execute notebooks in sequence:
1. `00_Config` - Initialize configuration
2. `Module_01_Fundamentals` - Extract study area
3. `Module_02_NDVI` - Process vegetation data
4. `Module_03_Deforestation` - Track forest loss
5. `Module_04_LandUse` - Classify land use
6. `Module_05_Carbon` - Calculate carbon stock
7. `Module_06A_Eventhouse` - Ingest to KQL
8. `Module_06B_PowerBI` - Create semantic model

Then create Power BI dashboards from the semantic model.

## Performance Notes

- ⚠️ Module 04 Cell 8 (LUC vectorization) is slow - vectorizes large rasters
- ⚠️ NDVI time series requires Planetary Computer API access
- ✅ All other modules complete in 5-15 minutes

## Technology Stack

- **Data Processing:** PySpark, Python, NumPy, GeoPandas
- **Geospatial:** Rasterio, RioXarray, Shapely
- **Data Storage:** Delta Lake, Azure Data Lake Storage
- **Analytics:** KQL, DAX, Power BI
- **APIs:** Planetary Computer, USGS, ESA

## Outputs Location

**Lakehouse (Files):**
- `/raw/` - Original data
- `/processed/` - Analysis outputs
- `/map_layers/` - GeoJSON and raster maps
- `/kql_commands/` - KQL inline ingest commands

**Lakehouse (Tables):**
- `pbi_fact_land_intelligence` - Unified fact table
- `pbi_dim_date` - Date dimension
- `pbi_dim_geography` - Geography dimension
- `pbi_luc_composition` - Land use breakdown
- `ndvi_stats`, `deforestation_stats`, `luc_stats`, `carbon_stats` - Analysis tables

**Eventhouse (KQL Database):**
- `land_intelligence_db.ndvi_stats`
- `land_intelligence_db.deforestation_stats`
- `land_intelligence_db.luc_stats`
- `land_intelligence_db.carbon_stats`

## Reports & Dashboards

- Power BI Semantic Model: `LIP_SemanticModel`
- Power BI Report: `LIP Report`
- Available Dashboards:
  - NDVI Analysis
  - Carbon Stock Analysis
  - Deforestation Hotspots
  - Land Use Classification

## Author

Created with Microsoft Fabric, Planetary Computer, and USGS data.

## License

MIT License - See LICENSE file

## Contributing

Contributions welcome! Please fork and submit pull requests.

## Support

For issues or questions, open a GitHub issue.

---

**Last Updated:** April 3, 2026  
**Status:** ✅ Complete & Operational
