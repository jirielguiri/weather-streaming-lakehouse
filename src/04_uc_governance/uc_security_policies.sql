-- =============================================================================
-- Phase 4A-1: Unity Catalog Fine-Grained Governance (Row Filter & Column Masks)
-- Target: weather_dw.gold.dim_station
-- Teradata Parallel: Replaces multi-tenant secure views with dynamic UC policies
-- =============================================================================

USE CATALOG weather_dw;
USE SCHEMA gold;

-- 1. Column Mask Function: Coarsen exact GPS coordinates for non-admin roles
CREATE OR REPLACE FUNCTION weather_dw.gold.mask_gps_coordinate(coord DOUBLE)
RETURNS DOUBLE
COMMENT 'Masks exact station GPS coordinates to ~11km precision for non-admin users'
RETURN CASE
    WHEN is_account_group_member('weather_admins') THEN coord
    ELSE ROUND(coord, 1)
END;

-- 2. Row Filter Function: Restrict stations by regional tenant
CREATE OR REPLACE FUNCTION weather_dw.gold.filter_station_region(region_col STRING)
RETURNS BOOLEAN
COMMENT 'Row-Level Security: restricts non-admin analysts to CENTRAL_BOHEMIA stations'
RETURN is_account_group_member('weather_admins') OR region_col = 'CENTRAL_BOHEMIA';

-- 3. Attach Column Masks to gold.dim_station
ALTER TABLE weather_dw.gold.dim_station
ALTER COLUMN latitude SET MASK weather_dw.gold.mask_gps_coordinate;

ALTER TABLE weather_dw.gold.dim_station
ALTER COLUMN longitude SET MASK weather_dw.gold.mask_gps_coordinate;

-- 4. Attach Row Filter to gold.dim_station
ALTER TABLE weather_dw.gold.dim_station
SET ROW FILTER weather_dw.gold.filter_station_region ON (region);

-- -----------------------------------------------------------------------------
-- Optional Toggle-Off Commands (if you want to show unfiltered rows during a demo)
-- -----------------------------------------------------------------------------
-- ALTER TABLE weather_dw.gold.dim_station DROP ROW FILTER;
-- ALTER TABLE weather_dw.gold.dim_station ALTER COLUMN latitude DROP MASK;
-- ALTER TABLE weather_dw.gold.dim_station ALTER COLUMN longitude DROP MASK;