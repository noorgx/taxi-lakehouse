-- Unity Catalog governance for the taxi catalog (applied by Terraform grants plus this file for
-- functions that Terraform does not manage). Groups come from Entra ID through SCIM.

-- Analysts see gold; driver pay in silver is masked for everyone outside finance.
CREATE OR REPLACE FUNCTION taxi.silver.mask_driver_pay(v DOUBLE)
  RETURN CASE WHEN is_account_group_member('finance') THEN v ELSE NULL END;
ALTER TABLE taxi.silver.trips ALTER COLUMN driver_pay SET MASK taxi.silver.mask_driver_pay;

-- Borough analysts see only their borough's pickups in gold demand.
CREATE OR REPLACE FUNCTION taxi.gold.borough_filter(b STRING)
  RETURN is_account_group_member('data_platform') OR is_account_group_member(concat('borough_', lower(b)));
ALTER TABLE taxi.gold.zone_hour_demand SET ROW FILTER taxi.gold.borough_filter ON (borough);

-- Tags drive discovery and retention policies.
ALTER TABLE taxi.silver.trips SET TAGS ('domain' = 'mobility', 'pii' = 'none', 'refresh' = 'daily');
ALTER TABLE taxi.silver.trips ALTER COLUMN driver_pay SET TAGS ('sensitivity' = 'confidential');
COMMENT ON TABLE taxi.silver.trips IS 'One row per trip, yellow cabs and app rides, deduplicated by trip_id';
