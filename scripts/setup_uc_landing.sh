#!/usr/bin/env bash
set -euo pipefail

# Prevent Git Bash on Windows from rewriting /Volumes paths
export MSYS_NO_PATHCONV=1

CATALOG="weather_dw"
VOLUME_PATH="dbfs:/Volumes/${CATALOG}/bronze/landing"

echo "=== 1. Creating Catalog: ${CATALOG} ==="
if ! databricks catalogs get "${CATALOG}" >/dev/null 2>&1; then
  databricks catalogs create "${CATALOG}" \
    --comment "Streaming Weather Forecast Lakehouse (Medallion + Kimball Star Schema)"
else
  echo "[OK] Catalog '${CATALOG}' already exists."
fi

echo "=== 2. Creating Medallion Schemas (bronze, silver, gold) ==="
# Note Databricks CLI positional order: schemas create <SCHEMA_NAME> <CATALOG_NAME>
for schema in bronze silver gold; do
  if ! databricks schemas get "${CATALOG}.${schema}" >/dev/null 2>&1; then
    databricks schemas create "${schema}" "${CATALOG}" \
      --comment "Medallion ${schema} layer for ${CATALOG}"
  else
    echo "[OK] Schema '${CATALOG}.${schema}' already exists."
  fi
done

echo "=== 3. Creating Managed Volume: ${CATALOG}.bronze.landing ==="
# Note Databricks CLI positional order: volumes create <CATALOG> <SCHEMA> <VOLUME> MANAGED
if ! databricks volumes read "${CATALOG}.bronze.landing" >/dev/null 2>&1; then
  databricks volumes create "${CATALOG}" bronze landing MANAGED \
    --comment "Managed Volume landing zone for hourly Open-Meteo forecasts, hash state, & checkpoints"
else
  echo "[OK] Volume '${CATALOG}.bronze.landing' already exists."
fi

echo "=== 4. Creating Landing Zone Subdirectories ==="
for dir in forecasts stations _state _checkpoints; do
  databricks fs mkdir "${VOLUME_PATH}/${dir}"
  echo "[OK] Ensured directory: ${VOLUME_PATH}/${dir}"
done

echo ""
echo "=== 5. Verification ==="
databricks schemas list "${CATALOG}"
echo ""
databricks fs ls "${VOLUME_PATH}"
