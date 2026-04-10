#!/bin/bash
set -euo pipefail

# Workspace is already reconstructed by the init container at /workspace/
cd /workspace

# Copy shared files baked into the image into the workspace. Keep them at
# their repository paths for Docker build context and inside the connector
# directory for bare imports during `prefect deploy`.
mkdir -p prefect
mkdir -p prefect/templates
mkdir -p prefect/connectors/${CONNECTOR_NAME}/templates
cp /opt/workspace/pyproject.toml         .
cp /opt/workspace/uv.lock                .
cp /opt/workspace/prefect/get_env.py     prefect/
cp /opt/workspace/prefect/get_dlt_dir.py prefect/
cp /opt/workspace/prefect/alert.py       prefect/alert.py
cp -r /opt/workspace/prefect/templates/. prefect/templates/
cp prefect/alert.py                      prefect/connectors/${CONNECTOR_NAME}/alert.py
cp -r prefect/templates/.                prefect/connectors/${CONNECTOR_NAME}/templates/

# Run deploy - build + push + register in Prefect
prefect --no-prompt deploy \
  -n "${DEPLOYMENT_PATTERN}" \
  --prefect-file "prefect/connectors/${CONNECTOR_NAME}/prefect.yaml"

echo "Used deployment pattern: ${DEPLOYMENT_PATTERN}"

# removes build cache and  dangling images only
docker builder prune -f
docker image prune -f