#!/bin/bash
set -euo pipefail

# Workspace is already reconstructed by the init container at /workspace/
cd /workspace

# Copy shared files baked into the image into the workspace
mkdir -p prefect
cp /opt/workspace/pyproject.toml         .
cp /opt/workspace/uv.lock                .
cp /opt/workspace/prefect/get_env.py     prefect/
cp /opt/workspace/prefect/get_dlt_dir.py prefect/

# Run deploy - build + push + register in Prefect
prefect --no-prompt deploy \
  -n "${DEPLOYMENT_PATTERN}" \
  --prefect-file "prefect/connectors/${CONNECTOR_NAME}/prefect.yaml"

echo "Used deployment pattern: ${DEPLOYMENT_PATTERN}"

# removes build cache and  dangling images only
docker builder prune -f
docker image prune -f