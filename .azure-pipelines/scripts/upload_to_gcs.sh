#!/usr/bin/env bash
# scripts/upload-to-gcs.sh
#
# Fetches a GCP service account from Secret Manager and uploads files to GCS.
#
# Usage:
#   upload-to-gcs.sh --sa-key <B64_KEY> --secret-name <NAME> --bucket <BUCKET> --path <PATH> --source <DIR>
#
# Example (Azure Pipeline):
#   - bash: |
#       bash .azure-pipelines/scripts/upload-to-gcs.sh \
#         --sa-key "$GCP_READER_SA_B64" \
#         --secret-name "your-secret-name" \
#         --bucket "your-bucket-name" \
#         --path "folder/path" \
#         --source "$(Build.ArtifactStagingDirectory)/files"
#     env:
#       GCP_READER_SA_B64: $(your-secret-manager-reader-sa-key)
#     displayName: 'Upload to GCS'

set -euo pipefail

# Default values
SA_KEY_B64=""
SECRET_NAME=""
GCS_BUCKET=""
GCS_PATH=""
SOURCE_DIR=""

# Parse named arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --sa-key)
      SA_KEY_B64="$2"
      shift 2
      ;;
    --secret-name)
      SECRET_NAME="$2"
      shift 2
      ;;
    --bucket)
      GCS_BUCKET="$2"
      shift 2
      ;;
    --path)
      GCS_PATH="$2"
      shift 2
      ;;
    --source)
      SOURCE_DIR="$2"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 --sa-key <B64> --secret-name <NAME> --bucket <BUCKET> --path <PATH> --source <DIR>"
      echo ""
      echo "Options:"
      echo "  --sa-key        Base64 encoded service account for Secret Manager"
      echo "  --secret-name   Secret name in GCP Secret Manager"
      echo "  --bucket        GCS bucket name (without gs:// prefix)"
      echo "  --path          Path within the bucket"
      echo "  --source        Local source directory to upload"
      exit 0
      ;;
    *)
      echo "❌ Unknown option: $1"
      exit 1
      ;;
  esac
done

# Validate required parameters
if [[ -z "$SA_KEY_B64" || -z "$SECRET_NAME" || -z "$GCS_BUCKET" || -z "$GCS_PATH" || -z "$SOURCE_DIR" ]]; then
  echo "❌ Error: Missing required parameters. Use --help for usage."
  exit 1
fi

echo "🔑 Fetching service account from Secret Manager..."
gcp-secret -sa "$SA_KEY_B64" "$SECRET_NAME" 2>&1 | \
  grep -A 100 '^  "type":' | \
  sed '/^✅/,$d' > /tmp/sa_raw.json

# Add opening brace if missing
if ! grep -q '^{' /tmp/sa_raw.json; then
  echo "{" > /tmp/sa.json
  cat /tmp/sa_raw.json >> /tmp/sa.json
else
  cat /tmp/sa_raw.json > /tmp/sa.json
fi

# Validate JSON
if ! jq -e . /tmp/sa.json >/dev/null 2>&1; then
  echo "❌ Error: Failed to extract valid service account JSON"
  rm -f /tmp/sa.json /tmp/sa_raw.json
  exit 1
fi

rm -f /tmp/sa_raw.json

echo "🔐 Authenticating with GCP..."
gcloud auth activate-service-account --key-file=/tmp/sa.json

echo "⬆️  Uploading to gs://${GCS_BUCKET}/${GCS_PATH}/"
gsutil -m rsync -r "${SOURCE_DIR}/" "gs://${GCS_BUCKET}/${GCS_PATH}/"

echo "🧹 Cleaning up credentials..."
shred -u /tmp/sa.json || rm -f /tmp/sa.json

echo "✅ Upload complete!"