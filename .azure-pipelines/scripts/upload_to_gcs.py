r"""Upload files to Google Cloud Storage with Secret Manager integration.

This module provides functionality to upload files and directories to Google Cloud
Storage (GCS) using credentials stored in Google Secret Manager. It replaces the
legacy bash script upload_to_gcs.sh with a pure Python implementation.

The script performs the following operations:
1. Decodes a base64-encoded service account key for Secret Manager access
2. Fetches GCS upload credentials from Secret Manager
3. Uploads files from a local source directory to a specified GCS bucket

Exit Codes:
    0: Success
    1: Source path does not exist
    2: Failed to decode service account key
    3: Failed to fetch secret from Secret Manager or extract project_id
    4: Failed to initialize GCS client
    5: Upload completed with errors (partial failure)

Example:
    Upload a directory to GCS:
        $ python upload_to_gcs.py \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "gcs-uploader-key" \
            --bucket "my-bucket" \
            --path "artifacts/docs" \
            --source "./site"

See Also:
    UPLOAD_TO_GCS_MIGRATION.md for migration guide from bash version

"""

import argparse
import base64
import json
import logging
import sys
from pathlib import Path

from google.cloud import secretmanager, storage
from google.oauth2 import service_account

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    """Parse and validate command line arguments.

    Returns:
        argparse.Namespace: Parsed command line arguments containing:
            - sa_key: Base64-encoded Secret Manager service account
            - secret_name: Name of the secret in Secret Manager
            - bucket: GCS bucket name
            - path: Destination path within the bucket
            - source: Local source directory or file path

    """
    parser = argparse.ArgumentParser(
        description="Upload files to GCS using Secret Manager credentials",
    )
    parser.add_argument(
        "--sa-key",
        dest="sa_key",
        required=True,
        help="Base64 encoded service account for Secret Manager",
    )
    parser.add_argument(
        "--secret-name",
        dest="secret_name",
        required=True,
        help="Secret name in GCP Secret Manager (e.g., 'my-secret-name')",
    )
    parser.add_argument(
        "--bucket",
        dest="bucket",
        required=True,
        help="GCS bucket name (without gs:// prefix)",
    )
    parser.add_argument(
        "--path",
        dest="path",
        required=True,
        help="Path within the bucket",
    )
    parser.add_argument(
        "--source",
        dest="source",
        required=True,
        help="Local source directory to upload",
    )
    return parser.parse_args()


def get_secret_manager_credentials(sa_key_b64: str) -> service_account.Credentials:
    """Decode and load Secret Manager reader credentials from base64 string.

    Args:
        sa_key_b64: Base64-encoded service account JSON key for accessing
            Secret Manager. This should contain the full service account
            credentials including project_id, client_email, and private_key.

    Returns:
        service_account.Credentials: Google Cloud service account credentials
            configured for Secret Manager API access.

    Raises:
        SystemExit: Exits with code 2 if the service account key cannot be
            decoded or parsed. Logs exception details before exiting.

    """
    try:
        sa_json = base64.b64decode(sa_key_b64).decode("utf-8")
        sa_info = json.loads(sa_json)
        return service_account.Credentials.from_service_account_info(sa_info)
    except (base64.binascii.Error, json.JSONDecodeError, ValueError):
        logger.exception("❌ Error: Failed to decode service account key")
        sys.exit(2)


def fetch_gcs_credentials(
    sm_credentials: service_account.Credentials,
    secret_name: str,
) -> service_account.Credentials:
    """Fetch GCS service account credentials from Secret Manager.

    This function retrieves a service account key stored in Google Secret Manager
    and returns it as credentials for GCS operations. The project_id is automatically
    extracted from the Secret Manager credentials to construct the full secret path.

    Args:
        sm_credentials: Service account credentials with Secret Manager access.
            Must have secretmanager.versions.access permission on the target secret.
        secret_name: Name of the secret in Secret Manager (not the full resource path).
            Example: "gcs-uploader-key" will be expanded to
            "projects/{project_id}/secrets/gcs-uploader-key/versions/latest"

    Returns:
        service_account.Credentials: Google Cloud service account credentials
            for GCS bucket operations.

    Raises:
        SystemExit: Exits with code 3 if:
            - project_id cannot be extracted from sm_credentials
            - Secret Manager API call fails
            - Retrieved secret is not valid JSON
            Logs exception details before exiting.

    """
    logger.info("🔑 Fetching service account from Secret Manager...")

    # Extract project_id from the Secret Manager credentials
    project_id = sm_credentials.project_id
    if not project_id:
        logger.error("❌ Error: Could not extract project_id from service account")
        sys.exit(3)

    # Construct full secret path (projects/PROJECT_ID/secrets/NAME/versions/latest)
    full_secret_path = f"projects/{project_id}/secrets/{secret_name}/versions/latest"
    logger.debug("Using secret path: %s", full_secret_path)

    try:
        client = secretmanager.SecretManagerServiceClient(credentials=sm_credentials)
        response = client.access_secret_version(name=full_secret_path)
        sa_json = response.payload.data.decode("utf-8")
        sa_info = json.loads(sa_json)
        return service_account.Credentials.from_service_account_info(sa_info)
    except Exception:
        logger.exception("❌ Error: Failed to fetch secret from Secret Manager")
        sys.exit(3)


def upload_directory_to_gcs(
    credentials: service_account.Credentials,
    bucket_name: str,
    gcs_path: str,
    source_dir: Path,
) -> None:
    """Upload all files from a local directory to a GCS bucket.

    Recursively uploads all files from the source directory to the specified
    GCS bucket, preserving the directory structure. If the source is a single
    file, uploads only that file.

    Args:
        credentials: Service account credentials with storage.objects.create
            permission on the target bucket.
        bucket_name: Name of the GCS bucket (without gs:// prefix).
            Example: "my-bucket-name"
        gcs_path: Destination path prefix within the bucket. Will be normalized
            to end with "/" if non-empty. Example: "artifacts/docs" becomes
            "artifacts/docs/"
        source_dir: Path to local directory or file to upload. If a directory,
            all files are uploaded recursively. If a file, only that file is uploaded.

    Raises:
        SystemExit: Exits with code 4 if GCS client initialization fails.
            Exits with code 5 if any files fail to upload.
            Logs exception details before exiting.

    Note:
        - Skips directories (only files are uploaded)
        - Preserves relative paths from source_dir in GCS
        - Logs progress for each uploaded file in debug mode
        - Reports summary of successful and failed uploads

    """
    logger.info("🔐 Authenticating with GCP...")

    try:
        client = storage.Client(credentials=credentials)
        bucket = client.bucket(bucket_name)
    except Exception:
        logger.exception("❌ Error: Failed to initialize GCS client")
        sys.exit(4)

    # Normalize GCS path
    gcs_prefix = gcs_path.rstrip("/")
    if gcs_prefix:
        gcs_prefix += "/"

    logger.info("⬆️  Uploading to gs://%s/%s", bucket_name, gcs_prefix)

    # Collect all files to upload
    files_to_upload = []
    if source_dir.is_file():
        files_to_upload.append(source_dir)
    else:
        files_to_upload = list(source_dir.rglob("*"))
        files_to_upload = [f for f in files_to_upload if f.is_file()]

    if not files_to_upload:
        logger.warning("⚠️  No files found in %s", source_dir)
        return

    uploaded_count = 0
    failed_count = 0

    for local_file in files_to_upload:
        try:
            # Calculate relative path for GCS
            if source_dir.is_file():
                relative_path = local_file.name
            else:
                relative_path = local_file.relative_to(source_dir)

            blob_name = f"{gcs_prefix}{relative_path}"
            blob = bucket.blob(blob_name)

            # Upload file
            blob.upload_from_filename(str(local_file))
            uploaded_count += 1
            logger.debug("  ✓ %s → gs://%s/%s", local_file, bucket_name, blob_name)

        except Exception:
            logger.exception("  ✗ Failed to upload %s", local_file)
            failed_count += 1

    if failed_count > 0:
        logger.error(
            "❌ Upload completed with errors: %d succeeded, %d failed",
            uploaded_count,
            failed_count,
        )
        sys.exit(5)
    else:
        logger.info("✅ Upload complete! Uploaded %d files.", uploaded_count)


def main() -> None:
    """Execute the GCS upload workflow.

    Orchestrates the complete upload process:
    1. Parse and validate command line arguments
    2. Verify source path exists
    3. Decode Secret Manager credentials
    4. Fetch GCS upload credentials from Secret Manager
    5. Upload files to GCS bucket

    The function exits with appropriate error codes on any failure.
    See module docstring for complete list of exit codes.

    """
    args = parse_args()

    # Validate source directory
    source_path = Path(args.source)
    if not source_path.exists():
        logger.error("❌ Error: Source path does not exist: %s", args.source)
        sys.exit(1)

    # Get Secret Manager credentials
    sm_credentials = get_secret_manager_credentials(args.sa_key)

    # Fetch GCS credentials from Secret Manager
    gcs_credentials = fetch_gcs_credentials(sm_credentials, args.secret_name)

    # Upload files to GCS
    upload_directory_to_gcs(gcs_credentials, args.bucket, args.path, source_path)


if __name__ == "__main__":
    main()
