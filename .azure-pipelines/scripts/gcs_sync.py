r"""Manage files in Google Cloud Storage with Secret Manager integration.

This module provides unified functionality to upload and download files and directories
to/from Google Cloud Storage (GCS) using credentials stored in Google Secret Manager.
It consolidates the functionality of upload_to_gcs.py and download_from_gcs.py into a
single utility with operation-based flags.

The script performs the following operations:
1. Decodes a base64-encoded service account key for Secret Manager access
2. Fetches GCS credentials from Secret Manager
3. Uploads or downloads files to/from a specified GCS bucket

Exit Codes:
    0: Success
    1: Source/destination path error
    2: Failed to decode service account key
    3: Failed to fetch secret from Secret Manager or extract project_id
    4: Failed to initialize GCS client
    5: Operation completed with errors (partial failure)
    6: No files found in GCS path (download only)

Example:
    Upload a directory to GCS:
        $ python gcs_sync.py \
            --operation upload \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "gcs-key" \
            --bucket "my-bucket" \
            --path "artifacts/docs" \
            --source "./site"

    Download from GCS:
        $ python gcs_sync.py \
            --operation download \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "gcs-key" \
            --bucket "my-bucket" \
            --path "artifacts/docs" \
            --destination "./local-docs"

    Download with prefix filter:
        $ python gcs_sync.py \
            --operation download \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "gcs-key" \
            --bucket "my-bucket" \
            --path "artifacts/" \
            --destination "./downloads" \
            --prefix

See Also:
    Legacy scripts: upload_to_gcs.py, download_from_gcs.py

"""

from __future__ import annotations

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
        argparse.Namespace: Parsed command line arguments with
            operation-specific options.

    """
    parser = argparse.ArgumentParser(
        description="Sync files with GCS using Secret Manager credentials",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Upload files to GCS
  python gcs_sync.py --operation upload --sa-key "$KEY" --secret-name "gcs-key" \\
    --bucket "my-bucket" --path "artifacts/docs" --source "./site"

  # Download files from GCS
  python gcs_sync.py --operation download --sa-key "$KEY" --secret-name "gcs-key" \\
    --bucket "my-bucket" --path "artifacts/docs" --destination "./local-docs"

  # Download with prefix filter
  python gcs_sync.py --operation download --sa-key "$KEY" --secret-name "gcs-key" \\
    --bucket "my-bucket" --path "artifacts/" --destination "./downloads" --prefix
        """,
    )

    # Operation type (required)
    parser.add_argument(
        "--operation",
        dest="operation",
        required=True,
        choices=["upload", "download"],
        help="Operation to perform: upload files to GCS or download files from GCS",
    )

    # Common arguments required for both upload and download operations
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

    # Upload-specific arguments
    parser.add_argument(
        "--source",
        dest="source",
        help=(
            "Local source directory or file to upload "
            "(required when --operation=upload)"
        ),
    )

    # Download-specific arguments
    parser.add_argument(
        "--destination",
        dest="destination",
        help=(
            "Local destination directory or file path "
            "(required when --operation=download)"
        ),
    )
    parser.add_argument(
        "--prefix",
        dest="prefix",
        action="store_true",
        help="Download all files matching path prefix (download operation only)",
    )

    args = parser.parse_args()

    # Validate operation-specific required arguments
    if args.operation == "upload" and not args.source:
        parser.error("--source is required for upload operation")
    if args.operation == "download" and not args.destination:
        parser.error("--destination is required for download operation")

    return args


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
            Example: "gcs-key" will be expanded to
            "projects/{project_id}/secrets/gcs-key/versions/latest"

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


def upload_to_gcs(
    credentials: service_account.Credentials,
    bucket_name: str,
    gcs_path: str,
    source_dir: Path,
) -> None:
    """Upload files from a local directory or file to a GCS bucket.

    Recursively uploads all files from the source directory to the specified
    GCS bucket, preserving the directory structure. If the source is a single
    file, uploads only that file to the specified GCS path.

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
        - Skips directories during recursive upload (only files are uploaded)
        - Preserves relative directory structure in GCS destination
        - Logs detailed progress for each file when debug logging enabled
        - Reports summary with count of successful and failed uploads
        - Single file upload places file directly at gcs_path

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


def _get_blobs_to_download(
    bucket: storage.Bucket,
    gcs_path: str,
    *,
    as_prefix: bool = False,
) -> list[storage.Blob]:
    """Get list of blobs to download from GCS.

    Args:
        bucket: GCS bucket instance.
        gcs_path: Path in the bucket (file or prefix).
        as_prefix: If True, treat gcs_path as prefix filter.
            Must be specified as keyword argument.

    Returns:
        List of blobs to download.

    """
    gcs_prefix = gcs_path.rstrip("/")
    if gcs_prefix and as_prefix:
        gcs_prefix += "/"

    if as_prefix:
        return list(bucket.list_blobs(prefix=gcs_prefix))

    # Try single file first
    blob = bucket.blob(gcs_path)
    if blob.exists():
        return [blob]

    # Fallback to prefix search
    return list(bucket.list_blobs(prefix=gcs_prefix))


def _calculate_local_path(
    blob: storage.Blob,
    destination: Path,
    gcs_prefix: str,
    *,
    is_multi_file: bool,
) -> Path:
    """Calculate local file path for a GCS blob.

    Args:
        blob: GCS blob to download.
        destination: Base destination path.
        gcs_prefix: GCS prefix to strip from blob name.
        is_multi_file: Whether downloading multiple files.
            Must be specified as keyword argument.

    Returns:
        Local file path for the blob.

    """
    if not is_multi_file:
        return destination

    # Preserve directory structure
    if gcs_prefix:
        relative_path = blob.name.replace(gcs_prefix, "", 1).lstrip("/")
    else:
        relative_path = blob.name

    return destination / relative_path


def _download_single_blob(
    blob: storage.Blob,
    local_file: Path,
    bucket_name: str,
) -> bool:
    """Download a single blob to local filesystem.

    Args:
        blob: GCS blob to download.
        local_file: Local file path for download.
        bucket_name: Name of the GCS bucket.

    Returns:
        True if download succeeded, False otherwise.

    """
    try:
        local_file.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(local_file))
        logger.debug("  ✓ gs://%s/%s → %s", bucket_name, blob.name, local_file)
    except Exception:
        logger.exception("  ✗ Failed to download %s", blob.name)
        return False
    else:
        return True


def download_from_gcs(
    credentials: service_account.Credentials,
    bucket_name: str,
    gcs_path: str,
    destination_path: Path,
    *,
    as_prefix: bool = False,
) -> None:
    """Download files from a GCS bucket to a local directory.

    Downloads files from the specified GCS bucket to the local filesystem,
    preserving the directory structure. Supports downloading individual files
    or entire directory trees using prefix matching.

    Args:
        credentials: Service account credentials with storage.objects.get
            permission on the target bucket.
        bucket_name: Name of the GCS bucket (without gs:// prefix).
            Example: "my-bucket-name"
        gcs_path: Source path in the bucket. Can be a specific file or a
            directory prefix. Example: "artifacts/docs" or "artifacts/file.zip"
        destination_path: Path to local directory or file for download.
            If downloading multiple files, this must be a directory.
        as_prefix: If True, treat gcs_path as a prefix filter and download
            all matching files. If False, attempt to download a single file/object.
            Must be specified as keyword argument.

    Raises:
        SystemExit: Exits with code 1 if destination directory cannot be created.
            Exits with code 4 if GCS client initialization fails.
            Exits with code 5 if any files fail to download.
            Exits with code 6 if no files found in GCS path.
            Logs exception details before exiting.

    Note:
        - Creates destination directories automatically as needed
        - Preserves GCS directory structure in local filesystem
        - Logs detailed progress for each file when debug logging enabled
        - Reports summary with count of successful and failed downloads
        - Single file download places file at destination_path directly
        - Prefix mode automatically creates subdirectories matching GCS structure

    """
    logger.info("🔐 Authenticating with GCP...")

    try:
        client = storage.Client(credentials=credentials)
        bucket = client.bucket(bucket_name)
    except Exception:
        logger.exception("❌ Error: Failed to initialize GCS client")
        sys.exit(4)

    logger.info("⬇️  Downloading from gs://%s/%s", bucket_name, gcs_path)

    # Get blobs to download
    blobs = _get_blobs_to_download(bucket, gcs_path, as_prefix=as_prefix)

    if not blobs:
        logger.error("❌ Error: No files found at gs://%s/%s", bucket_name, gcs_path)
        sys.exit(6)

    # Download all blobs
    gcs_prefix = gcs_path.rstrip("/")
    if gcs_prefix and as_prefix:
        gcs_prefix += "/"

    is_multi_file = as_prefix or len(blobs) > 1
    downloaded_count = 0
    failed_count = 0

    for blob in blobs:
        if blob.name.endswith("/"):  # Skip directory markers
            continue

        local_file = _calculate_local_path(
            blob,
            destination_path,
            gcs_prefix,
            is_multi_file=is_multi_file,
        )

        if _download_single_blob(blob, local_file, bucket_name):
            downloaded_count += 1
        else:
            failed_count += 1

    # Report results
    if failed_count > 0:
        logger.error(
            "❌ Download completed with errors: %d succeeded, %d failed",
            downloaded_count,
            failed_count,
        )
        sys.exit(5)

    logger.info("✅ Download complete! Downloaded %d files.", downloaded_count)


def main() -> None:
    """Execute the GCS sync workflow.

    Orchestrates upload or download operations based on the --operation flag:
    1. Parse and validate command line arguments
    2. Validate source/destination paths
    3. Decode Secret Manager credentials
    4. Fetch GCS credentials from Secret Manager
    5. Execute upload or download operation

    The function exits with appropriate error codes on any failure.
    See module docstring for complete list of exit codes.

    """
    args = parse_args()

    # Get Secret Manager credentials
    sm_credentials = get_secret_manager_credentials(args.sa_key)

    # Fetch GCS credentials from Secret Manager
    gcs_credentials = fetch_gcs_credentials(sm_credentials, args.secret_name)

    # Execute the requested operation
    if args.operation == "upload":
        # Validate source path
        source_path = Path(args.source)
        if not source_path.exists():
            logger.error("❌ Error: Source path does not exist: %s", args.source)
            sys.exit(1)

        # Upload files to GCS
        upload_to_gcs(gcs_credentials, args.bucket, args.path, source_path)

    elif args.operation == "download":
        # Prepare destination path
        destination_path = Path(args.destination)

        # If downloading multiple files (prefix mode), ensure destination is a directory
        if args.prefix and not destination_path.suffix:
            try:
                destination_path.mkdir(parents=True, exist_ok=True)
            except Exception:
                logger.exception(
                    "❌ Error: Cannot create destination directory: %s",
                    args.destination,
                )
                sys.exit(1)

        # Download files from GCS
        download_from_gcs(
            gcs_credentials,
            args.bucket,
            args.path,
            destination_path,
            as_prefix=args.prefix,
        )


if __name__ == "__main__":
    main()
