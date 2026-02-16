r"""Read secrets from Google Cloud Secret Manager.

This module provides functionality to retrieve secrets from Google Cloud Secret
Manager using a service account key. It's a lightweight, focused utility extracted
from gcs_sync.py for reusable secret retrieval operations.

The script performs the following operations:
1. Decodes a base64-encoded service account key for Secret Manager access
2. Fetches the specified secret from Secret Manager
3. Outputs the secret value to a file or stdout for pipeline variable capture

Exit Codes:
    0: Success
    1: Invalid command line arguments
    2: Failed to decode service account key
    3: Failed to fetch secret from Secret Manager

Example:
    Output to stdout for Azure Pipeline variable capture:
        $ SECRET_VALUE=$(python gcp_secret.py \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "my-secret-name")

    Read a secret and save to file:
        $ python gcp_secret.py \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "my-secret-name" \
            --output secret.json

    Read a secret and decode as JSON:
        $ python gcp_secret.py \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "my-secret-name" \
            --json

    Use a specific version:
        $ python gcp_secret.py \
            --sa-key "$GCP_READER_SA_B64" \
            --secret-name "my-secret-name" \
            --version "3"

"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import sys
from pathlib import Path

from google.cloud import secretmanager
from google.oauth2 import service_account

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    """Parse and validate command line arguments.

    Returns:
        Parsed command line arguments containing:
            - sa_key: Base64-encoded Secret Manager service account
            - secret_name: Name of the secret in Secret Manager
            - version: Secret version (default: 'latest')
            - output: Optional output file path (if not specified, outputs to stdout)
            - json_output: Whether to parse and pretty-print JSON
            - quiet: Suppress informational messages

    """
    parser = argparse.ArgumentParser(
        description="Read secrets from GCP Secret Manager",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Output to stdout (for pipeline variable capture)
  python gcp_secret.py --sa-key "$SA_KEY" --secret-name "my-secret"

  # Save to file
  python gcp_secret.py --sa-key "$SA_KEY" --secret-name "my-secret" \
      --output secret.txt

  # Parse as JSON
  python gcp_secret.py --sa-key "$SA_KEY" --secret-name "my-secret" \
      --json

  # Use specific version
  python gcp_secret.py --sa-key "$SA_KEY" --secret-name "my-secret" --version "3"
        """,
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
        "--version",
        dest="version",
        default="latest",
        help="Secret version to retrieve (default: 'latest')",
    )
    parser.add_argument(
        "--output",
        "-o",
        dest="output",
        help="Output file path (if not specified, outputs to stdout)",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Parse secret as JSON and pretty-print",
    )
    parser.add_argument(
        "--quiet",
        "-q",
        dest="quiet",
        action="store_true",
        help="Suppress informational messages",
    )

    return parser.parse_args()


def get_secret_manager_credentials(sa_key_b64: str) -> service_account.Credentials:
    """Decode and load Secret Manager credentials from base64 string.

    Args:
        sa_key_b64: Base64-encoded service account JSON key for accessing
            Secret Manager. This should contain the full service account
            credentials including project_id, client_email, and private_key.

    Returns:
        Google Cloud service account credentials configured for
        Secret Manager API access.

    Raises:
        SystemExit: Exits with code 2 if the service account key cannot be
            decoded or parsed. Logs exception details before exiting.

    """
    try:
        sa_json = base64.b64decode(sa_key_b64).decode("utf-8")
        sa_info = json.loads(sa_json)
        return service_account.Credentials.from_service_account_info(sa_info)
    except (base64.binascii.Error, json.JSONDecodeError, ValueError):
        logger.exception("Error: Failed to decode service account key")
        sys.exit(2)


def fetch_secret(
    credentials: service_account.Credentials,
    secret_name: str,
    *,
    version: str = "latest",
    quiet: bool = False,
) -> str:
    """Fetch secret value from Google Secret Manager.

    Args:
        credentials: Service account credentials with Secret Manager access.
            Must have secretmanager.versions.access permission on the target secret.
        secret_name: Name of the secret in Secret Manager (not the full resource path).
            Example: "my-secret-name" will be expanded to
            "projects/{project_id}/secrets/my-secret-name/versions/{version}"
        version: Secret version to retrieve (default: "latest").
            Can be a version number (e.g., "1", "2") or "latest".
        quiet: If True, suppress informational log messages.

    Returns:
        The secret value as a UTF-8 decoded string.

    Raises:
        SystemExit: Exits with code 3 if:
            - project_id cannot be extracted from credentials
            - Secret Manager API call fails
            - Secret does not exist or is inaccessible
            Logs exception details before exiting.

    """
    if not quiet:
        logger.info("Fetching secret from Secret Manager...")

    project_id = credentials.project_id
    if not project_id:
        logger.error("Error: Could not extract project_id from service account")
        sys.exit(3)

    full_secret_path = f"projects/{project_id}/secrets/{secret_name}/versions/{version}"

    if not quiet:
        logger.info("Using secret path: %s", full_secret_path)

    try:
        client = secretmanager.SecretManagerServiceClient(credentials=credentials)
        response = client.access_secret_version(name=full_secret_path)
        secret_value = response.payload.data.decode("utf-8")

        if not quiet:
            logger.info(
                "Successfully retrieved secret '%s' (version: %s)",
                secret_name,
                version,
            )
    except Exception:
        logger.exception("Error: Failed to fetch secret from Secret Manager")
        sys.exit(3)

    return secret_value


def output_secret(
    secret_value: str,
    *,
    output_path: str | None = None,
    json_output: bool = False,
    quiet: bool = False,
) -> None:
    """Output secret value to file or stdout.

    Args:
        secret_value: The secret value to output.
        output_path: Optional file path to write the secret to.
            If None, outputs to stdout for pipeline variable capture.
        json_output: If True, parse secret as JSON and pretty-print.
        quiet: If True, suppress informational log messages.

    Raises:
        SystemExit: Exits with code 1 if:
            - JSON parsing fails when json_output is True
            - File write operation fails

    """
    if json_output:
        try:
            parsed_json = json.loads(secret_value)
            secret_value = json.dumps(parsed_json, indent=2)
        except json.JSONDecodeError:
            logger.exception("Error: Secret is not valid JSON")
            sys.exit(1)

    if output_path:
        try:
            Path(output_path).write_text(secret_value)
            if not quiet:
                logger.info("Secret written to: %s", output_path)
        except OSError:
            logger.exception("Error: Failed to write secret to file")
            sys.exit(1)
    else:
        print(secret_value)  # noqa: T201


def main() -> None:
    """Execute the secret retrieval workflow.

    Orchestrate the complete secret reading process:
    1. Parse and validate command line arguments
    2. Decode Secret Manager credentials
    3. Fetch secret from Secret Manager
    4. Output secret to file or stdout for pipeline variable capture

    Exit with appropriate error codes on any failure.
    See module docstring for complete list of exit codes.

    """
    args = parse_args()

    if args.quiet:
        logger.setLevel(logging.ERROR)

    credentials = get_secret_manager_credentials(args.sa_key)

    secret_value = fetch_secret(
        credentials,
        args.secret_name,
        version=args.version,
        quiet=args.quiet,
    )

    output_secret(
        secret_value,
        output_path=args.output,
        json_output=args.json_output,
        quiet=args.quiet,
    )


if __name__ == "__main__":
    main()
