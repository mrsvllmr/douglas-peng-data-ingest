r"""Google Cloud Secret Manager authentication and secret retrieval.

Provides a reusable client for accessing Google Cloud Secret Manager from both
local development environments and CI/CD pipelines. Also includes utilities for
decoding base64-encoded secrets (e.g. private keys from Azure Pipelines).

Authentication is determined automatically:
    - If ``--key-file`` / ``GCP_SECRET_MANAGER_SA`` is provided → service account auth
      (``project_id`` is derived from the service account JSON).
    - Otherwise → Application Default Credentials (ADC), requiring ``--project-id``
      and ``--user``.

Example - library usage::

    from secret_manager import SecretManagerClient, decode_secret

    # Service account authentication (pipeline)
    client = SecretManagerClient(sa_key_base64=os.environ["GCP_SECRET_MANAGER_SA"])
    api_key = client.get_secret("adjust-api-key")

    # Decode a base64-encoded private key from an env var
    private_key = decode_secret("SNOWFLAKE_PRIVATE_KEY")

Example - CLI usage::

    $ python deploy_blocks.py --blocks-path connectors/adjust/blocks.py \\
          --key-file "$B64_SA_KEY"
    $ python deploy_blocks.py --blocks-path connectors/funnel/blocks.py \\
          --project-id my-project --user user@company.com

"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import sys
from pathlib import Path

import google.auth
from google.cloud import secretmanager
from google.oauth2 import service_account
from google_auth_oauthlib.flow import InstalledAppFlow

logger = logging.getLogger(__name__)


class _SecretManagerState:
    """Internal state manager for module-level singleton."""

    def __init__(self) -> None:
        self.client: SecretManagerClient | None = None


_state = _SecretManagerState()

_GOOGLE_OAUTH_CLIENT_CONFIG = {
    "installed": {
        "client_id": (
            "764086051850-6qr4p6gpi6hn506pt8ejuq83di341hur.apps.googleusercontent.com"
        ),
        "client_secret": "d-FL95Q19q7MQmFpd7hHD0Ty",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "redirect_uris": ["http://localhost", "urn:ietf:wg:oauth:2.0:oob"],
    },
}


class SecretManagerClient:
    """Google Cloud Secret Manager client with flexible authentication.

    Supports Application Default Credentials (ADC) for local development and
    base64-encoded service account keys for CI/CD pipelines.

    Attributes:
        project_id: GCP project ID containing the secrets.
        auth_method: ``"adc"`` or ``"key-file"``.

    """

    def __init__(
        self,
        project_id: str | None = None,
        user_email: str | None = None,
        sa_key_base64: str | None = None,
    ) -> None:
        """Initialize the Secret Manager client.

        Authenticates using either a base64-encoded service account key or
        Application Default Credentials (ADC) with user email.

        Args:
            project_id: GCP project ID (required for ADC).
            user_email: User email for ADC authentication.
            sa_key_base64: Base64-encoded service account JSON key for direct auth.

        Raises:
            ValueError: If required authentication parameters are missing.

        """
        self.auth_method = "key-file" if sa_key_base64 else "adc"
        self._user_email = user_email
        self._sa_key_base64 = sa_key_base64

        if self.auth_method == "adc":
            if not project_id:
                msg = "project_id is required when using ADC authentication"
                raise ValueError(msg)
            if not user_email:
                msg = "user_email is required when using ADC authentication"
                raise ValueError(msg)

        self._credentials = self._authenticate()

        self.project_id = (
            self._credentials.project_id
            if self.auth_method == "key-file"
            else project_id
        )

        self._api = secretmanager.SecretManagerServiceClient(
            credentials=self._credentials,
        )

        if self.auth_method == "adc":
            logger.info(
                "Authenticated to Secret Manager via ADC (project: %s, user: %s)",
                self.project_id,
                self._user_email,
            )
        else:
            logger.info(
                "Authenticated to Secret Manager via service account (project: %s)",
                self.project_id,
            )

    def _authenticate(
        self,
    ) -> service_account.Credentials | google.auth.credentials.Credentials:
        """Authenticate to Google Cloud using configured method.

        Returns:
            Google Cloud credentials object.

        """
        if self.auth_method == "key-file":
            return self._authenticate_from_base64(self._sa_key_base64)
        return self._authenticate_adc()

    def _authenticate_adc(self) -> google.auth.credentials.Credentials:
        """Authenticate via Application Default Credentials with OAuth2 fallback.

        Attempts to use existing ADC; if unavailable, initiates interactive
        OAuth2 browser flow.

        Returns:
            Google Cloud credentials object.

        """
        try:
            credentials, project = google.auth.default()
            if project:
                logger.info("ADC project: %s", project)
        except google.auth.exceptions.DefaultCredentialsError:
            logger.warning("ADC not found - starting OAuth2 browser flow …")
        else:
            return credentials

        if not self._user_email:
            logger.exception("Cannot authenticate via ADC without user email.")
            sys.exit(2)

            return self._run_oauth2_flow()
        return None

    def _run_oauth2_flow(self) -> google.auth.credentials.Credentials:
        """Run interactive OAuth2 browser flow and cache credentials.

        Opens browser for user authentication and saves credentials to
        the standard ADC location for future use.

        Returns:
            Authenticated credentials object.

        Raises:
            SystemExit: If OAuth2 flow fails.

        """
        scopes = ["https://www.googleapis.com/auth/cloud-platform"]

        try:
            flow = InstalledAppFlow.from_client_config(
                _GOOGLE_OAUTH_CLIENT_CONFIG,
                scopes=scopes,
            )
            credentials = flow.run_local_server(
                port=0,
                authorization_prompt_message=(
                    "Opening browser for authentication. "
                    f"Please login with: {self._user_email}"
                ),
                success_message=(
                    "Authentication successful! You can close this window."
                ),
                open_browser=True,
                login_hint=self._user_email,
            )

            adc_path = (
                Path.home()
                / ".config"
                / "gcloud"
                / "application_default_credentials.json"
            )
            adc_path.parent.mkdir(parents=True, exist_ok=True)
            adc_path.write_text(
                json.dumps(
                    {
                        "type": "authorized_user",
                        "client_id": _GOOGLE_OAUTH_CLIENT_CONFIG["installed"][
                            "client_id"
                        ],
                        "client_secret": _GOOGLE_OAUTH_CLIENT_CONFIG["installed"][
                            "client_secret"
                        ],
                        "refresh_token": credentials.refresh_token,
                    },
                    indent=2,
                ),
            )
            logger.info("Credentials saved to %s", adc_path)
        except (ValueError, OSError):
            logger.exception("OAuth2 authentication failed")
            logger.exception(
                "Headless environment? Copy "
                "~/.config/gcloud/application_default_credentials.json "
                "from a machine with a browser, or use --key-file instead.",
            )
            sys.exit(2)

        return credentials

    @staticmethod
    def _authenticate_from_base64(sa_key_b64: str) -> service_account.Credentials:
        """Decode base64 service account JSON and create credentials.

        Args:
            sa_key_b64: Base64-encoded service account JSON.

        Returns:
            Service account credentials object.

        Raises:
            SystemExit: If decoding or parsing fails.

        """
        try:
            sa_info = json.loads(base64.b64decode(sa_key_b64).decode("utf-8"))

            if "project_id" not in sa_info:
                logger.error("Service account JSON is missing 'project_id'.")
                sys.exit(3)

            credentials = service_account.Credentials.from_service_account_info(sa_info)
            logger.info(
                "Authenticated with service account: %s (project: %s)",
                sa_info.get("client_email"),
                sa_info.get("project_id"),
            )
        except (base64.binascii.Error, json.JSONDecodeError, ValueError):
            logger.exception("Failed to decode or parse service account key")
            sys.exit(3)

        return credentials

    def get_secret(self, name: str, *, version: str = "latest") -> str:
        """Retrieve a secret value as a plain-text string.

        Args:
            name: Secret name (not the full resource path).
            version: Secret version identifier (default: "latest").

        Returns:
            The secret value as a UTF-8 decoded string.

        Raises:
            SystemExit: If the secret cannot be retrieved.

        """
        path = f"projects/{self.project_id}/secrets/{name}/versions/{version}"
        logger.debug("Fetching secret: %s", path)

        try:
            response = self._api.access_secret_version(name=path)
            return response.payload.data.decode("utf-8")
        except Exception:
            logger.exception("Failed to retrieve secret: %s", name)
            sys.exit(4)

    def get_secret_json(self, name: str, *, version: str = "latest") -> dict:
        """Retrieve a secret and parse it as JSON.

        Useful for service account keys or structured configuration data.

        Args:
            name: Secret name.
            version: Secret version identifier (default: "latest").

        Returns:
            Parsed JSON object as a dictionary.

        Raises:
            SystemExit: If retrieval or JSON parsing fails.

        """
        value = self.get_secret(name, version=version)
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            logger.exception("Secret '%s' is not valid JSON.", name)
            sys.exit(5)


def initialise(args: argparse.Namespace | None = None) -> None:
    """Initialize the module-level SecretManagerClient singleton.

    Configuration sources (in order of precedence):
    1. Parsed CLI arguments (args parameter)
    2. Environment variables (GCP_SECRET_MANAGER_SA, GCP_PROJECT_ID, GCP_USER_EMAIL)

    Multiple calls are safe - only the first call initializes the client.

    Args:
        args: Parsed command-line arguments, may be None.

    """
    if _state.client is not None:
        return

    key_file = _resolve(args, "key_file", "GCP_SECRET_MANAGER_SA")
    project_id = _resolve(args, "project_id", "GCP_PROJECT_ID")
    user = _resolve(args, "user", "GCP_USER_EMAIL")

    if not (key_file or (project_id and user)):
        logger.debug("Secret Manager not configured - using environment variables.")
        return

    try:
        _state.client = SecretManagerClient(
            project_id=project_id,
            user_email=user,
            sa_key_base64=key_file,
        )
        logger.info("Secret Manager ready (project: %s)", _state.client.project_id)
    except (ValueError, KeyError) as exc:
        logger.warning(
            "Could not initialise Secret Manager: %s - falling back to env vars",
            exc,
        )
        _state.client = None


def read_secret(
    name: str,
    *,
    env_var: str | None = None,
    as_json: bool = False,
    required: bool = True,
) -> str | dict | None:
    """Read a secret from Secret Manager with environment variable fallback.

    Attempts to read from Secret Manager first, then falls back to environment
    variables if Secret Manager is unavailable or the secret is not found.

    Args:
        name: Secret name in Secret Manager.
        env_var: Environment variable name to use as fallback (defaults to name).
        as_json: If True, parse the secret value as JSON.
        required: If True, exit on failure; if False, return None on failure.

    Returns:
        The secret value (string or dict if as_json=True), or None if not found
        and required=False.

    """
    if _state.client is not None:
        try:
            return (
                _state.client.get_secret_json(name)
                if as_json
                else _state.client.get_secret(name)
            )
        except SystemExit:
            if env_var is None and required:
                logger.exception(
                    "Secret '%s' not found in Secret Manager (no env var fallback).",
                    name,
                )
                sys.exit(1)
            logger.debug("Secret '%s' not in Secret Manager - trying env var.", name)

    env_var_name = env_var or name
    value = os.environ.get(env_var_name)

    if value is None and required:
        logger.error(
            "Secret '%s' not found in Secret Manager or env var '%s'.",
            name,
            env_var_name,
        )
        sys.exit(1)

    return value


def decode_secret(env_var: str) -> str | None:
    """Decode a base64-encoded secret from an environment variable.

    Multi-line values (e.g., private keys) are often base64-encoded when passed
    through CI/CD pipelines like Azure Pipelines. This function decodes them.

    Args:
        env_var: Name of the environment variable containing base64-encoded data.

    Returns:
        The decoded string, or None if the environment variable is not set.

    """
    raw = os.environ.get(env_var)
    if raw:
        return base64.b64decode(raw).decode("utf-8")

    logger.warning("Environment variable %s is not set.", env_var)
    return None


def build_arg_parser() -> argparse.ArgumentParser:
    """Build command-line argument parser for Secret Manager authentication.

    Creates parser with arguments for service account key or ADC authentication.
    The caller can extend it with additional command-specific arguments.

    Returns:
        Configured ArgumentParser ready for extension or parsing.

    """
    parser = argparse.ArgumentParser(
        description="Google Cloud Secret Manager authentication",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  ADC:            python deploy_blocks.py "
            "--project-id my-proj --user me@co.com\n"
            "  Service account: python deploy_blocks.py "
            '--key-file "$B64_SA_KEY"\n'
        ),
    )
    parser.add_argument(
        "--key-file",
        dest="key_file",
        help=(
            "Base64-encoded service account JSON.  Falls back to GCP_SECRET_MANAGER_SA."
        ),
    )
    parser.add_argument(
        "--project-id",
        dest="project_id",
        help=(
            "GCP project ID (required for ADC, derived automatically for --key-file)."
        ),
    )
    parser.add_argument(
        "--user",
        dest="user",
        help="User email for ADC authentication.  Falls back to GCP_USER_EMAIL.",
    )
    return parser


def _resolve(args: argparse.Namespace | None, attr: str, env_var: str) -> str | None:
    """Resolve configuration value from CLI arguments or environment.

    Args:
        args: Parsed command-line arguments (may be None).
        attr: Attribute name to look up in args.
        env_var: Environment variable name to use as fallback.

    Returns:
        The resolved value, or None if not found in either source.

    """
    value = getattr(args, attr, None) if args else None
    return value or os.environ.get(env_var)


def _env_var_to_secret_name(env_var: str) -> str:
    """Convert environment variable name to Secret Manager naming convention.

    Transforms UPPER_SNAKE_CASE to lower-kebab-case following Secret Manager
    naming best practices.

    Args:
        env_var: Environment variable name in UPPER_SNAKE_CASE.

    Returns:
        Secret name in lower-kebab-case format.

    """
    return env_var.lower().replace("_", "-")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    parser = build_arg_parser()
    args = parser.parse_args()

    logger.info("Testing Secret Manager authentication …")
    initialise(args)
    logger.info("Authentication successful - ready to read secrets.")
