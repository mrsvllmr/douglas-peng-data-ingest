"""SFTP client utilities for the Epay connector.

This module handles all SSH/SFTP connection logic including secret loading,
private key parsing (OpenSSH PEM and PuTTY PPK formats), and connection setup.
"""

import base64
import io
import logging
import tempfile
from pathlib import Path

import paramiko

from prefect.blocks.system import Secret

logger = logging.getLogger(__name__)

_SECRET_NAMES: dict[str, str] = {
    "host": "epay-remote-host",
    "username": "epay-remote-user",
    "private_key": "epay-private-key",
    "passphrase": "epay-private-key-passphrase",
    "host_key": "epay-remote-host-key",
}


def get_private_key(
    b64_key: str,
    passphrase: str | None = None,
) -> paramiko.PKey | None:
    """Load a private key from a base64-encoded PEM string.

    Tries RSA, Ed25519, and ECDSA key types in order. PPK files are handled
    separately via :func:`connect_sftp` using a temporary file.

    Args:
        b64_key: Base64-encoded PEM private key string.
        passphrase: Optional passphrase to decrypt the private key.

    Returns:
        A paramiko PKey instance, or None if the key could not be loaded.

    """
    key_text = base64.b64decode(b64_key).decode("utf-8")
    key_file = io.StringIO(key_text)
    password = passphrase or None
    logger.info("Attempting to load private key (passphrase set: %s)", bool(password))
    for key_class in (
        paramiko.RSAKey,
        paramiko.Ed25519Key,
        paramiko.ECDSAKey,
    ):
        key_file.seek(0)
        logger.info("Trying key type: %s", key_class.__name__)
        try:
            return key_class.from_private_key(key_file, password=password)
        except paramiko.PasswordRequiredException:
            logger.exception(
                "Key is passphrase-protected but no passphrase was provided.",
            )
            return None
        except (paramiko.SSHException, ValueError) as e:
            logger.warning(
                "Key type %s rejected: %s: %s",
                key_class.__name__,
                type(e).__name__,
                e,
            )
            continue
    logger.warning(
        "Could not load private key from base64 string. Falling back to password auth.",
    )
    return None


def _load_known_host_key(ssh: paramiko.SSHClient, host_key_entry: str) -> None:
    with tempfile.NamedTemporaryFile(
        mode="w",
        suffix=".known_hosts",
        delete=False,
        prefix="epay_",
    ) as tmp_hk:
        tmp_hk.write(host_key_entry.strip() + "\n")
        tmp_known_hosts = Path(tmp_hk.name)
    try:
        ssh.load_system_host_keys(str(tmp_known_hosts))
    finally:
        tmp_known_hosts.unlink(missing_ok=True)


def connect_sftp(port: int = 22) -> tuple[paramiko.SSHClient, paramiko.SFTPClient]:
    """Load SFTP credentials from Prefect Secrets and open a connection.

    Supports both PuTTY PPK (v2/v3) and OpenSSH PEM private key formats.
    PPK keys are written to a short-lived temp file because paramiko 4.x
    individual key classes no longer parse the PPK format directly.

    Args:
        port: SFTP port number. Defaults to 22.

    Returns:
        A tuple of (SSHClient, SFTPClient).

    """
    logger.info("Loading secret: %s", _SECRET_NAMES["host"])
    host = Secret.load(_SECRET_NAMES["host"]).get()
    logger.info("Loading secret: %s", _SECRET_NAMES["username"])
    username = Secret.load(_SECRET_NAMES["username"]).get()
    logger.info("Loading secret: %s", _SECRET_NAMES["private_key"])
    raw_key = Secret.load(_SECRET_NAMES["private_key"]).get()
    logger.info("Loading secret: %s", _SECRET_NAMES["passphrase"])
    passphrase = Secret.load(_SECRET_NAMES["passphrase"]).get()
    logger.info("Loading secret: %s", _SECRET_NAMES["host_key"])
    host_key_entry = Secret.load(_SECRET_NAMES["host_key"]).get()

    key_text = base64.b64decode(raw_key).decode("utf-8")
    is_ppk = key_text.lstrip().startswith("PuTTY-User-Key-File-")
    pass_hint = "****" if passphrase else "none"

    ssh = paramiko.SSHClient()
    _load_known_host_key(ssh, host_key_entry)
    ssh.set_missing_host_key_policy(paramiko.RejectPolicy())

    connect_kwargs: dict = {
        "hostname": host,
        "port": port,
        "username": username,
    }

    _log_connect = (
        "Connecting to sftp://%s as '%s' on port %d  |  password: %s  |  key: %s"
    )
    tmp_key_path: Path | None = None
    if is_ppk:
        logger.info("Detected PPK key format.")
        with tempfile.NamedTemporaryFile(
            mode="w",
            suffix=".ppk",
            delete=False,
            prefix="epay_key_",
        ) as tmp:
            tmp.write(key_text)
            tmp_key_path = Path(tmp.name)
        connect_kwargs["key_filename"] = str(tmp_key_path)
        connect_kwargs["passphrase"] = passphrase or None
        logger.info(_log_connect, host, username, port, pass_hint, "PPK (temp file)")
    else:
        pkey = get_private_key(raw_key, passphrase=passphrase)
        if pkey:
            connect_kwargs["pkey"] = pkey
            logger.info(_log_connect, host, username, port, pass_hint, "***")
        else:
            connect_kwargs["password"] = passphrase
            logger.info(_log_connect, host, username, port, pass_hint, "none")

    try:
        ssh.connect(**connect_kwargs)
        sftp = ssh.open_sftp()
        logger.info("Connected to %s:%d as '%s'", host, port, username)
        return ssh, sftp
    finally:
        if tmp_key_path:
            tmp_key_path.unlink(missing_ok=True)
