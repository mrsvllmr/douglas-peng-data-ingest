"""Unit tests for SFTP private-key loading logic in client.py."""

import base64
import io

import paramiko
import pytest
from client import get_private_key


def _make_b64_rsa_key(passphrase: str | None = None) -> str:
    """Generate a fresh RSA-1024 private key and return it base64-encoded PEM.

    Args:
        passphrase: Optional passphrase to encrypt the key.

    Returns:
        Base64-encoded PEM string.

    """
    key = paramiko.RSAKey.generate(1024)
    buf = io.StringIO()
    key.write_private_key(buf, password=passphrase)
    return base64.b64encode(buf.getvalue().encode()).decode()


@pytest.mark.unit
class TestGetPrivateKey:
    """Tests for the get_private_key helper in client.py."""

    def test_returns_rsa_pkey_for_valid_unencrypted_key(self) -> None:
        """Return an RSAKey instance for a valid unencrypted PEM key."""
        b64_key = _make_b64_rsa_key()
        result = get_private_key(b64_key)
        assert isinstance(result, paramiko.RSAKey)

    def test_returns_rsa_pkey_with_correct_passphrase(self) -> None:
        """Return an RSAKey instance when the correct passphrase is supplied."""
        b64_key = _make_b64_rsa_key(passphrase="s3cr3t")  # noqa: S106
        result = get_private_key(b64_key, passphrase="s3cr3t")  # noqa: S106
        assert isinstance(result, paramiko.RSAKey)

    def test_returns_none_for_wrong_passphrase(self) -> None:
        """Return None when the passphrase is incorrect.

        paramiko raises SSHException for a bad passphrase rather than
        PasswordRequiredException, so the function falls back to None.
        """
        b64_key = _make_b64_rsa_key(passphrase="correct")  # noqa: S106
        result = get_private_key(b64_key, passphrase="wrong")  # noqa: S106
        assert result is None

    def test_returns_none_when_passphrase_missing_for_encrypted_key(self) -> None:
        """Return None when key is passphrase-protected but no passphrase is given."""
        b64_key = _make_b64_rsa_key(passphrase="required")  # noqa: S106
        result = get_private_key(b64_key, passphrase=None)
        assert result is None

    def test_returns_none_for_garbage_input(self) -> None:
        """Return None when the base64 payload is not a valid private key."""
        b64_key = base64.b64encode(b"this is not a valid private key").decode()
        result = get_private_key(b64_key)
        assert result is None

    def test_returns_none_for_empty_key(self) -> None:
        """Return None when the base64 payload is empty."""
        b64_key = base64.b64encode(b"").decode()
        result = get_private_key(b64_key)
        assert result is None
