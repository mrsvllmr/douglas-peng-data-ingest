"""Unit tests for Meta Store Sales utilities."""

from __future__ import annotations

import hashlib

import pytest
from utils import hash_to_sha256


@pytest.mark.unit
class TestHashToSha256:
    """Test hash_to_sha256 utility function."""

    def test_hash_to_sha256_simple_string(self) -> None:
        """Test hashing a simple string."""
        result = hash_to_sha256("hello")
        expected = hashlib.sha256(b"hello").hexdigest()

        assert result == expected
        assert len(result) == 64  # SHA256 produces 64 hex characters

    def test_hash_to_sha256_uppercase_to_lowercase(self) -> None:
        """Test that uppercase strings are converted to lowercase before hashing."""
        result_upper = hash_to_sha256("JOHN")
        result_lower = hash_to_sha256("john")
        expected = hashlib.sha256(b"john").hexdigest()

        assert result_upper == expected
        assert result_lower == expected
        assert result_upper == result_lower

    def test_hash_to_sha256_mixed_case(self) -> None:
        """Test mixed case string normalization."""
        result = hash_to_sha256("JoHn")
        expected = hashlib.sha256(b"john").hexdigest()

        assert result == expected

    def test_hash_to_sha256_country_code(self) -> None:
        """Test hashing country codes."""
        result_us = hash_to_sha256("US")
        result_gb = hash_to_sha256("GB")
        result_de = hash_to_sha256("DE")

        expected_us = hashlib.sha256(b"us").hexdigest()
        expected_gb = hashlib.sha256(b"gb").hexdigest()
        expected_de = hashlib.sha256(b"de").hexdigest()

        assert result_us == expected_us
        assert result_gb == expected_gb
        assert result_de == expected_de

    def test_hash_to_sha256_none_input(self) -> None:
        """Test that None input returns None."""
        result = hash_to_sha256(None)

        assert result is None

    def test_hash_to_sha256_empty_string(self) -> None:
        """Test hashing empty string."""
        result = hash_to_sha256("")
        expected = hashlib.sha256(b"").hexdigest()

        assert result == expected
        assert len(result) == 64

    def test_hash_to_sha256_whitespace(self) -> None:
        """Test hashing strings with whitespace."""
        result = hash_to_sha256("  HELLO WORLD  ")
        expected = hashlib.sha256(b"  hello world  ").hexdigest()

        assert result == expected

    def test_hash_to_sha256_special_characters(self) -> None:
        """Test hashing strings with special characters."""
        result = hash_to_sha256("TEST!@#$%^&*()")
        expected = hashlib.sha256(b"test!@#$%^&*()").hexdigest()

        assert result == expected

    def test_hash_to_sha256_unicode(self) -> None:
        """Test hashing strings with unicode characters."""
        result = hash_to_sha256("CAFÉ")
        expected = hashlib.sha256("café".encode()).hexdigest()

        assert result == expected

    def test_hash_to_sha256_consistency(self) -> None:
        """Test that hash_to_sha256 is deterministic."""
        value = "TestValue123"
        result1 = hash_to_sha256(value)
        result2 = hash_to_sha256(value)
        result3 = hash_to_sha256(value)

        assert result1 == result2 == result3

    def test_hash_to_sha256_hex_format(self) -> None:
        """Test that output is valid hex string."""
        result = hash_to_sha256("test")

        # Should be hex string (only 0-9 and a-f)
        assert all(c in "0123456789abcdef" for c in result)
        # Should be 64 characters (256 bits / 4 bits per hex char)
        assert len(result) == 64
