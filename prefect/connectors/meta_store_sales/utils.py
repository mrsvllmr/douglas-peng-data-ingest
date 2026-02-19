"""Utility functions for Meta Store Sales connector.

This module provides helper functions for data transformation and validation,
including hashing and data preprocessing.
"""

from __future__ import annotations

import hashlib


def hash_to_sha256(value: str | None) -> str | None:
    """Hash a string to SHA256 after lowercasing.

    Used for hashing personally identifiable information (PII) fields that
    require normalization before hashing per Meta's Conversions API requirements.

    Args:
        value: String to hash, or None.

    Returns:
        SHA256 hash of lowercase string in hex format, or None if input
        is None.

    Example:
        >>> hash_to_sha256("JOHN")
        'e807f1fcf82d132f9bb018ca6738a19f'
        >>> hash_to_sha256(None)
        None

    """
    if value is None:
        return None

    lowercased = value.lower()
    return hashlib.sha256(lowercased.encode()).hexdigest()
