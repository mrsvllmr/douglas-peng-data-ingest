"""Basic hello world test to verify pytest setup works for azure_blob connector."""

import pytest


@pytest.mark.unit
def test_hello_world() -> None:
    """Verify pytest is working.

    This is a basic hello world test to ensure the pytest setup is functional.
    """
    assert True
