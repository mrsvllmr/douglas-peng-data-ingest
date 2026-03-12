"""Unit tests for schema.apply_schema and the schema contract in schema.py."""

import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import ClassVar

import pyarrow as pa
import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))

from schema import COLUMN_RENAMES, COLUMN_SCHEMA, apply_schema


def _make_string_table(rows: list[dict[str, str]]) -> pa.Table:
    """Build a string-only PyArrow table from a list of row dicts.

    Args:
        rows: Non-empty list of row dicts; all dicts must share the same keys.

    Returns:
        A PyArrow Table with one ``pa.string()`` column per key in *rows*.

    """
    cols = {k: pa.array([r[k] for r in rows], type=pa.string()) for k in rows[0]}
    return pa.table(cols)


@pytest.mark.unit
class TestSchemaContract:
    """Verify the static COLUMN_RENAMES and COLUMN_SCHEMA definitions."""

    _EXPECTED_CSV_HEADERS: ClassVar[set[str]] = {
        "Original Trans Date",
        "Original Trans Time",
        "CardProfile",
        "TerminalID",
        "Retailer",
        "EAN",
        "SerialNumberPAN",
        "PAN",
        "Transaction Type",
        "Original value",
        "Transaction Amount",
        "Currency",
        "TransactionID",
        "Order ID",
        "Trans Comment",
        "Initial refund comment",
        "Transaction result",
        "error",
        "VOID",
        "Partner B2B",
    }

    def test_all_csv_headers_are_mapped(self) -> None:
        """Every expected CSV header has a snake_case target name."""
        assert set(COLUMN_RENAMES.keys()) == self._EXPECTED_CSV_HEADERS

    def test_all_target_names_are_snake_case(self) -> None:
        """All target names are lowercase with underscores only."""
        for target in COLUMN_RENAMES.values():
            assert target == target.lower(), f"Not lowercase: {target!r}"
            assert " " not in target, f"Space in target name: {target!r}"

    def test_column_schema_keys_match_rename_values(self) -> None:
        """COLUMN_SCHEMA keys must exactly match the values of COLUMN_RENAMES."""
        assert set(COLUMN_SCHEMA.keys()) == set(COLUMN_RENAMES.values())

    def test_monetary_columns_use_decimal128(self) -> None:
        """original_value and transaction_amount must use decimal128 for precision."""
        assert pa.types.is_decimal(COLUMN_SCHEMA["original_value"])
        assert pa.types.is_decimal(COLUMN_SCHEMA["transaction_amount"])

    def test_date_column_uses_date32(self) -> None:
        """original_trans_date must use pa.date32()."""
        assert COLUMN_SCHEMA["original_trans_date"] == pa.date32()

    def test_time_column_uses_time32(self) -> None:
        """original_trans_time must use pa.time32("s")."""
        assert COLUMN_SCHEMA["original_trans_time"] == pa.time32("s")

    def test_id_columns_are_string(self) -> None:
        """Identifier columns must stay as string to preserve leading zeros."""
        for col in ("ean", "serial_number_pan", "pan", "terminal_id", "transaction_id"):
            assert COLUMN_SCHEMA[col] == pa.string(), f"{col} should be string"


@pytest.mark.unit
class TestApplySchema:
    """Verify apply_schema renames and casts columns correctly."""

    def test_renames_csv_headers_to_snake_case(self) -> None:
        """All CSV headers present in COLUMN_RENAMES are renamed to snake_case."""
        table = _make_string_table([{"TransactionID": "TXID001", "Currency": "EUR"}])
        result = apply_schema(table)
        assert "transaction_id" in result.schema.names
        assert "currency" in result.schema.names
        assert "TransactionID" not in result.schema.names
        assert "Currency" not in result.schema.names

    def test_parses_date_from_dd_mm_yyyy(self) -> None:
        """original_trans_date is parsed from DD.MM.YYYY into pa.date32."""
        table = _make_string_table([{"Original Trans Date": "20.12.2025"}])
        result = apply_schema(table)
        assert result.schema.field("original_trans_date").type == pa.date32()
        assert result.column("original_trans_date").to_pylist() == [date(2025, 12, 20)]

    def test_parses_time_from_hh_mm_ss(self) -> None:
        """original_trans_time is parsed from HH:MM:SS into pa.time32("s")."""
        import datetime

        table = _make_string_table([{"Original Trans Time": "01:00:27"}])
        result = apply_schema(table)
        assert result.schema.field("original_trans_time").type == pa.time32("s")
        assert result.column("original_trans_time").to_pylist() == [
            datetime.time(1, 0, 27),
        ]

    def test_strips_leading_apostrophe_from_serial_number_pan(self) -> None:
        """Leading apostrophe in serial_number_pan is removed before storing."""
        table = _make_string_table(
            [
                {"SerialNumberPAN": "'60465555536405181"},
                {"SerialNumberPAN": "60465555536405182"},  # no apostrophe — unchanged
            ],
        )
        result = apply_schema(table)
        assert result.column("serial_number_pan").to_pylist() == [
            "60465555536405181",
            "60465555536405182",
        ]

    def test_casts_transaction_amount_with_german_comma_separator(self) -> None:
        """Transaction Amount with German comma decimal is cast to decimal128."""
        table = _make_string_table(
            [
                {"Transaction Amount": "150,00"},
                {"Transaction Amount": "-15,00"},
                {"Transaction Amount": "0,00"},
            ],
        )
        result = apply_schema(table)
        assert pa.types.is_decimal(result.schema.field("transaction_amount").type)
        assert result.column("transaction_amount").to_pylist() == [
            Decimal("150.00"),
            Decimal("-15.00"),
            Decimal("0.00"),
        ]

    def test_casts_transaction_amount_with_thousands_separator(self) -> None:
        """Transaction Amount with German thousands dot is stripped before casting."""
        table = _make_string_table(
            [
                {"Transaction Amount": "2.500,00"},
                {"Transaction Amount": "1.000.000,99"},
            ],
        )
        result = apply_schema(table)
        assert result.column("transaction_amount").to_pylist() == [
            Decimal("2500.00"),
            Decimal("1000000.99"),
        ]

    def test_casts_original_value_with_german_comma_separator(self) -> None:
        """Original value with German comma decimal is cast to decimal128."""
        table = _make_string_table(
            [
                {"Original value": "96,43"},
                {"Original value": "0,00"},
            ],
        )
        result = apply_schema(table)
        assert pa.types.is_decimal(result.schema.field("original_value").type)
        assert result.column("original_value").to_pylist() == [
            Decimal("96.43"),
            Decimal("0.00"),
        ]

    def test_metadata_columns_are_preserved_unchanged(self) -> None:
        """Columns not in COLUMN_RENAMES (e.g. metadata) are left intact."""
        table = pa.table(
            {
                "company_id": pa.array(["0003"], type=pa.string()),
                "file_name": pa.array(["report.csv"], type=pa.string()),
                "file_last_modified": pa.array(
                    [datetime(2025, 12, 20, tzinfo=UTC)],
                    type=pa.timestamp("us", tz="UTC"),
                ),
                "file_size_bytes": pa.array([1024], type=pa.int64()),
                "TransactionID": pa.array(["T001"], type=pa.string()),
            },
        )
        result = apply_schema(table)
        assert "company_id" in result.schema.names
        assert "file_name" in result.schema.names
        assert result.schema.field("file_size_bytes").type == pa.int64()
        assert result.column("company_id").to_pylist() == ["0003"]

    def test_missing_schema_columns_are_skipped(self) -> None:
        """apply_schema does not raise when a schema column is absent from the table."""
        table = _make_string_table([{"TransactionID": "TXID001"}])
        result = apply_schema(table)
        assert "transaction_id" in result.schema.names
        # other schema columns are absent — no KeyError should occur
        assert "original_trans_date" not in result.schema.names

    def test_columns_not_in_renames_are_preserved(self) -> None:
        """A column that exists in the table but not in COLUMN_RENAMES is kept."""
        table = _make_string_table([{"TransactionID": "T1", "UnknownCol": "x"}])
        result = apply_schema(table)
        assert "UnknownCol" in result.schema.names

    def test_full_realistic_row(self) -> None:
        """Apply schema to a complete realistic row covering all 20 source columns."""
        row = {
            "Original Trans Date": "20.12.2025",
            "Original Trans Time": "01:00:27",
            "CardProfile": "Douglas DE Gift Card digital",
            "TerminalID": "0300",
            "Retailer": " - ",
            "EAN": "4255663386411",
            "SerialNumberPAN": "60465565090582861",
            "PAN": "60465565090582861",
            "Transaction Type": "Status",
            "Original value": "0,00",
            "Transaction Amount": "0,00",
            "Currency": "EUR",
            "TransactionID": "0003030060465565090582861822012004193597",
            "Order ID": "0003030060465565090582861822012004193597",
            "Trans Comment": "",
            "Initial refund comment": "",
            "Transaction result": "unsuccessful",
            "error": "wrong PIN",
            "VOID": "",
            "Partner B2B": "",
        }
        table = _make_string_table([row])
        result = apply_schema(table)

        # All 20 source columns must appear under their snake_case names.
        for target_name in COLUMN_RENAMES.values():
            assert target_name in result.schema.names, f"Missing: {target_name}"

        assert result.schema.field("original_trans_date").type == pa.date32()
        assert result.schema.field("original_trans_time").type == pa.time32("s")
        assert pa.types.is_decimal(result.schema.field("transaction_amount").type)
        assert pa.types.is_decimal(result.schema.field("original_value").type)
        assert result.schema.field("transaction_id").type == pa.string()
        assert result.schema.field("ean").type == pa.string()

        assert result.column("original_trans_date").to_pylist() == [date(2025, 12, 20)]
        assert result.column("transaction_amount").to_pylist() == [Decimal("0.00")]
        assert result.column("transaction_result").to_pylist() == ["unsuccessful"]
        assert result.column("error").to_pylist() == ["wrong PIN"]
