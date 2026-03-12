"""Schema contract for the ePay transaction report CSV.

This module defines the canonical column mapping and target data types for
every ePay transaction report CSV file.  The schema is applied once after
reading each CSV to guarantee that Snowflake always receives identically
typed data, regardless of which file or time window is being ingested.

Columns not present in the source table are skipped silently (forward-
compatibility).  Columns not listed here — such as the metadata columns
appended by :func:`utils.read_csv_files` — are preserved unchanged.

Attributes:
    COLUMN_RENAMES: Mapping from original CSV header strings to their
        normalised snake_case column names used in Snowflake.
    COLUMN_SCHEMA: Target PyArrow types for every normalised column.
        This is the single source of truth for Snowflake data types.

"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc

# Maps each raw CSV header (as it appears in the file) to its normalised
# snake_case equivalent.  Keep in sync with the actual file headers.
COLUMN_RENAMES: dict[str, str] = {
    "Original Trans Date": "original_trans_date",
    "Original Trans Time": "original_trans_time",
    "CardProfile": "card_profile",
    "TerminalID": "terminal_id",
    "Retailer": "retailer",
    "EAN": "ean",
    "SerialNumberPAN": "serial_number_pan",
    "PAN": "pan",
    "Transaction Type": "transaction_type",
    "Original value": "original_value",
    "Transaction Amount": "transaction_amount",
    "Currency": "currency",
    "TransactionID": "transaction_id",
    "Order ID": "order_id",
    "Trans Comment": "trans_comment",
    "Initial refund comment": "initial_refund_comment",
    "Transaction result": "transaction_result",
    "error": "error",
    "VOID": "void",
    "Partner B2B": "partner_b2b",
}

# Declares the PyArrow target type for every normalised column.  Columns that
# require special parsing (dates, times, decimals) are handled by apply_schema;
# all others are cast directly.
COLUMN_SCHEMA: dict[str, pa.DataType] = {
    # Date encoded as "DD.MM.YYYY" in the source CSV.
    "original_trans_date": pa.date32(),
    # Time encoded as "HH:MM:SS" in the source CSV.
    "original_trans_time": pa.time32("s"),
    "card_profile": pa.string(),
    # Terminal IDs like "0300" or "47941672" — must stay string to keep leading zeros.
    "terminal_id": pa.string(),
    "retailer": pa.string(),
    # EAN/barcode: pure digits but must stay string to preserve leading zeros.
    "ean": pa.string(),
    # Card identifiers: long digit strings that must not be truncated by int64
    # or have leading zeros silently dropped.
    "serial_number_pan": pa.string(),
    "pan": pa.string(),
    # Categorical: "Status" | "Redeem" | "Refund".
    "transaction_type": pa.string(),
    # Monetary amounts use German decimal notation ("150,00").  decimal128 is
    # preferred over float64 to avoid IEEE-754 rounding in financial data.
    "original_value": pa.decimal128(18, 2),
    "transaction_amount": pa.decimal128(18, 2),
    "currency": pa.string(),
    "transaction_id": pa.string(),
    "order_id": pa.string(),
    "trans_comment": pa.string(),
    "initial_refund_comment": pa.string(),
    # Categorical: "successful" | "unsuccessful".
    "transaction_result": pa.string(),
    # Nullable free-text error description, e.g. "wrong PIN".
    "error": pa.string(),
    # Nullable; possible values unknown from sample data — kept as string.
    "void": pa.string(),
    "partner_b2b": pa.string(),
}

# Columns that require date parsing ("DD.MM.YYYY" → pa.date32).
_DATE_COLUMNS: frozenset[str] = frozenset({"original_trans_date"})

# Columns that require time parsing ("HH:MM:SS" → pa.time32("s")).
_TIME_COLUMNS: frozenset[str] = frozenset({"original_trans_time"})

# Columns that use a German comma as the decimal separator.
_DECIMAL_COLUMNS: frozenset[str] = frozenset({"original_value", "transaction_amount"})

# Columns that may carry a spurious leading apostrophe from Excel "store as text"
# formatting.  The apostrophe is stripped before the value is cast.
_STRIP_LEADING_APOSTROPHE_COLUMNS: frozenset[str] = frozenset({"serial_number_pan"})


def apply_schema(table: pa.Table) -> pa.Table:
    """Rename and cast a raw ePay CSV table to the defined schema contract.

    Renames raw CSV headers to snake_case, then casts each column to its
    declared type.  Date columns are parsed from ``DD.MM.YYYY``, time columns
    from ``HH:MM:SS``, and decimal columns that use the German comma separator
    (``"150,00"``) are normalised before casting.

    Columns absent from *table* are skipped silently (forward-compatibility).
    Columns not listed in :data:`COLUMN_SCHEMA` — such as the metadata columns
    appended by :func:`utils.read_csv_files` — are preserved unchanged.

    Args:
        table: A PyArrow Table where all source columns are typed as
            ``pa.string()``.

    Returns:
        A new PyArrow Table with renamed columns and proper data types.

    """
    # Step 1: rename CSV columns to snake_case; leave unknown columns as-is.
    new_names = [COLUMN_RENAMES.get(col, col) for col in table.column_names]
    table = table.rename_columns(new_names)

    # Step 2: cast each column declared in the schema.
    for col_name, target_type in COLUMN_SCHEMA.items():
        if col_name not in table.schema.names:
            continue

        idx = table.schema.get_field_index(col_name)
        col = table.column(col_name)

        if col_name in _STRIP_LEADING_APOSTROPHE_COLUMNS:
            # Remove a spurious leading apostrophe left by Excel's "store as
            # text" formatting (e.g. "'60465555536405181" → "60465555536405181").
            col = pc.replace_substring_regex(col, pattern="^'", replacement="")

        if col_name in _DATE_COLUMNS:
            # "DD.MM.YYYY" → intermediate timestamp(s) → date32
            col = pc.cast(
                pc.strptime(col, format="%d.%m.%Y", unit="s"),
                pa.date32(),
            )
        elif col_name in _TIME_COLUMNS:
            # "HH:MM:SS" → intermediate timestamp(s) → time32("s")
            col = pc.cast(
                pc.strptime(col, format="%H:%M:%S", unit="s"),
                pa.time32("s"),
            )
        elif col_name in _DECIMAL_COLUMNS:
            # German number format uses "." as thousands separator and "," as
            # decimal separator (e.g. "2.500,00").  Remove the thousands
            # separator first, then replace the decimal comma with a dot so
            # that PyArrow can parse the result as a valid decimal128 number.
            col = pc.replace_substring(col, pattern=".", replacement="")
            col = pc.cast(
                pc.replace_substring(col, pattern=",", replacement="."),
                pa.decimal128(18, 2),
            )
        else:
            col = pc.cast(col, target_type)

        table = table.set_column(idx, col_name, col)

    return table
