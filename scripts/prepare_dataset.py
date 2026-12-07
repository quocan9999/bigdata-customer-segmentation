"""Convert XLSX to UTF-8 CSV without filtering, imputing, rounding or deduplicating."""
import argparse
import csv
import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import openpyxl
from dataset_common import COLUMNS, sha256, utc_now, write_json_new


def cell_text(cell):
    value = cell.value
    if cell.data_type == "f":
        raise ValueError("Unsupported formula cell; do not replace uncached values")
    if value is None:
        return ""
    if isinstance(value, datetime):
        if value.microsecond:
            raise ValueError("Unsupported subsecond timestamp; refusing silent truncation")
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d 00:00:00")
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float, Decimal)):
        # Convert representation only: no money quantization and no arithmetic on floats.
        text = format(Decimal(str(value)), "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    return str(value)


def convert_workbook(source, output, metadata_path, sheet_name=None):
    source, output, metadata_path = map(Path, (source, output, metadata_path))
    if source.suffix.lower() != ".xlsx":
        raise ValueError("Input format must be .xlsx")
    for path in (output, metadata_path):
        if path.exists():
            raise FileExistsError(path)
    try:
        book = openpyxl.load_workbook(source, read_only=True, data_only=False, keep_links=False)
    except Exception as exc:
        raise ValueError("Invalid XLSX input: {}".format(type(exc).__name__)) from exc
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".partial-" + uuid4().hex)
    try:
        if sheet_name is None and len(book.sheetnames) != 1:
            raise ValueError("Multiple worksheets: select one explicitly with --sheet")
        selected = sheet_name or book.sheetnames[0]
        if selected not in book.sheetnames:
            raise ValueError("Requested worksheet not found")
        sheet = book[selected]
        if sheet.max_column != len(COLUMNS):
            raise ValueError("Expected exactly 8 columns")
        rows = sheet.iter_rows()
        header = tuple(cell.value for cell in next(rows))
        if header != COLUMNS:
            raise ValueError("Unexpected XLSX header: {!r}".format(header))
        excel_rows = 0
        with temporary.open("x", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(COLUMNS)
            for row in rows:
                writer.writerow([cell_text(cell) for cell in row])
                excel_rows += 1
        with temporary.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            if tuple(next(reader)) != COLUMNS:
                raise ValueError("CSV header roundtrip mismatch")
            csv_rows = 0
            for row in reader:
                if len(row) != len(COLUMNS):
                    raise ValueError("CSV record does not contain 8 attributes")
                csv_rows += 1
        if csv_rows != excel_rows:
            raise ValueError("Excel/CSV data row count mismatch")
        record = {"source_file": source.name, "source_bytes": source.stat().st_size,
                  "source_sha256": sha256(source), "sheets": book.sheetnames,
                  "selected_sheet": selected, "worksheet_max_row": sheet.max_row,
                  "columns": list(COLUMNS), "excel_data_rows": excel_rows,
                  "csv_data_rows": csv_rows, "csv_file": output.name,
                  "csv_bytes": temporary.stat().st_size, "csv_sha256": sha256(temporary),
                  "encoding": "UTF-8", "timestamp_format": "yyyy-MM-dd HH:mm:ss",
                  "analysis_timezone": "UTC (analysis convention, source timezone unspecified)",
                  "numeric_conversion": "Decimal(str(cell.value)), fixed notation, no quantization",
                  "cleaning_applied": False, "instructor_approval": "pending",
                  "openpyxl_version": openpyxl.__version__, "converted_at": utc_now()}
        # Hard-link publication is exclusive: an existing raw CSV can never be replaced.
        os.link(temporary, output)
        write_json_new(metadata_path, record)
        return record
    finally:
        book.close()
        if temporary.exists():
            temporary.unlink()  # Only this invocation's uniquely named temporary file.


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw/Online Retail.xlsx"))
    parser.add_argument("--output", type=Path, default=Path("data/raw/online_retail.csv"))
    parser.add_argument("--metadata", type=Path, default=Path("data/raw/conversion_metadata.json"))
    parser.add_argument("--sheet")
    args = parser.parse_args()
    result = convert_workbook(args.input, args.output, args.metadata, args.sheet)
    print("CONVERSION_COMPLETE:", result, flush=True)


if __name__ == "__main__":
    main()
