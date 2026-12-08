"""Reproducible synthetic integration fixture; never mix with research raw data."""
import argparse
import csv
import json
from pathlib import Path

COLUMNS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
           "UnitPrice", "CustomerID", "Country"]
FIRST = ["I1", "001A", 'a,"b"\nline', "2", "2020-01-01 00:00:00", "1.25", "00123", "UK"]
ROWS = [FIRST, FIRST,
        ["C2", "B", "", "-1", "2020-01-02 00:00:00", "3", "", "UK"],
        ["I3", "C", "p", "0", "not-a-date", "0", "99", ""],
        ["I4", "42", "p", "oops", "2020-01-03 00:00:00", "bad", "88", "UK"],
        ["I5", "D", "p", "1.5", "2020-01-04 00:00:00", "-2", "77", "UK"],
        [""] * 8, ["I6", "E", "x", "1", "", "", "66", "UK"]]
EXPECTED = {
    "raw_count": 8,
    "distinct_customers_nonmissing_trimmed": 5,
    "distinct_invoices_nonmissing_trimmed": 6,
    "missing_by_column": {"CustomerID": 2, "InvoiceDate": 2, "UnitPrice": 2},
    "diagnostic_counts": {"cancellation_rows": 1, "quantity_parse_errors_nonmissing": 2,
                          "quantity_nonpositive": 2, "quantity_invalid_or_nonpositive": 5,
                          "unit_price_parse_errors_nonmissing": 1, "unit_price_nonpositive": 2,
                          "unit_price_invalid_or_nonpositive": 5,
                          "invoice_date_parse_errors_nonmissing": 1},
    "duplicate_raw_8_columns": {"groups": 1, "rows_in_groups": 2, "extra_rows": 1},
    "rows_removed": 0, "cleaning_applied": False, "dataset_kind": "synthetic_fixture",
}


def verify(actual, expected=EXPECTED):
    for key, value in expected.items():
        if isinstance(value, dict):
            verify(actual[key], value)
        elif actual[key] != value:
            raise AssertionError("{}: observed {!r}, expected {!r}".format(key, actual[key], value))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--generate", type=Path, help="new directory for synthetic fixture.csv")
    group.add_argument("--verify", type=Path, help="actual JSON exported from the Spark fixture run")
    args = parser.parse_args()
    if args.generate:
        args.generate.mkdir(parents=True, exist_ok=False)
        with (args.generate / "fixture.csv").open("x", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(COLUMNS)
            writer.writerows(ROWS)
        (args.generate / "expected.json").write_text(json.dumps(EXPECTED, indent=2), encoding="utf-8")
        print("Created 8-row synthetic integration fixture")
    else:
        verify(json.loads(args.verify.read_text(encoding="utf-8")))
        print("FIXTURE_INTEGRATION_CHECK: PASS")


if __name__ == "__main__":
    main()
