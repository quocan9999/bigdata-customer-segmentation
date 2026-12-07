"""Synthetic P3 integration CSV and independently hand-counted expectations."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

COLUMNS = ['InvoiceNo','StockCode','Description','Quantity','InvoiceDate','UnitPrice','CustomerID','Country']
BASE = ['I1','001A',' item ','2','2020-01-01 00:00:00','1.25','00123',' UK ']


def row(**changes):
    values = dict(zip(COLUMNS, BASE))
    values.update(changes)
    return [values[c] for c in COLUMNS]


ROWS = [row(), row(), row(InvoiceNo='I2', Description='', Quantity='1', UnitPrice='0.1'),
        row(InvoiceNo='I3', Quantity='100000', UnitPrice='0.000001'),
        row(CustomerID=''), row(CustomerID='bad'), row(InvoiceNo=''),
        row(InvoiceDate=''), row(InvoiceDate='2020-02-30 00:00:00'), row(InvoiceDate='2020-1-01 00:00:00'),
        row(InvoiceNo=' c2 '), row(Quantity='-1'), row(Quantity='0'), row(Quantity='1.5'),
        row(Quantity='oops'), row(Quantity='9223372036854775808'), row(UnitPrice='-1'),
        row(UnitPrice='0'), row(UnitPrice='oops'),
        row(CustomerID='', InvoiceNo='C3', Quantity='-1', UnitPrice='-2'),
        row(Quantity='9223372036854775807', UnitPrice='99999999999999'),
        row(InvoiceNo='\t'), row(InvoiceNo='\tC4\n'), row(CustomerID='\t00123\n'), row(CustomerID='001\n23')]
EXPECTED = dict(raw_count=25, clean_count=5, rejected_count=20, distinct_customers=1,
                distinct_invoices=3, distinct_customer_invoice_pairs=3, clean_total_amount='7.700000',
                # Three identical valid rows add 2; blank and tab-only InvoiceNo add 1 more raw duplicate.
                duplicate_extra_rows=3, row_reconciliation_passed=True,
                rejected_count_by_reason=dict(csv_structure_invalid=0, customer_id_invalid=4,
                    invoice_or_date_invalid=5, cancelled_invoice=2, quantity_invalid=5,
                    unit_price_invalid=3, line_amount_invalid=1))


def verify(actual):
    for key, expected in EXPECTED.items():
        if actual[key] != expected:
            raise AssertionError('{}: {!r} != {!r}'.format(key, actual[key], expected))
    assert actual['readback']['passed'] and actual['readback']['multiset_equal']
    assert actual['dataset_kind'] == 'synthetic_fixture'
    assert actual['diagnostic_counts']['line_amount_invalid'] == 5
    assert actual['readback']['clean_total_amount'] == '7.700000'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--generate', type=Path)
    group.add_argument('--verify', type=Path)
    args = parser.parse_args()
    if args.generate:
        args.generate.mkdir(parents=True, exist_ok=False)
        path = args.generate / 'fixture.csv'
        with path.open('x', encoding='utf-8', newline='') as stream:
            writer = csv.writer(stream, lineterminator='\n')
            writer.writerow(COLUMNS)
            writer.writerows(ROWS)
        (args.generate/'expected.json').write_text(json.dumps(EXPECTED,indent=2),encoding='utf-8')
        print(json.dumps(dict(rows=len(ROWS), bytes=path.stat().st_size, sha256=hashlib.sha256(path.read_bytes()).hexdigest())))
    else:
        verify(json.loads(args.verify.read_text(encoding='utf-8')))
        print('P3_FIXTURE_CHECK: PASS')


if __name__ == '__main__':
    main()
