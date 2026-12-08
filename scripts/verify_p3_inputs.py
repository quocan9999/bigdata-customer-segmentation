"""Validate saved P3 metadata hashes and emit expected clean provenance for P4."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
from rfm import load_p3_provenance

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-dir',type=Path,required=True)
    parser.add_argument('--source-run-id',required=True)
    parser.add_argument('--raw-source-sha256',required=True)
    args=parser.parse_args()
    print(json.dumps(load_p3_provenance(args.source_dir,args.source_run_id,args.raw_source_sha256),ensure_ascii=False,sort_keys=True))
