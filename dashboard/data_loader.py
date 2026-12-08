"""Read-only bundle loader. Rehash on EVERY call; cache only verified bytes."""
from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile

import pandas as pd

ROOT=Path(__file__).resolve().parents[1]
if str(ROOT/'scripts') not in sys.path:sys.path.insert(0,str(ROOT/'scripts'))
from verify_dashboard_bundle import verify_bundle

ACCEPTED_RUN='p6-20261208T101115-verified'
ACCEPTED_MANIFEST_SHA='d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b'
DEFAULT_BUNDLE=ROOT/'outputs'/ACCEPTED_RUN/'dashboard_bundle'

class BundleError(ValueError):pass

@dataclass
class BundleData:
    manifest:dict
    json:dict
    tables:dict
    verified:dict
    fingerprint:str
    customers:pd.DataFrame
    profiles:pd.DataFrame
    strategies:pd.DataFrame

def _read(path,limit):
    if path.is_symlink():raise BundleError('Không nhận file symlink: '+path.name)
    with path.open('rb') as f:
        data=f.read(limit+1)
    if len(data)>limit:raise BundleError('File vượt kích thước đã khai báo: '+path.name)
    return data

def _snapshot(folder):
    manifest=_read(folder/'manifest.json',1024*1024)
    if hashlib.sha256(manifest).hexdigest()!=ACCEPTED_MANIFEST_SHA:
        raise BundleError('SHA-256 manifest không khớp bundle P6 đã nghiệm thu.')
    m=json.loads(manifest)
    if m['run_id']!=ACCEPTED_RUN or m['status']!='complete' or m['schema_version']!='dashboard-bundle-v1':
        raise BundleError('Sai run, schema hoặc manifest chưa complete.')
    payload={'manifest.json':manifest}
    for name,entry in m['files'].items():
        if Path(name).is_absolute() or '..' in Path(name).parts or '\\' in name or ':' in name:
            raise BundleError('Đường dẫn không hợp lệ trong manifest.')
        data=_read(folder/name,entry['bytes'])
        if len(data)!=entry['bytes'] or hashlib.sha256(data).hexdigest()!=entry['sha256']:
            raise BundleError('Sai kích thước/SHA-256: '+name)
        payload[name]=data
    items=tuple(sorted(payload.items()))
    fingerprint=hashlib.sha256(b''.join(n.encode()+b'\0'+hashlib.sha256(b).digest() for n,b in items)).hexdigest()
    return m,items,fingerprint

@lru_cache(maxsize=4)
def _semantic(fingerprint,items):
    # The verifier operates on precisely the bytes later parsed, so concurrent
    # source modifications cannot substitute unverified data after a cache hit.
    with tempfile.TemporaryDirectory(prefix='p7-verified-') as temp:
        p=Path(temp)
        for name,content in items:
            f=p/name;f.parent.mkdir(parents=True,exist_ok=True);f.write_bytes(content)
        return verify_bundle(p)

def load_bundle(folder=None):
    folder=Path(folder or os.environ.get('SEGMENT_BUNDLE_DIR') or DEFAULT_BUNDLE).expanduser().resolve()
    try:
        m,items,fingerprint=_snapshot(folder)
        verified=dict(_semantic(fingerprint,items))
        payload=dict(items)
        tables={name:pd.read_csv(io.BytesIO(data),dtype=str,keep_default_na=False,engine='c') for name,data in items if '/' not in name and name.endswith('.csv')}
        docs={name:json.loads(data) for name,data in items if '/' not in name and name.endswith('.json')}
        customers=tables['customer_segments.csv'].copy()
        for name in ['Recency','Frequency','Cluster']:customers[name]=customers[name].map(int)
        customers['Monetary']=customers.Monetary.map(Decimal)
        profiles=tables['segment_profiles.csv'].copy()
        for name in ['Cluster','CustomerCount']:profiles[name]=profiles[name].map(int)
        profiles['MonetaryTotal']=profiles.MonetaryTotal.map(Decimal)
        for name in profiles.columns:
            if name not in ['Cluster','CustomerCount','MonetaryTotal']:profiles[name]=profiles[name].map(float)
        strategies=tables['segment_strategies.csv'].copy();strategies['Cluster']=strategies.Cluster.map(int)
        mapping=dict(zip(strategies.Cluster,strategies.SegmentName))
        customers['SegmentName']=customers.Cluster.map(mapping)
        profiles['SegmentName']=profiles.Cluster.map(mapping)
        profiles['SegmentLabel']=profiles.apply(lambda r:'C{} · {}'.format(r.Cluster,r.SegmentName),axis=1)
        # Detect mutation during validation/parsing as well as on subsequent reruns.
        if _snapshot(folder)[2]!=fingerprint:raise BundleError('Bundle thay đổi trong khi đọc; không hiển thị kết quả.')
        return BundleData(m,docs,tables,verified,fingerprint,customers,profiles,strategies)
    except BundleError:raise
    except UnicodeError as exc:
        raise BundleError('Tiến trình cần chế độ UTF-8 để dùng verifier lịch sử. Khởi động bằng scripts/run_dashboard.ps1 hoặc python -X utf8 -m streamlit run dashboard/app.py.') from exc
    except (OSError,ValueError,KeyError,TypeError,ArithmeticError) as exc:
        raise BundleError('Không thể xác minh bundle: '+str(exc)) from exc
