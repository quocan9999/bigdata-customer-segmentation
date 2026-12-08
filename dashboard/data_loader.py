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

def _snapshot(folder,trust_file=None):
    manifest=_read(folder/'manifest.json',1024*1024)
    m=json.loads(manifest)
    payload={'manifest.json':manifest}
    if m.get('schema_version')=='dashboard-bundle-v1':
        if hashlib.sha256(manifest).hexdigest()!=ACCEPTED_MANIFEST_SHA:
            raise BundleError('SHA-256 manifest không khớp bundle P6 đã nghiệm thu.')
        if m['run_id']!=ACCEPTED_RUN or m['status']!='complete':
            raise BundleError('Sai run hoặc manifest chưa complete.')
    elif m.get('schema_version')=='dashboard-bundle-v2':
        if not trust_file:raise BundleError('Bundle tái lập cần file trust do người vận hành chỉ định.')
        trust_path=Path(trust_file).expanduser()
        if trust_path.resolve().is_relative_to(folder):raise BundleError('File trust phải nằm ngoài bundle.')
        trust=_read(trust_path,65536);t=json.loads(trust)
        if t.get('manifest_sha256')!=hashlib.sha256(manifest).hexdigest():raise BundleError('Manifest không khớp trust tái lập.')
        payload['__operator_trust__.json']=trust
    else:raise BundleError('Schema bundle không được hỗ trợ.')
    for name,entry in m['files'].items():
        if Path(name).is_absolute() or '..' in Path(name).parts or '\\' in name or ':' in name or name in ['manifest.json','__operator_trust__.json']:
            raise BundleError('Đường dẫn không hợp lệ trong manifest.')
        if type(entry.get('bytes')) is not int or not 0<=entry['bytes']<=64*1024*1024:raise BundleError('Kích thước artifact không hợp lệ.')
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
        p=Path(temp)/'bundle';p.mkdir()
        trust=None
        for name,content in items:
            if name=='__operator_trust__.json':
                trust=Path(temp)/'operator_trust.json';trust.write_bytes(content);continue
            f=p/name;f.parent.mkdir(parents=True,exist_ok=True);f.write_bytes(content)
        if trust is not None:
            from verify_reproduction_bundle import verify_reproduction_bundle
            return verify_reproduction_bundle(p,trust)
        return verify_bundle(p)

def load_bundle(folder=None,trust_file=None):
    folder=Path(folder or os.environ.get('SEGMENT_BUNDLE_DIR') or DEFAULT_BUNDLE).expanduser().resolve()
    trust_file=trust_file or os.environ.get('SEGMENT_BUNDLE_TRUST')
    try:
        m,items,fingerprint=_snapshot(folder,trust_file)
        verified=dict(_semantic(fingerprint,items))
        payload=dict(items)
        verified['manifest_sha256']=hashlib.sha256(payload['manifest.json']).hexdigest()
        tables={name:pd.read_csv(io.BytesIO(data),dtype=str,keep_default_na=False,engine='c') for name,data in items if '/' not in name and name.endswith('.csv')}
        docs={name:json.loads(data) for name,data in items if '/' not in name and name.endswith('.json') and name!='__operator_trust__.json'}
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
        if _snapshot(folder,trust_file)[2]!=fingerprint:raise BundleError('Bundle thay đổi trong khi đọc; không hiển thị kết quả.')
        return BundleData(m,docs,tables,verified,fingerprint,customers,profiles,strategies)
    except BundleError:raise
    except UnicodeError as exc:
        raise BundleError('Tiến trình cần chế độ UTF-8 để dùng verifier lịch sử. Khởi động bằng scripts/run_dashboard.ps1 hoặc python -X utf8 -m streamlit run dashboard/app.py.') from exc
    except (OSError,ValueError,KeyError,TypeError,ArithmeticError) as exc:
        raise BundleError('Không thể xác minh bundle: '+str(exc)) from exc
