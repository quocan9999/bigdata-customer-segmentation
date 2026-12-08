"""Versioned P8 model artifact identity; separate from historical provenance pins."""
import hashlib
import json
from pathlib import PurePosixPath
import re


def tree_manifest(entries):
    files = sorted(entries, key=lambda e: e['path'])
    names = set()
    if not files or len(files) > 10000:
        raise ValueError('Empty/unbounded model tree')
    for entry in files:
        name = entry['path']
        if not name or name in names or PurePosixPath(name).is_absolute() or '..' in PurePosixPath(name).parts or '\\' in name or ':' in name:
            raise ValueError('Unsafe/duplicate model artifact')
        if type(entry['bytes']) is not int or entry['bytes'] < 0 or re.fullmatch('[0-9a-f]{64}', entry['sha256']) is None:
            raise ValueError('Invalid model descriptor')
        names.add(name)
    payload = (json.dumps(files, sort_keys=True, indent=2) + '\n').encode('utf-8')
    return dict(files=files, sha256=hashlib.sha256(payload).hexdigest())


def tree_snapshot(spark, uri):
    """Only bounded path/length/hash aggregates reach driver; file content stays on Spark."""
    from urllib.parse import urlsplit
    from pyspark.sql import functions as F
    frame = spark.read.format('binaryFile').option('recursiveFileLookup', 'true').load(uri)
    rows = frame.select('path', F.col('length').alias('bytes'), F.sha2('content', 256).alias('sha256')).take(10001)
    prefix = urlsplit(uri).path.rstrip('/') + '/'
    entries = []
    for row in rows:
        path = urlsplit(row.path).path
        if not path.startswith(prefix):
            raise ValueError('Model snapshot escaped root')
        entries.append(dict(path=path[len(prefix):], bytes=row.bytes, sha256=row.sha256))
    return dict(tree_manifest(entries), uri=uri.rstrip('/'))


def authenticate_report(payload, expected_sha, run, stage, raw_sha):
    """Authenticate upstream bytes against the host's already verified stage ledger."""
    if not expected_sha or hashlib.sha256(payload).hexdigest()!=expected_sha:
        raise ValueError('Upstream report does not match independent stage pin')
    report=json.loads(payload.decode('utf-8'))
    if any(report.get(k)!=v for k,v in [('run_id',run),('stage',stage),('purpose','reproduction'),('status','complete'),('source_sha256',raw_sha)]):
        raise ValueError('Upstream report identity mismatch')
    required={'clean':['clean'],'rfm':['clean','rfm'],'train':['rfm'],'select':['rfm','prediction','profiles'],'profile':['prediction','profiles','strategies']}.get(stage,[])
    if not set(required).issubset(report.get('snapshots',{})):
        raise ValueError('Required stage snapshots missing')
    if stage=='train' and 'training_models' not in report.get('artifact_trees',{}):
        raise ValueError('Training model tree identity missing')
    if stage=='select' and 'selected_components' not in report.get('artifact_trees',{}):
        raise ValueError('Selected model tree identity missing')
    prefix='hdfs://namenode:8020/bigdata/reproduction/'+run+'/'
    for snapshot in list(report.get('snapshots',{}).values())+list(report.get('artifact_trees',{}).values()):
        if not snapshot.get('uri','').startswith(prefix) or '..' in PurePosixPath(snapshot['uri']).parts:
            raise ValueError('Snapshot outside reproduction namespace')
    return report
