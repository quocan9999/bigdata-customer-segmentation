"""Small immutable stage ledger shared by P8 runners; never execute shell strings."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import tempfile
import time
import uuid


def safe_run(value):
    if not isinstance(value, str) or not re.fullmatch(r'p8-[A-Za-z0-9][A-Za-z0-9._-]{0,78}', value):
        raise ValueError('Explicit safe P8 run ID required')
    return value


def safe_relative(value):
    if not isinstance(value, str) or not value or '\\' in value or ':' in value or PurePosixPath(value).is_absolute() or '..' in PurePosixPath(value).parts:
        raise ValueError('Unsafe artifact path')
    return value


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, default=str) + '\n').encode('utf-8')


def publish(path, content):
    """Exclusive, atomic publication; recovery accepts identical bytes without touching mtime."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if path.read_bytes() != content:
            raise ValueError('Existing artifact differs; preserved: ' + str(path))
        return
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.publish-', delete=False) as f:
            temporary = Path(f.name)
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if path.read_bytes() != content:
                raise ValueError('Concurrent artifact conflict: ' + str(path))
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def claim_output(folder, run_id, resume=False):
    """Reject unrelated nonempty directories before even writing preflight logs."""
    folder=Path(folder);safe_run(run_id)
    if folder.exists():
        if not resume:raise FileExistsError('Output exists; explicit verified resume required')
        claim=folder/'pipeline_claim.json'
        # In-progress P8 ledgers created before the claim format was added are
        # recognized only by their explicit reproduction config, never by name.
        marker=claim if claim.is_file() else folder/'config.json'
        if not marker.is_file():raise ValueError('Existing folder is not a P8 reproduction ledger')
        data=json.loads(marker.read_text(encoding='utf-8'))
        if data.get('run_id')!=run_id or data.get('purpose')!='reproduction':
            raise ValueError('Existing output belongs to another run/purpose')
    folder.mkdir(parents=True,exist_ok=True)
    publish(folder/'pipeline_claim.json',json_bytes(dict(schema_version='pipeline-claim-v1',run_id=run_id,purpose='reproduction')))


class StageStore:
    def __init__(self, root, run_id, config):
        self.root = Path(root)
        self.run = safe_run(run_id)
        self.config_sha = hashlib.sha256(json_bytes(config)).hexdigest()

    def path(self, stage):
        if not re.fullmatch('[a-z]+', stage):
            raise ValueError('Unsafe stage')
        return self.root / 'stages' / (stage + '.json')

    def recover(self, stage):
        p = self.path(stage)
        m = json.loads(p.read_text(encoding='utf-8'))
        if m['status'] != 'complete' or m['run_id'] != self.run or m['stage'] != stage or m['config_sha256'] != self.config_sha:
            raise ValueError('Stage incomplete or source/config identity changed')
        if m['previous']:
            prev = m['previous']
            self.recover(prev['stage'])
            if digest(self.path(prev['stage'])) != prev['sha256']:
                raise ValueError('Stage provenance changed')
        for name, entry in m['files'].items():
            p = self.root / safe_relative(name)
            if p.is_symlink() or not p.is_file() or p.stat().st_size != entry['bytes'] or digest(p) != entry['sha256']:
                raise ValueError('Stage artifact changed: ' + name)
        return m

    def complete(self, stage, result, files, previous=None):
        if self.path(stage).exists():
            raise FileExistsError('Stage exists; use verified resume: ' + stage)
        prior = None
        if previous:
            self.recover(previous)
            prior = dict(stage=previous, sha256=digest(self.path(previous)))
        descriptors = {}
        for name in files:
            p = self.root / safe_relative(name)
            if p.is_symlink() or not p.is_file():
                raise ValueError('Missing/unsafe artifact')
            descriptors[name] = dict(bytes=p.stat().st_size, sha256=digest(p))
        m = dict(schema_version='pipeline-stage-v1', run_id=self.run, stage=stage, status='complete',
                 purpose='reproduction', config_sha256=self.config_sha, previous=prior,
                 files=descriptors, result=result, recorded_at=datetime.now(timezone.utc).isoformat())
        publish(self.path(stage), json_bytes(m))
        return m


def checked_call(out, label, argv, cwd=None, stdin_path=None):
    out = Path(out)
    log = out / 'logs' / (label + '-' + uuid.uuid4().hex[:12])
    log.mkdir(parents=True)
    start = datetime.now(timezone.utc).isoformat()
    before = time.perf_counter()
    from contextlib import ExitStack
    with ExitStack() as stack:
        so = stack.enter_context((log / 'stdout.txt').open('xb'))
        se = stack.enter_context((log / 'stderr.txt').open('xb'))
        incoming = stack.enter_context(Path(stdin_path).open('rb')) if stdin_path else None
        result = subprocess.run([str(x) for x in argv], cwd=cwd, stdout=so, stderr=se, stdin=incoming)
    record = dict(argv=[str(x) for x in argv], started_at=start, exit_code=result.returncode,
                  elapsed_seconds=time.perf_counter() - before,
                  stdout=(log / 'stdout.txt').relative_to(out).as_posix(), stderr=(log / 'stderr.txt').relative_to(out).as_posix())
    with (out / 'commands.jsonl').open('a', encoding='utf-8') as f:
        f.write(json.dumps(record, ensure_ascii=False) + '\n')
    print(label + ': exit=' + str(result.returncode), flush=True)
    if result.returncode:
        raise RuntimeError('Stage failed; see ' + str(log))
    return (log / 'stdout.txt').read_bytes()
