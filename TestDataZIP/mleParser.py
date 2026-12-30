#!/usr/bin/env python3
"""November 1 verified ClickHouse ETL, independent of the production parser.

Active mode: etlRun; database TeslaProduct; data root /data/Database.
Keepalive and operational monitoring belong exclusively to mleMonitor.py.
Profiling, reversible encoding and modular business rules: mleValidation.py.
The v1 Parquet adapter documented below remains for inventory and exact reuse;
its legacy complete status does not mean ClickHouse publication.

Independent ETL stages: archive inventory, decoding, profiling, structuring and verified publication.
This worker processes all November 1 packages in its own plan.json sequentially.
Its queue, schemas, business rules, database, checkpoints and keepalive lifecycle are project-local.

Legacy adapter control: local SQLite (parameterized SQL). Intermediate facts: typed Parquet,
queried using a local DuckDB catalog. This is a lossless structured staging model,
its completion alone does not claim a verified business-database publication.

Lossless model v1:
* packageUid identifies an hourly source occurrence (name + content hash).
* fileUid identifies its complete ordinal member chain, including duplicate names.
* mleSha256 deduplicates physical decoding only, not business tests or retests.
* nodeFact preserves objects, arrays, scalars, explicit nulls and ordering.
* primitive arrays use sparse typed series, recording length and original indices.
  All-null arrays still have a node; missing fields have no node; zeros stay zeros.
* fieldDictionary preserves arbitrary keys and array wildcards without wide tables.
* runFact/testItemFact index actual runs/tests; summary-only MLE creates no fake test.
* all decoded JSON documents are retained, including unknown fields. No raw MLE
  or decoded JSON is retained in published structured data. Source ZIPs stay put.
* publication requires Parquet read-back and exact canonical JSON round-trip hash.

Non-MLE files are indexed in their original nested ZIPs, not recompressed/copied.
Report rendering belongs to zipDownloadDashboard.html; this file has no reporting job.
All functions use lowerCamelCase; __init__ is Python's required constructor hook.
"""
from __future__ import annotations

import argparse
import base64
import zlib
import bz2
import collections
import contextlib
import datetime as dt
import fcntl
import gzip
import hashlib
import io
import json
import lzma
import math
import os
from pathlib import Path, PurePosixPath
import re
import resource
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid
import zipfile

HERE = Path(__file__).resolve().parent
DEFAULT_RUNTIME = Path('/data/zip/logs/mle_etl_20261101')
DEFAULT_OUTPUT = Path('/data/zip/mleStructured/2026-11-01')
MLA_BIN = Path.home() / '.local/share/teslaProduct/TestDataZIP/mlaTool/mla'
SCHEMA_VERSION = 1
MAX_MEMBER_BYTES = 64 * 1024**3
MAX_PACKAGE_EXPANSION = 2 * 1024**4
MAX_JSON_BYTES = 8 * 1024**3
MAX_DEPTH = 16
DECODER_COMPLETENESS_DIAGNOSTIC = re.compile(
    r'unrecogni[sz]ed entr(?:y|ies)|require a newer version of MLA|'
    r'(?:some )?data in the reports could be missing', re.I)


class DecoderCompletenessReview(RuntimeError):
    """The decoder emitted JSON but did not establish full MLE coverage."""
    pass


def assertDecoderCompleteness(diagnostics):
    if DECODER_COMPLETENESS_DIAGNOSTIC.search(diagnostics or ''):
        raise DecoderCompletenessReview(
            'DECODER_COMPLETENESS_REVIEW: MLA reports potentially omitted source entries; '
            'retain the source and decode again with a verified compatible MLA. '
            + str(diagnostics)[:3000])


class DecodeSpaceWait(RuntimeError):
    pass


def nowIso():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')


def jsonText(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def contentKey(value):
    return hashlib.sha256(jsonText(value).encode()).hexdigest()


def canonicalHash(value):
    # The native encoder avoids per-value Python iteration on multi-million-point arrays.
    # The worker holds only one decoded MLE; all original types and nulls still participate.
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True,
                         separators=(',', ':'), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def atomicJson(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + '.' + str(os.getpid()) + '.' + uuid.uuid4().hex + '.tmp')
    with temp.open('w') as handle:
        json.dump(value, handle, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, path)


def fileHash(path, onChunk=None):
    h = hashlib.sha256()
    with Path(path).open('rb') as handle:
        while chunk := handle.read(4 * 1024**2):
            h.update(chunk)
            if onChunk:
                onChunk(len(chunk))
    return h.hexdigest()


def readJson(path, default=None):
    try:
        return json.loads(Path(path).read_bytes())
    except (OSError, ValueError):
        return default


def noDuplicateKeys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key: ' + key)
        result[key] = value
    return result


def valueKind(value):
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'bool'
    if isinstance(value, int):
        return 'int' if -(2**63) <= value < 2**63 else 'bigInt'
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError('Non-finite JSON number needs an explicit format decision')
        return 'float'
    if isinstance(value, str):
        return 'text'
    raise TypeError(type(value).__name__)


def createPlan(runtime, output):
    """Discover a full day, without a sample-count cap. Existing plans are immutable."""
    sources = sorted(Path('/data/zip').glob('*_1h_zip/2026/11/01/*.zip'))
    packages = []
    for path in sources:
        if not re.search(r'_20261101\d{2}_\d{10}\.zip$', path.name):
            continue
        stat = path.stat()
        if stat.st_size <= 0:
            continue
        packages.append({'sourcePath': str(path), 'sourceBytes': stat.st_size,
            'sourceMtimeNs': stat.st_mtime_ns, 'reason': '11月1日全量顺序处理'})
    packages.sort(key=lambda x: (re.search(r'_(20261101\d{2})_',Path(x['sourcePath']).name).group(1),
                                 Path(x['sourcePath']).name))
    if not packages:
        raise RuntimeError('No complete November 1 ZIPs found')
    plan = {'schemaVersion': SCHEMA_VERSION, 'date': '2026-11-01', 'scopeMode':'allDay',
            'limit': None, 'expectedPackages':len(packages), 'revision':uuid.uuid4().hex,
            'scopeRule': 'first hourly filename timestamp is 20261101',
            'selection':'all local November 1 hourly packages; no sample cap',
            'createdAt':nowIso(), 'outputRoot':str(output), 'packages':packages}
    atomicJson(runtime / 'plan.json', plan)
    return plan


class ParquetFacts:
    def __init__(self, directory, mleSha, onStage=None):
        import pyarrow as pa
        self.pa = pa
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.mleSha = mleSha
        self.onStage = onStage or (lambda *a, **k: None)
        base = [('mleSha256', pa.string())]
        self.schemas = {
            'nodeFact': pa.schema(base + [
                ('nodeId', pa.int64()), ('parentId', pa.int64()),
                ('memberName', pa.string()), ('sourceIndex', pa.int64()),
                ('nodeKind', pa.string()), ('childCount', pa.int64()),
                ('fieldKey', pa.string())]),
            'fieldDictionary': pa.schema(base + [('fieldKey', pa.string()),
                ('pathTokens', pa.string())]),
            'runFact': pa.schema(base + [('documentIndex', pa.int64()),
                ('runIndex', pa.int64()), ('runKey', pa.string()), ('nodeId', pa.int64()),
                ('hasTests', pa.bool_()), ('testCount', pa.int64())]),
            'testItemFact': pa.schema(base + [('documentIndex', pa.int64()),
                ('runIndex', pa.int64()), ('testIndex', pa.int64()),
                ('runKey', pa.string()), ('testKey', pa.string()), ('nodeId', pa.int64())]),
        }
        kinds = {'int': pa.int64(), 'float': pa.float64(), 'bool': pa.bool_(),
                 'text': pa.string(), 'bigInt': pa.string()}
        for kind, dataType in kinds.items():
            self.schemas['scalar' + kind[0].upper() + kind[1:] + 'Fact'] = pa.schema(
                base + [('nodeId', pa.int64()), ('value', dataType)])
            self.schemas['series' + kind[0].upper() + kind[1:] + 'Fact'] = pa.schema(
                base + [('nodeId', pa.int64()), ('sourceIndices', pa.list_(pa.int64())),
                        ('values', pa.list_(dataType))])
        self.buffers = {name: [] for name in self.schemas}
        self.writers = {}
        self.counts = collections.Counter()
        self.fields = {}
        self.fieldStats = {}
        self.nodeSeq = 0
        self.profile = collections.Counter()

    def append(self, table, row):
        row = {'mleSha256': self.mleSha, **row}
        self.buffers[table].append(row)
        self.counts[table] += 1
        if len(self.buffers[table]) >= 12000:
            self.flush(table)

    def flush(self, name):
        import pyarrow.parquet as pq
        rows = self.buffers[name]
        if not rows:
            return
        if name not in self.writers:
            self.writers[name] = pq.ParquetWriter(str(self.directory / (name + '.parquet')),
                self.schemas[name], compression='zstd', use_dictionary=True)
        self.writers[name].write_table(self.pa.Table.from_pylist(rows, schema=self.schemas[name]))
        rows.clear()

    def fieldFor(self, tokens):
        tokenText = jsonText(tokens)
        if tokenText not in self.fields:
            key = hashlib.sha256(tokenText.encode()).hexdigest()
            self.fields[tokenText] = key
            self.append('fieldDictionary', {'fieldKey': key, 'pathTokens': tokenText})
            self.fieldStats[key] = {'pathTokens': tokens, 'scalarCount': 0, 'seriesCount': 0,
                'arraySlots': 0, 'nullSlots': 0, 'zeroValues': 0, 'valueKinds': {},
                'maxArrayLength': 0}
        return self.fields[tokenText]

    def walk(self, value, parentId=-1, memberName='', sourceIndex=-1, tokens=(), actualPath=()):
        nodeId = self.nodeSeq
        self.nodeSeq += 1
        key = self.fieldFor(tokens)
        stat = self.fieldStats[key]
        isSeries = isinstance(value, list) and all(not isinstance(v, (dict, list)) for v in value)
        if isinstance(value, dict):
            kind, size = 'object', len(value)
        elif isinstance(value, list):
            kind, size = ('series' if isSeries else 'array'), len(value)
        else:
            kind, size = valueKind(value), 0
        self.append('nodeFact', {'nodeId': nodeId, 'parentId': parentId,
            'memberName': memberName, 'sourceIndex': sourceIndex, 'nodeKind': kind,
            'childCount': size, 'fieldKey': key})
        # Actual source runs/tests are indexed even if their optional fields are absent.
        path = actualPath
        docPrefix = path[:1] if path and isinstance(path[0], int) else ()
        rel = path[len(docPrefix):]
        documentIndex = docPrefix[0] if docPrefix else 0
        if len(rel) >= 2 and rel[0] == 'ModsRuns' and isinstance(rel[1], int):
            runIndex = rel[1]
            runKey = contentKey([self.mleSha, documentIndex, runIndex])
            if len(rel) == 2 and isinstance(value, dict):
                tests = value.get('Tests')
                self.append('runFact', {'documentIndex': documentIndex, 'runIndex': runIndex,
                    'runKey': runKey, 'nodeId': nodeId, 'hasTests': isinstance(tests, list),
                    'testCount': len(tests) if isinstance(tests, list) else 0})
                self.profile['runs'] += 1
            elif len(rel) == 4 and rel[2] == 'Tests' and isinstance(rel[3], int):
                self.append('testItemFact', {'documentIndex': documentIndex,
                    'runIndex': runIndex, 'testIndex': rel[3], 'runKey': runKey,
                    'testKey': contentKey([runKey, rel[3]]), 'nodeId': nodeId})
                self.profile['tests'] += 1
        if kind == 'object':
            for pos, (name, child) in enumerate(value.items()):
                self.walk(child, nodeId, name, pos, (*tokens, name), (*actualPath, name))
        elif kind == 'array':
            for pos, child in enumerate(value):
                self.walk(child, nodeId, '', pos, (*tokens, None), (*actualPath, pos))
        elif kind == 'series':
            self.profile['series'] += 1
            self.profile['arraySlots'] += size
            stat['seriesCount'] += 1
            stat['arraySlots'] += size
            stat['maxArrayLength'] = max(stat['maxArrayLength'], size)
            groups = {}
            for pos, child in enumerate(value):
                childKind = valueKind(child)
                if child is None:
                    self.profile['nullSlots'] += 1
                    stat['nullSlots'] += 1
                    continue
                self.profile['nonNullValues'] += 1
                stat['valueKinds'][childKind] = stat['valueKinds'].get(childKind, 0) + 1
                if isinstance(child, (int, float)) and not isinstance(child, bool) and child == 0:
                    self.profile['zeroValues'] += 1
                    stat['zeroValues'] += 1
                indices, values = groups.setdefault(childKind, ([], []))
                indices.append(pos)
                values.append(str(child) if childKind == 'bigInt' else child)
            if size and not groups:
                self.profile['allNullSeries'] += 1
            for childKind, (indices, values) in groups.items():
                self.append('series' + childKind[0].upper() + childKind[1:] + 'Fact',
                    {'nodeId': nodeId, 'sourceIndices': indices, 'values': values})
        else:
            self.profile['scalars'] += 1
            stat['scalarCount'] += 1
            stat['valueKinds'][kind] = stat['valueKinds'].get(kind, 0) + 1
            if kind != 'null':
                self.append('scalar' + kind[0].upper() + kind[1:] + 'Fact',
                    {'nodeId': nodeId, 'value': str(value) if kind == 'bigInt' else value})
        return nodeId

    def close(self):
        import pyarrow.parquet as pq
        for name in self.schemas:
            self.flush(name)
            if name in self.writers:
                self.writers[name].close()
            else:
                pq.write_table(self.pa.Table.from_pylist([], schema=self.schemas[name]),
                    self.directory / (name + '.parquet'), compression='zstd')
        self.writers.clear()

    def abort(self):
        for writer in self.writers.values():
            with contextlib.suppress(Exception):
                writer.close()
        self.writers.clear()


def restoreFacts(directory):
    """Read all published columnar values back, preserving scalar types and sparse positions."""
    import pyarrow.parquet as pq
    directory = Path(directory)
    rows = pq.read_table(directory / 'nodeFact.parquet').to_pylist()
    nodes = {}
    for row in rows:
        kind = row['nodeKind']
        nodes[row['nodeId']] = {} if kind == 'object' else (
            [None] * row['childCount'] if kind in ('array', 'series') else None)
    for kind in ['Int', 'Float', 'Bool', 'Text', 'BigInt']:
        for row in pq.read_table(directory / ('scalar' + kind + 'Fact.parquet')).to_pylist():
            nodes[row['nodeId']] = int(row['value']) if kind == 'BigInt' else row['value']
        for row in pq.read_table(directory / ('series' + kind + 'Fact.parquet')).to_pylist():
            for index, value in zip(row['sourceIndices'], row['values'], strict=True):
                nodes[row['nodeId']][index] = int(value) if kind == 'BigInt' else value
    for row in rows:
        if row['parentId'] == -1:
            continue
        parent = nodes[row['parentId']]
        if isinstance(parent, dict):
            parent[row['memberName']] = nodes[row['nodeId']]
        else:
            parent[row['sourceIndex']] = nodes[row['nodeId']]
    return nodes[0]


def prepareRollups(db):
    metrics = ['arraySlots','nullSlots','nonNullValues','zeroValues','allNullSeries',
               'series','runs','tests','documents','outputBytes','decodedJsonBytes']
    existing = db.execute("SELECT 1 FROM sqlite_master WHERE name='mleRollup'").fetchone()
    counterNames = ['mleUnique','mleUniqueComplete','mleUniqueFailed','sourceMleBytes',*metrics]
    db.execute('CREATE TABLE IF NOT EXISTS mleRollup(id INTEGER PRIMARY KEY CHECK(id=1),'+
               ','.join(name+' INTEGER NOT NULL DEFAULT 0' for name in counterNames)+')')
    db.execute('INSERT OR IGNORE INTO mleRollup(id) VALUES(1)')
    db.execute('CREATE TABLE IF NOT EXISTS packageRollup(packageUid TEXT PRIMARY KEY,mleRefs INTEGER,mleDone INTEGER,mleFailed INTEGER,attachments INTEGER,attachmentBytes INTEGER)')
    db.execute('CREATE TABLE IF NOT EXISTS versionRollup(mleVersion TEXT,reportVersion TEXT,mlaVersion TEXT,documents INTEGER,PRIMARY KEY(mleVersion,reportVersion,mlaVersion))')
    db.execute('CREATE INDEX IF NOT EXISTS idx_mleContent_status ON mleContent(status)')
    db.execute('CREATE INDEX IF NOT EXISTS idx_sourceFile_package_sha ON sourceFile(packageUid,sha256)')
    def amount(prefix, name):
        if name == 'mleUnique':return '1'
        if name == 'mleUniqueComplete':return "("+prefix+".status='complete')"
        if name == 'mleUniqueFailed':return "("+prefix+".status='failed')"
        if name == 'sourceMleBytes':return prefix+'.sourceBytes'
        return "CASE WHEN "+prefix+".status='complete' THEN COALESCE(json_extract("+prefix+".stats,'$."+name+"'),0) ELSE 0 END"
    for event, prefixes in [('INSERT', [('NEW',1)]),('DELETE',[('OLD',-1)]),('UPDATE',[('OLD',-1),('NEW',1)])]:
        clauses=[]
        for prefix,sign in prefixes:
            clauses.append('UPDATE mleRollup SET '+','.join(n+'='+n+('+' if sign==1 else '-')+'('+amount(prefix,n)+')' for n in counterNames)+' WHERE id=1;')
            clauses.append("INSERT INTO versionRollup SELECT COALESCE(json_extract(value,'$.mleVersion'),''),COALESCE(CAST(json_extract(value,'$.reportVersion') AS TEXT),''),COALESCE(json_extract(value,'$.mlaVersion'),''),"+str(sign)+"*COUNT(*) FROM json_each("+prefix+".stats,'$.versions') WHERE "+prefix+".status='complete' GROUP BY 1,2,3 ON CONFLICT(mleVersion,reportVersion,mlaVersion) DO UPDATE SET documents=documents+excluded.documents;")
        if event == 'UPDATE':
            clauses.append("UPDATE packageRollup SET mleDone=mleDone+((NEW.status='complete')-(OLD.status='complete'))*(SELECT COUNT(*) FROM sourceFile s WHERE s.packageUid=packageRollup.packageUid AND s.sha256=NEW.sha256 AND s.isMle=1),mleFailed=mleFailed+((NEW.status='failed')-(OLD.status='failed'))*(SELECT COUNT(*) FROM sourceFile s WHERE s.packageUid=packageRollup.packageUid AND s.sha256=NEW.sha256 AND s.isMle=1) WHERE packageUid IN (SELECT packageUid FROM sourceFile WHERE sha256=NEW.sha256 AND isMle=1);")
        db.execute('CREATE TRIGGER IF NOT EXISTS mleRollup'+event+' AFTER '+event+' ON mleContent BEGIN '+' '.join(clauses)+' END')
    for event,prefix,sign in [('INSERT','NEW',1),('DELETE','OLD',-1)]:
        ref=prefix+'.isMle'
        done=ref+"*COALESCE((SELECT status='complete' FROM mleContent WHERE sha256="+prefix+'.sha256),0)'
        failed=ref+"*COALESCE((SELECT status='failed' FROM mleContent WHERE sha256="+prefix+'.sha256),0)'
        attach='('+prefix+'.isMle=0 AND '+prefix+'.isArchive=0)'
        values=[ref,done,failed,attach,attach+'*'+prefix+'.sourceBytes']
        columns=['mleRefs','mleDone','mleFailed','attachments','attachmentBytes']
        sql='INSERT INTO packageRollup VALUES('+prefix+'.packageUid,'+','.join(str(sign)+'*('+v+')' for v in values)+') ON CONFLICT(packageUid) DO UPDATE SET '+','.join(n+'='+n+'+excluded.'+n for n in columns)+';'
        db.execute('CREATE TRIGGER IF NOT EXISTS packageRollup'+event+' AFTER '+event+' ON sourceFile BEGIN '+sql+' END')
    if not existing:
        sums=['COUNT(*)',"COALESCE(SUM(status='complete'),0)","COALESCE(SUM(status='failed'),0)",'COALESCE(SUM(sourceBytes),0)']
        sums.extend("COALESCE(SUM(CASE WHEN status='complete' THEN COALESCE(json_extract(stats,'$."+n+"'),0) ELSE 0 END),0)" for n in metrics)
        values=db.execute('SELECT '+','.join(sums)+' FROM mleContent').fetchone()
        db.execute('UPDATE mleRollup SET '+','.join(n+'=?' for n in counterNames)+' WHERE id=1',tuple(values))
        db.execute("INSERT INTO packageRollup SELECT s.packageUid,SUM(s.isMle),SUM(CASE WHEN s.isMle=1 AND m.status='complete' THEN 1 ELSE 0 END),SUM(CASE WHEN s.isMle=1 AND m.status='failed' THEN 1 ELSE 0 END),SUM(s.isMle=0 AND s.isArchive=0),SUM(CASE WHEN s.isMle=0 AND s.isArchive=0 THEN s.sourceBytes ELSE 0 END) FROM sourceFile s LEFT JOIN mleContent m ON s.sha256=m.sha256 GROUP BY s.packageUid")
        db.execute("INSERT INTO versionRollup SELECT COALESCE(json_extract(v.value,'$.mleVersion'),''),COALESCE(CAST(json_extract(v.value,'$.reportVersion') AS TEXT),''),COALESCE(json_extract(v.value,'$.mlaVersion'),''),COUNT(*) FROM mleContent m,json_each(m.stats,'$.versions') v WHERE m.status='complete' GROUP BY 1,2,3")
    db.commit()


class MleEtl:
    def __init__(self, runtime, output, plan):
        self.runtime, self.output, self.plan = runtime, output, plan
        self.runtime.mkdir(parents=True, exist_ok=True)
        self.output.mkdir(parents=True, exist_ok=True)
        self.spool = self.runtime / 'spool'
        self.spool.mkdir(exist_ok=True)
        self.tempRoot = self.runtime / 'temporary'
        self.tempRoot.mkdir(exist_ok=True)
        self.db = sqlite3.connect(runtime / 'queue.sqlite', timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS packageJob(
              sourcePath TEXT PRIMARY KEY, packageUid TEXT, sourceSha256 TEXT,
              status TEXT NOT NULL, inventoryComplete INTEGER NOT NULL DEFAULT 0,
              stats TEXT, error TEXT, updatedAt TEXT);
            CREATE TABLE IF NOT EXISTS sourceFile(
              fileUid TEXT PRIMARY KEY, packageUid TEXT NOT NULL, memberChain TEXT NOT NULL,
              name TEXT NOT NULL, category TEXT NOT NULL, sourceBytes INTEGER NOT NULL,
              compressedBytes INTEGER NOT NULL, sha256 TEXT, isMle INTEGER NOT NULL,
              isArchive INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS idx_sourceFile_package ON sourceFile(packageUid);
            CREATE INDEX IF NOT EXISTS idx_sourceFile_sha ON sourceFile(sha256);
            CREATE TABLE IF NOT EXISTS mleContent(
              sha256 TEXT PRIMARY KEY, sourceBytes INTEGER NOT NULL, status TEXT NOT NULL,
              stats TEXT, error TEXT, attempts INTEGER NOT NULL DEFAULT 0, updatedAt TEXT);
            CREATE TABLE IF NOT EXISTS event(
              id INTEGER PRIMARY KEY, createdAt TEXT, packageUid TEXT, stage TEXT, message TEXT);
        ''')
        for item in plan['packages']:
            self.db.execute('INSERT OR IGNORE INTO packageJob(sourcePath,status,updatedAt) VALUES(?,?,?)',
                (item['sourcePath'], 'pending', nowIso()))
        self.db.commit()
        prepareRollups(self.db)
        previous = readJson(runtime / 'progress.json', {})
        self.started = time.monotonic()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.decodeReserveBytes = 0
        self.lastDecodeSpaceCheck = 0.0
        self.state = {'connected': True, 'schemaVersion': SCHEMA_VERSION,
            'date': '2026-11-01', 'scope': '11月1日 · 全量ZIP · 串行', 'planRevision': plan.get('revision'),
            'backend': 'SQLite任务队列 + Parquet结构化事实',
            'outputRoot': str(output), 'runtime': str(runtime),
            'startedAt': previous.get('startedAt', nowIso()), 'sessionStartedAt': nowIso(),
            'pid': os.getpid(), 'status': 'running', 'stage': 'starting',
            'currentPackage': '', 'currentMle': '', 'sessionInputBytes': 0,
            'sessionDecodeSec': 0, 'sessionValues': 0, 'sessionMleCompleted': 0,
            'inventoryBytesRead': 0, 'packages': [], 'errors': [],
            'note': '物理MLE内容去重不等于业务测试去重；不修改生产MySQL/ClickHouse和源ZIP',
            'toolVersion': subprocess.run([str(MLA_BIN), '-v'], capture_output=True, text=True, timeout=10).stdout.strip()}
        self.refreshTotals()

    def setStage(self, stage, **patch):
        with self.lock:
            if stage != self.state.get('stage'):
                self.state['stageStartedAt'] = nowIso()
            self.state.update(stage=stage, **patch)

    def logEvent(self, packageUid, stage, message):
        self.db.execute('INSERT INTO event(createdAt,packageUid,stage,message) VALUES(?,?,?,?)',
                        (nowIso(), packageUid, stage, message[:3000]))
        self.db.commit()
        print(nowIso(), stage, message, flush=True)

    def checkDecodeSpace(self, extraBytes=0, force=False):
        if not self.decodeReserveBytes:
            return
        now=time.monotonic()
        if not force and now-self.lastDecodeSpaceCheck<2:
            return
        self.lastDecodeSpaceCheck=now
        free=min(shutil.disk_usage(self.runtime).free,shutil.disk_usage(self.output).free)
        if free<self.decodeReserveBytes+extraBytes:
            raise DecodeSpaceWait('Decode-only data disk reserve reached')

    def inventoryRead(self, amount):
        self.checkDecodeSpace()
        with self.lock:
            self.state['inventoryBytesRead'] += amount
        self.packageExpanded += amount
        if self.packageExpanded > MAX_PACKAGE_EXPANSION:
            raise ValueError('package expansion limit exceeded: ' + str(MAX_PACKAGE_EXPANSION))

    def refreshTotals(self):
        jobs = {r['sourcePath']: dict(r) for r in self.db.execute(
            "SELECT p.*,COALESCE(r.mleRefs,0) mleRefs,COALESCE(r.mleDone,0) mleDone,"
            "COALESCE(r.mleFailed,0) mleFailed FROM packageJob p "
            "LEFT JOIN packageRollup r ON p.packageUid=r.packageUid")}
        packages = []
        for item in self.plan['packages']:
            result = {**item, **jobs[item['sourcePath']]}
            result['name'] = Path(item['sourcePath']).name
            result['stats'] = json.loads(result.get('stats') or '{}')
            packages.append(result)
        totals = {'zipTotal': len(packages),
            'zipComplete': sum(p['status'] in ('complete','noMle','emptyZip') for p in packages),
            'zipEmpty': sum(p['status'] == 'emptyZip' for p in packages),
            'zipNoMle': sum(p['status'] == 'noMle' for p in packages),
            'zipFailed': sum(p['status'] in ('failed','partial') for p in packages),
            'zipInventoryComplete': sum(bool(p['inventoryComplete']) for p in packages),
            'mleRefs': sum(p['mleRefs'] for p in packages),
            'mleRefsComplete': sum(p['mleDone'] for p in packages),
            'mleRefsFailed': sum(p['mleFailed'] for p in packages)}
        rollup = dict(self.db.execute('SELECT * FROM mleRollup WHERE id=1').fetchone())
        rollup.pop('id')
        totals.update(rollup)
        attachmentCounts = self.db.execute(
            'SELECT COALESCE(SUM(attachments),0),COALESCE(SUM(attachmentBytes),0) FROM packageRollup').fetchone()
        totals['indexedAttachments'], totals['indexedAttachmentBytes'] = attachmentCounts
        versions = [dict(r) for r in self.db.execute('SELECT * FROM versionRollup WHERE documents>0')]
        with self.lock:
            self.state.update(packages=packages, totals=totals, versions=versions)
            self.state['errors'] = [dict(r) for r in self.db.execute(
                "SELECT sha256,error FROM mleContent WHERE status='failed' LIMIT 20")]

    def heartbeat(self):
        while not self.stop.is_set():
            self.writeProgress()
            self.stop.wait(2)

    def writeProgress(self):
        with self.lock:
            state = json.loads(jsonText(self.state))
        elapsed = max(time.monotonic() - self.started, .001)
        state.update(updatedAt=nowIso(), sessionElapsedSec=round(elapsed, 2),
            decodeMBps=round(state['sessionInputBytes'] / 1e6 / max(state['sessionDecodeSec'], .001), 3),
            effectiveMBps=round(state['sessionInputBytes'] / 1e6 / elapsed, 3),
            valuesPerSec=round(state['sessionValues'] / elapsed, 1),
            mlePerMinute=round(state['sessionMleCompleted'] * 60 / elapsed, 2))
        atomicJson(self.runtime / 'progress.json', state)

    def safeName(self, name):
        if '\x00' in name:
            raise ValueError('NUL archive path')
        norm = name.replace('\\', '/')
        path = PurePosixPath(norm)
        if path.is_absolute() or '..' in path.parts or re.match(r'^[A-Za-z]:', norm):
            raise ValueError('unsafe archive path: ' + name[:120])
        return norm

    def archiveKind(self, name, head):
        lower = name.lower()
        if not head:
            return None
        if head.startswith((b'PK\x03\x04', b'PK\x05\x06', b'PK\x07\x08')):
            return 'zip'
        if head.startswith(b'7z\xbc\xaf\x27\x1c') or head.startswith(b'Rar!\x1a\x07'):
            return 'seven'
        # Magic takes priority: real samples contain .tar.xz with Zstandard content.
        if head.startswith(b'\x28\xb5\x2f\xfd'):
            return 'zstd'
        if head.startswith(b'\x1f\x8b'):
            return 'gzip'
        if head.startswith(b'\xfd7zXZ\x00'):
            return 'xz'
        if head.startswith(b'BZh'):
            return 'bz2'
        if (len(head) >= 262 and head[257:262] == b'ustar') or lower.endswith('.tar'):
            return 'tar'
        if lower.endswith(('.zip', '.7z', '.rar', '.cab')):
            return 'seven'
        return None

    def category(self, name):
        suffix = Path(name.lower()).suffix
        if suffix == '.mle':
            return 'mle'
        if suffix in ('.log', '.out', '.err'):
            return 'log'
        if suffix in ('.txt', '.csv', '.xml', '.json', '.html'):
            return suffix[1:]
        if suffix in ('.cfg', '.ini', '.conf', '.yaml', '.yml'):
            return 'config'
        if suffix in ('.py', '.sh', '.js', '.bat', '.ps1'):
            return 'script'
        return 'other'

    def consumeMember(self, stream, name, ordinal, chain, packageUid, size, compressed, depth):
        name = self.safeName(name)
        if size > MAX_MEMBER_BYTES:
            raise ValueError('member size limit: ' + name)
        nextChain = [*chain, {'name': name, 'ordinal': ordinal}]
        fileUid = contentKey([packageUid, nextChain])
        # Read the complete stream to check CRC and hash even non-MLE leaves.
        head = stream.read(512)
        self.inventoryRead(len(head))
        kind = self.archiveKind(name, head)
        isMle = name.lower().endswith('.mle') and not kind
        keep = bool(kind or isMle)
        temp = self.tempRoot / (uuid.uuid4().hex + ('.mle' if isMle else '.bin'))
        h = hashlib.sha256()
        count = len(head)
        h.update(head)
        target = temp.open('wb') if keep else contextlib.nullcontext(None)
        with target as handle:
            if handle:
                handle.write(head)
            while chunk := stream.read(1024**2):
                count += len(chunk)
                self.inventoryRead(len(chunk))
                if count > MAX_MEMBER_BYTES:
                    raise ValueError('member expanded beyond limit: ' + name)
                h.update(chunk)
                if handle:
                    handle.write(chunk)
        if size >= 0 and count != size:
            raise ValueError('member size differs from directory: ' + name)
        digest = h.hexdigest()
        self.db.execute('INSERT OR IGNORE INTO sourceFile VALUES(?,?,?,?,?,?,?,?,?,?)',
            (fileUid, packageUid, jsonText(nextChain), name, 'archive' if kind else self.category(name),
             count, compressed, digest, int(isMle), int(bool(kind))))
        if isMle:
            destination = self.spool / (digest + '.mle')
            if destination.exists():
                temp.unlink()
            else:
                os.replace(temp, destination)
            self.db.execute('''INSERT OR IGNORE INTO mleContent
                (sha256,sourceBytes,status,updatedAt) VALUES(?,?,?,?)''',
                (digest, count, 'pending', nowIso()))
        elif kind:
            try:
                self.walkArchive(temp, kind, nextChain, packageUid, depth + 1)
            finally:
                temp.unlink(missing_ok=True)
        self.inventoryMembers += 1
        if self.inventoryMembers % 100 == 0:
            self.db.commit()
            self.refreshTotals()
        self.setStage('inventory', currentMember=name, inventoryMembers=self.inventoryMembers)

    def walkArchive(self, path, kind, chain, packageUid, depth):
        if depth > MAX_DEPTH:
            raise ValueError('archive nesting limit exceeded')
        if kind == 'zip':
            with zipfile.ZipFile(path) as archive:
                for ordinal, info in enumerate(archive.infolist()):
                    if info.is_dir():
                        continue
                    if info.flag_bits & 1:
                        raise ValueError('encrypted ZIP member: ' + info.filename)
                    with archive.open(info) as stream:
                        self.consumeMember(stream, info.filename, ordinal, chain, packageUid,
                                           info.file_size, info.compress_size, depth)
        elif kind == 'tar':
            with tarfile.open(path, 'r:*') as archive:
                for ordinal, info in enumerate(archive):
                    if info.isdir():
                        continue
                    if info.issym() or info.islnk():
                        # A TAR link is a reference, not a missing file to follow on this host.
                        name = self.safeName(info.name)
                        nextChain = [*chain, {'name': name, 'ordinal': ordinal,
                            'linkKind': 'symbolic' if info.issym() else 'hard',
                            'linkTarget': info.linkname}]
                        self.db.execute('INSERT OR IGNORE INTO sourceFile VALUES(?,?,?,?,?,?,?,?,?,?)',
                            (contentKey([packageUid, nextChain]), packageUid, jsonText(nextChain),
                             name, 'archiveLink', 0, 0, None, 0, 0))
                        continue
                    if not info.isfile():
                        raise ValueError('unsupported TAR special member: ' + info.name)
                    with archive.extractfile(info) as stream:
                        self.consumeMember(stream, info.name, ordinal, chain, packageUid,
                                           info.size, -1, depth)
        elif kind in ('gzip', 'xz', 'bz2', 'zstd'):
            if kind == 'zstd':
                import pyarrow as pa
                opener = lambda path, mode: pa.input_stream(str(path), compression='zstd')
            else:
                opener = {'gzip': gzip.open, 'xz': lzma.open, 'bz2': bz2.open}[kind]
            name = chain[-1]['name'] if chain else Path(path).name
            childName = re.sub(r'\.(gz|xz|bz2)$', '', name, flags=re.I)
            with opener(path, 'rb') as stream:
                self.consumeMember(stream, childName, 0, chain, packageUid, -1, -1, depth)
        elif kind == 'seven':
            listing = subprocess.run(['7z', 'l', '-slt', '--', str(path)],
                capture_output=True, text=True, timeout=60, check=True).stdout
            if '\n----------\n' not in listing:
                raise ValueError('Cannot read nested 7z member directory')
            entries = listing.split('\n----------\n', 1)[1].strip().split('\n\n')
            names = set()
            for ordinal, entry in enumerate(entries):
                info = dict(line.split(' = ', 1) for line in entry.splitlines() if ' = ' in line)
                if info.get('Folder') == '+':
                    continue
                name = self.safeName(info['Path'])
                if name in names:
                    raise ValueError('7z duplicate name cannot be read unambiguously: ' + name)
                names.add(name)
                if info.get('Symbolic Link') or info.get('Hard Link'):
                    raise ValueError('7z link member: ' + name)
                size = int(info.get('Size', '-1'))
                if size > MAX_MEMBER_BYTES:
                    raise ValueError('7z member size limit: ' + name)
                with tempfile.TemporaryFile(dir=self.tempRoot) as target:
                    result = subprocess.run(['7z', 'x', '-so', '-spd', '--', str(path), name],
                        stdout=target, stderr=subprocess.PIPE, timeout=240,
                        preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_FSIZE,
                            (MAX_MEMBER_BYTES, MAX_MEMBER_BYTES)))
                    if result.returncode:
                        raise ValueError('7z member failed: ' + name + ' ' + result.stderr[:200].decode(errors='replace'))
                    target.seek(0)
                    self.consumeMember(target, name, ordinal, chain, packageUid, size,
                        int(info.get('Packed Size') or '-1'), depth)
        else:
            raise ValueError('unsupported nested archive format: ' + kind + ' ' + jsonText(chain))

    def inventoryPackage(self, item, row):
        path = Path(item['sourcePath'])
        before = path.stat()
        if before.st_size != item['sourceBytes'] or before.st_mtime_ns != item['sourceMtimeNs']:
            raise RuntimeError('Source changed since sample plan; review it before replacing the plan')
        self.setStage('sourceHash', currentPackage=path.name, currentMle='')
        digest = fileHash(path)
        uid = contentKey([path.name, digest])
        self.db.execute('DELETE FROM sourceFile WHERE packageUid=?', (uid,))
        self.db.execute('''UPDATE packageJob SET packageUid=?,sourceSha256=?,status=?,
            error=NULL,updatedAt=? WHERE sourcePath=?''',
            (uid, digest, 'inventory', nowIso(), str(path)))
        self.db.commit()
        self.packageExpanded = 0
        self.inventoryMembers = 0
        started = time.monotonic()
        self.setStage('inventory', currentPackage=path.name)
        self.walkArchive(path, 'zip', [], uid, 0)
        self.db.commit()
        after = path.stat()
        if before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
            raise RuntimeError('Source changed during inventory')
        with zipfile.ZipFile(path) as outer:
            sourceZipEmpty = not any(not i.is_dir() for i in outer.infolist())
        stats = {'sourceZipEmpty': sourceZipEmpty, 'inventorySec': round(time.monotonic() - started, 3),
                 'expandedBytesRead': self.packageExpanded, 'inventoryMembers': self.inventoryMembers}
        self.db.execute('''UPDATE packageJob SET inventoryComplete=1,status='decoding',
            stats=?,updatedAt=? WHERE sourcePath=?''', (jsonText(stats), nowIso(), str(path)))
        self.db.commit()
        self.logEvent(uid, 'inventoryComplete', path.name + ' ' + jsonText(stats))
        self.refreshTotals()
        return uid

    def decodeLimit(self):
        resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_JSON_BYTES, MAX_JSON_BYTES))

    def processMle(self, row, packageUid, logical):
        digest = row['sha256']
        final = self.output / 'content' / digest
        manifest = readJson(final / 'manifest.json', {})
        cacheValid = manifest.get('validated') and manifest.get('schemaVersion') == SCHEMA_VERSION
        cacheValid = cacheValid and manifest.get('parquetHashes') and all(
            (final / name).is_file() and fileHash(final / name) == expected
            for name, expected in manifest.get('parquetHashes', {}).items())
        if cacheValid:
            assertDecoderCompleteness(manifest.get('stats', {}).get('decoderDiagnostics', ''))
            self.db.execute('UPDATE mleContent SET status=?,stats=?,error=NULL,updatedAt=? WHERE sha256=?',
                ('complete', jsonText(manifest['stats']), nowIso(), digest))
            self.db.commit()
            return
        self.checkDecodeSpace(row['sourceBytes'] + MAX_JSON_BYTES, force=True)
        if final.exists():
            quarantine = self.output / 'quarantine'
            quarantine.mkdir(exist_ok=True)
            final.rename(quarantine / (digest + '-' + uuid.uuid4().hex))
        self.db.execute('''UPDATE mleContent SET status='running',error=NULL,
            attempts=attempts+1,updatedAt=? WHERE sha256=?''', (nowIso(), digest))
        self.db.commit()
        self.setStage('decode', currentMle=logical, currentMleBytes=row['sourceBytes'])
        started = time.monotonic()
        try:
            with tempfile.TemporaryDirectory(prefix='mle_', dir=self.tempRoot) as workName:
                work = Path(workName)
                source = work / 'input.mle'
                shutil.copyfile(self.spool / (digest + '.mle'), source)
                decoded = work / 'decoded.json'
                with decoded.open('wb') as stdout, (work / 'decode.stderr').open('wb') as stderr:
                    result = subprocess.run([str(MLA_BIN), '-r', 'json2', '-stdout', str(source)],
                        stdout=stdout, stderr=stderr, timeout=900, check=False,
                        preexec_fn=self.decodeLimit)
                decodeSec = time.monotonic() - started
                if result.returncode:
                    failureDir = self.runtime / 'diagnostics'
                    failureDir.mkdir(exist_ok=True)
                    failedVersions = []
                    try:
                        partial = json.loads(decoded.read_bytes())
                        partialDocs = partial if isinstance(partial, list) else [partial]
                        failedVersions = [dict(reportVersion=d.get('ReportVersion'),
                            mleVersion=d.get('SystemInfo', {}).get('MleVersion'),
                            mlaVersion=d.get('SystemInfo', {}).get('MlaVersion'))
                            for d in partialDocs if isinstance(d, dict)]
                        del partial
                    except (ValueError, OSError):
                        pass
                    for debugFile in [work / 'decode.stderr', *work.glob('*.debug')]:
                        if debugFile.is_file():
                            with debugFile.open('rb') as src, gzip.open(
                                    failureDir / (digest + '.' + debugFile.name + '.gz'), 'wb') as dst:
                                shutil.copyfileobj(src, dst)
                    self.db.execute('UPDATE mleContent SET stats=? WHERE sha256=?',
                        (jsonText({'failedVersions': failedVersions,
                            'diagnosticRoot': str(failureDir)}), digest))
                    self.db.commit()
                    message = (work / 'decode.stderr').read_bytes()[:1800].decode('utf-8', 'replace')
                    raise RuntimeError('MLA exit ' + str(result.returncode) + ': ' + message)
                diagnostics = (work / 'decode.stderr').read_bytes()[:64000].decode('utf-8', 'replace')
                for debugFile in work.glob('*.debug'):
                    with debugFile.open(errors='replace') as debug:
                        for line in debug:
                            if re.search(r'unknown versioned type|greater than the version handled|'
                                r'unsupported mle version|no versioning information found|'
                                r'please upgrade|serious issue on the logging side', line, re.I) or DECODER_COMPLETENESS_DIAGNOSTIC.search(line):
                                diagnostics += '\n' + line[:2000]
                if DECODER_COMPLETENESS_DIAGNOSTIC.search(diagnostics):
                    failureDir = self.runtime / 'diagnostics'
                    failureDir.mkdir(exist_ok=True)
                    for debugFile in [work / 'decode.stderr', *work.glob('*.debug')]:
                        if debugFile.is_file():
                            with debugFile.open('rb') as src, gzip.open(
                                    failureDir / (digest + '.' + debugFile.name + '.gz'), 'wb') as dst:
                                shutil.copyfileobj(src, dst)
                    assertDecoderCompleteness(diagnostics)
                incompatible = re.search(r'unsupported mle version|unknown versioned type|'
                    r'greater than the version handled|please upgrade|version mismatch|'
                    r'no versioning information found|serious issue on the logging side', diagnostics, re.I)
                if incompatible:
                    raise RuntimeError('MLA compatibility diagnostic despite exit 0: ' + diagnostics[:3000])
                with decoded.open() as handle:
                    document = json.load(handle, object_pairs_hook=noDuplicateKeys)
                expected = canonicalHash(document)
                self.setStage('transform', currentMle=logical)
                staging = work / 'facts'
                facts = ParquetFacts(staging, digest)
                try:
                    facts.walk(document)
                    facts.close()
                except BaseException:
                    facts.abort()
                    raise
                self.setStage('validate', currentMle=logical)
                restored = restoreFacts(staging)
                if canonicalHash(restored) != expected:
                    raise ValueError('Parquet round-trip differs from decoded JSON')
                del restored
                import pyarrow.parquet as pq
                for table, expectedRows in facts.counts.items():
                    actual = pq.read_metadata(staging / (table + '.parquet')).num_rows
                    if actual != expectedRows:
                        raise ValueError('Parquet row count differs: ' + table)
                stats = dict(facts.profile)
                stats.update(documents=len(document) if isinstance(document, list) else 1,
                    decodedJsonBytes=decoded.stat().st_size, sourceMleBytes=row['sourceBytes'],
                    decodeSec=round(decodeSec, 6), totalSec=round(time.monotonic() - started, 6),
                    fieldCount=len(facts.fields), nodeCount=facts.nodeSeq,
                    tableRows=dict(facts.counts))
                docs = document if isinstance(document, list) else [document]
                stats['versions'] = [dict(reportVersion=d.get('ReportVersion'),
                    mleVersion=d.get('SystemInfo', {}).get('MleVersion'),
                    mlaVersion=d.get('SystemInfo', {}).get('MlaVersion'),
                    modsVersion=d.get('SystemInfo', {}).get('ModsVersion'))
                    for d in docs if isinstance(d, dict)]
                stats['decoderDiagnostics'] = diagnostics[:12000]
                stats['outputBytes'] = sum(p.stat().st_size for p in staging.glob('*.parquet'))
                atomicJson(staging / 'fieldProfile.json', list(facts.fieldStats.values()))
                manifest = {'schemaVersion': SCHEMA_VERSION, 'validated': True,
                    'mleSha256': digest, 'canonicalJsonSha256': expected, 'createdAt': nowIso(),
                    'decoderSha256': fileHash(MLA_BIN), 'decoderVersion': self.state['toolVersion'],
                    'validation': 'full Parquet read-back and type-sensitive canonical JSON hash',
                    'stats': stats, 'parquetHashes': {p.name: fileHash(p) for p in staging.glob('*.parquet')}}
                atomicJson(staging / 'manifest.json', manifest)
                self.setStage('publish', currentMle=logical)
                final.parent.mkdir(parents=True, exist_ok=True)
                if final.exists():
                    raise RuntimeError('Refusing to replace existing unvalidated output: ' + str(final))
                os.replace(staging, final)
                self.db.execute('UPDATE mleContent SET status=?,stats=?,error=NULL,updatedAt=? WHERE sha256=?',
                    ('complete', jsonText(stats), nowIso(), digest))
                self.db.commit()
                with self.lock:
                    self.state['sessionInputBytes'] += row['sourceBytes']
                    self.state['sessionDecodeSec'] += decodeSec
                    self.state['sessionValues'] += stats.get('nonNullValues', 0)
                    self.state['sessionMleCompleted'] += 1
                print(nowIso(), 'mleComplete', digest[:12], logical, jsonText(stats), flush=True)
        except Exception as exc:
            message = str(exc)[:3000]
            self.db.execute('UPDATE mleContent SET status=?,error=?,updatedAt=? WHERE sha256=?',
                ('failed', message, nowIso(), digest))
            self.db.commit()
            self.logEvent(packageUid, 'mleFailed', logical + ': ' + message)
            if isinstance(exc, DecoderCompletenessReview):
                raise
        finally:
            self.refreshTotals()

    def run(self, decodeOnly=False, minimumFreeBytes=0):
        os.nice(10)
        self.decodeReserveBytes=minimumFreeBytes
        if decodeOnly:
            self.setStage('queued',mode='decodeOnly')
            self.writeProgress()
        # This mode leaves previously verified artifacts untouched. The final
        # loader verifies the selected artifact again at the point of use.
        completed=[] if decodeOnly else self.db.execute("SELECT sha256 FROM mleContent WHERE status='complete'").fetchall()
        for row in completed:
            folder = self.output / 'content' / row['sha256']
            manifest = readJson(folder / 'manifest.json', {})
            valid = manifest.get('validated') and manifest.get('parquetHashes')
            if valid:
                valid = all((folder / name).is_file() and fileHash(folder / name) == digest
                            for name, digest in manifest['parquetHashes'].items())
            if not valid:
                self.db.execute("UPDATE mleContent SET status='pending',error='checkpoint missing or changed' WHERE sha256=?", (row['sha256'],))
                self.db.execute("UPDATE packageJob SET status='pending' WHERE packageUid IN (SELECT packageUid FROM sourceFile WHERE sha256=?)", (row['sha256'],))
        self.db.commit()
        heartbeat = threading.Thread(target=self.heartbeat, daemon=True)
        heartbeat.start()
        try:
            for item in self.plan['packages']:
                row = self.db.execute('SELECT * FROM packageJob WHERE sourcePath=?',
                                      (item['sourcePath'],)).fetchone()
                if row['status'] in ('complete', 'noMle', 'emptyZip'):
                    continue
                self.setStage('startingPackage', currentPackage=Path(item['sourcePath']).name,
                              currentMle='', currentMember='')
                try:
                    self.checkDecodeSpace(force=True)
                    uid = row['packageUid'] if row['inventoryComplete'] else self.inventoryPackage(item, row)
                    mles = self.db.execute('''SELECT m.*,MIN(s.memberChain) logical
                        FROM sourceFile s JOIN mleContent m ON s.sha256=m.sha256
                        WHERE s.packageUid=? AND s.isMle=1 GROUP BY m.sha256
                        ORDER BY MIN(s.rowid)''', (uid,)).fetchall()
                    for mle in mles:
                        if mle['status'] == 'complete':
                            continue
                        if decodeOnly and mle['status']=='failed' and re.search(
                            r'corrupt/missing data|BgLogger sample counts mismatched|unknown versioned type|unsupported mle version',
                            mle['error'] or '', re.I):
                            continue
                        self.processMle(mle, uid, mle['logical'])
                    failed = self.db.execute('''SELECT COUNT(*) FROM sourceFile s
                        JOIN mleContent m ON s.sha256=m.sha256
                        WHERE s.packageUid=? AND s.isMle=1 AND m.status!='complete' ''', (uid,)).fetchone()[0]
                    packageStats = json.loads(self.db.execute('SELECT stats FROM packageJob WHERE sourcePath=?', (item['sourcePath'],)).fetchone()[0] or '{}')
                    status = 'partial' if failed else ('complete' if mles else ('emptyZip' if packageStats.get('sourceZipEmpty') else 'noMle'))
                    self.db.execute('UPDATE packageJob SET status=?,error=?,updatedAt=? WHERE sourcePath=?',
                        (status, str(failed) + ' MLE references incomplete' if failed else None,
                         nowIso(), item['sourcePath']))
                    self.db.commit()
                    self.logEvent(uid, 'packageFinished', Path(item['sourcePath']).name + ' ' + status)
                except DecodeSpaceWait:
                    self.db.commit()
                    raise
                except Exception as exc:
                    self.db.execute('UPDATE packageJob SET status=?,error=?,updatedAt=? WHERE sourcePath=?',
                        ('failed', str(exc)[:3000], nowIso(), item['sourcePath']))
                    self.db.commit()
                    self.logEvent(row['packageUid'], 'packageFailed', item['sourcePath'] + ': ' + str(exc)[:2000])
                self.refreshTotals()
            self.refreshTotals()
            failed = self.state['totals']['zipFailed']
            self.setStage('finished', status='completedWithErrors' if failed else 'complete', currentMle='')
            return 2 if failed else 0
        except DecodeSpaceWait as exc:
            self.setStage('resourceWait',status='waitingForSpace',fatalError=str(exc))
            return 3
        except BaseException as exc:
            self.setStage('interrupted', status='interrupted', fatalError=str(exc)[:3000])
            raise
        finally:
            self.stop.set()
            heartbeat.join(timeout=3)
            self.writeProgress()
            self.db.close()


def runDecodeOnly():
    config=readJson(VERIFIED_RUNTIME/'clickhouse.json')
    if not config:
        raise SystemExit('Missing project configuration')
    runtime=Path(config['legacyRuntime'])
    output=Path(config['legacyOutput'])
    plan=readJson(VERIFIED_RUNTIME/'plan.json')
    if not plan.get('packages'):
        raise SystemExit('Missing verified source plan')
    plan={**plan,'outputRoot':str(output)}
    with (VERIFIED_RUNTIME/'verifiedWorker.lock').open('a') as verifiedLock, (runtime/'worker.lock').open('a') as decodeLock:
        try:
            fcntl.flock(verifiedLock,fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(decodeLock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('Another project parser owns the checkpoint')
        if (VERIFIED_RUNTIME/'enabled').is_file():
            raise SystemExit('Final loader must be paused before decode-only starts')
        return MleEtl(runtime,output,plan).run(
            decodeOnly=True,minimumFreeBytes=config.get('minimumFreeBytes',200*1024**3))


def selfTest():
    """Meaningful round-trip cases from observed MLE shapes and source-identity pitfalls."""
    values = [
        [{'ModsRuns': [{'RunId': 0, 'Tests': [{'Info': {'Name': 'a'},
             'Data': {'SensorData': [{'TimestampUs': [1, 3, 8], 'Voltage': [0, None, 1.5],
                'Empty': [], 'AllNull': [None, None], 'Dies': [{'Temperature': [None, 0]}]}]},
             'Results': {'Rc': 0}}]}, {'RunId': 0}]}, {'ModsRuns': []}],
        {'empty': {}, 'array': [], 'null': None, 'a/b': {'[]': [-0.0, 1, 1.0, True, '', 2**70, None]},
         'mixed': [None, {'x': 0}, ['z', None]], '': 'empty key'},
    ]
    with tempfile.TemporaryDirectory() as work:
        for index, value in enumerate(values):
            folder = Path(work) / str(index)
            facts = ParquetFacts(folder, contentKey(['fixture', index]))
            facts.walk(value)
            facts.close()
            restored = restoreFacts(folder)
            assert canonicalHash(value) == canonicalHash(restored), (value, restored)
            if index == 0:
                assert facts.counts['runFact'] == 2
                assert facts.counts['testItemFact'] == 1
                assert facts.profile['allNullSeries'] == 1
        assert contentKey(['hourA', 'sameSha']) != contentKey(['hourB', 'sameSha'])
        assert contentKey(['package', [{'name': 'same.mle', 'ordinal': 0}]]) != contentKey(
            ['package', [{'name': 'same.mle', 'ordinal': 1}]])
        try:
            json.loads('{"x":1,"x":2}', object_pairs_hook=noDuplicateKeys)
        except ValueError:
            pass
        else:
            raise AssertionError('duplicate JSON key was silently lost')
    print('selfTest passed: all documents, actual tests, sparse null/zero arrays, big integers, typed values, duplicate source identity')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('mode', choices=['plan', 'run', 'status', 'selfTest'])
    ap.add_argument('--runtime', type=Path, default=DEFAULT_RUNTIME)
    ap.add_argument('--output', type=Path, default=DEFAULT_OUTPUT)
    args = ap.parse_args()
    if args.mode == 'selfTest':
        selfTest()
        return 0
    if args.mode == 'status':
        print(json.dumps(readJson(args.runtime / 'progress.json', {}), ensure_ascii=False, indent=2))
        return 0
    args.runtime.mkdir(parents=True, exist_ok=True)
    if args.mode == 'plan':
        if (args.runtime / 'plan.json').exists():
            raise SystemExit('Existing plan retained; do not overwrite a running task scope')
        plan = createPlan(args.runtime, args.output)
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return 0
    plan = readJson(args.runtime / 'plan.json')
    if not plan or not plan.get('packages') or plan.get('date') != '2026-11-01':
        raise SystemExit('A valid November 1 processing plan is required')
    if Path(plan['outputRoot']) != args.output:
        raise SystemExit('Output differs from fixed plan')
    with (args.runtime / 'worker.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('Full-day ETL worker already running')
        return MleEtl(args.runtime, args.output, plan).run()


# ==================== Verified ClickHouse ETL (production path) ====================
# Legacy sequential readers above are retained for archive inventory and verified
# Parquet reuse. Business rules live only in mleValidation.py.
DATABASE_ROOT = Path('/data/Database')
VERIFIED_RUNTIME = DATABASE_ROOT / '.mleEtl'
ETL_PYTHON = Path('/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python')

PUBLIC_CHIP_STRING_FIELDS = (
    'Chip','ChipRev','Ecid','RawEcid',
    'Foundry','FbVendor','HbmRev',
    'AteIddq','AteIddqUnit','CpRev','FtRev','FuseJsonVer','SecFuse','SkuId','SpeedoIddqRev',
)
PUBLIC_CHIP_INTEGER_FIELDS = (
    'Gpu','Device_Key','AteIddqVal','AteIddqVersion','CpuIddq','CpuSpeedo','SocIddq','SocSpeedo',
)
PUBLIC_CHIP_COLUMNS = {
    **{key:'Nullable(String)' for key in PUBLIC_CHIP_STRING_FIELDS},
    **{key:'Nullable(Int64)' for key in PUBLIC_CHIP_INTEGER_FIELDS},
}
PUBLIC_SYSTEM_FIELDS = ('ModsVersion','RMVersion','MlaVersion','OS','Kernel','Hostname','MleVersion')
PUBLIC_CONTEXT_COLUMNS = {
    **{key:'Nullable(String)' for key in ('BoardId', *PUBLIC_SYSTEM_FIELDS)},
    **PUBLIC_CHIP_COLUMNS,
    **{key:'Nullable(Int64)' for key in ('ReportVersion','RunId','MleMode','RcNumber','TotalDurationMs')},
    'KernelDriver':'Nullable(Float64)',
    'Script':'Nullable(String)',
    'RcText':'Nullable(String)',
    'RunStartAtUtc':"Nullable(DateTime64(6, 'UTC'))",
    'RunEndAtUtc':"Nullable(DateTime64(6, 'UTC'))",
    'sampleBatchUid':'Nullable(UUID)',
}


def publicChipColumnDefaults(chip):
    """Project the chip from an existing structured envelope during reads."""
    return {key:f"JSONExtract({chip}, '{key}', '{typeName}')" for key,typeName in PUBLIC_CHIP_COLUMNS.items()}


def singlePublicChipExpression():
    boards='toJSONString(sourceData.^value.Document.BoardInfo)'
    chips=f"JSONExtractRaw({boards}, 'i0', 'ChipInfo')"
    return f"if(JSONLength({boards}) = 1 AND JSONLength({chips}) = 1, JSONExtractRaw({chips}, 'i0'), '')"


def publicContextValues(document, run, runIndex=0):
    """Project a single board/chip context into columns without guessing identity."""
    def objectOrEmpty(value):
        return value if isinstance(value,dict) else {}

    def arrayOrEmpty(value):
        return value if isinstance(value,list) else []

    def exactInteger(value):
        return value if type(value) is int and -(2**63)<=value<2**63 else None

    run=objectOrEmpty(run)
    system=objectOrEmpty(document.get('SystemInfo'))
    finalRc=objectOrEmpty(run.get('FinalRcData'))
    result={key:None for key in PUBLIC_CONTEXT_COLUMNS if key!='sampleBatchUid'}
    result.update({key:system.get(key) for key in PUBLIC_SYSTEM_FIELDS if isinstance(system.get(key),str)})
    driver=system.get('KernelDriver')
    if type(driver) in (int,float) and math.isfinite(driver):
        result['KernelDriver']=float(driver)
    result.update(
        ReportVersion=exactInteger(document.get('ReportVersion')),
        RunId=exactInteger(run.get('RunId')),
        MleMode=exactInteger(run.get('MleMode')),
        RcNumber=exactInteger(finalRc.get('RcNumber')),
    )
    if isinstance(finalRc.get('RcText'),str):
        result['RcText']=finalRc['RcText']
    script=objectOrEmpty(run.get('CommandLine')).get('Script')
    if isinstance(script,str):
        result['Script']=script

    boards=arrayOrEmpty(document.get('BoardInfo'))
    board=objectOrEmpty(boards[0]) if len(boards)==1 else {}
    if isinstance(board.get('BoardId'),str):
        result['BoardId']=board['BoardId']
    chips=arrayOrEmpty(board.get('ChipInfo'))
    chip=objectOrEmpty(chips[0]) if len(chips)==1 else {}
    for key in PUBLIC_CHIP_STRING_FIELDS:
        if isinstance(chip.get(key),str):
            result[key]=chip[key]
    result.update({key:exactInteger(chip.get(key)) for key in PUBLIC_CHIP_INTEGER_FIELDS})

    runSummaries=[item for item in arrayOrEmpty(document.get('ModsRunsSummary')) if isinstance(item,dict)]
    gpu,deviceKey=result['Gpu'],result['Device_Key']
    if len(boards)<=1 and len(chips)<=1 and (gpu is None or deviceKey is None):
        summaryDevices={(exactInteger(item.get('Gpu')),exactInteger(item.get('Device_Key'))) for item in runSummaries}
        candidates={(g,d) for g,d in summaryDevices if g is not None and d is not None
                    and (gpu is None or g==gpu) and (deviceKey is None or d==deviceKey)}
        if len(candidates)==1:
            result['Gpu'],result['Device_Key']=next(iter(candidates))

    def matched(items):
        if result['Gpu'] is None or result['Device_Key'] is None:
            return []
        return [item for item in arrayOrEmpty(items) if isinstance(item,dict)
                and exactInteger(item.get('Gpu'))==result['Gpu'] and exactInteger(item.get('Device_Key'))==result['Device_Key']]

    # ModsRunsSummary describes the document. Store its duration once per document.
    if runIndex in (-1,0):
        durations={exactInteger(item.get('TotalDurationMs')) for item in matched(runSummaries)}
        if len(durations)==1:
            result['TotalDurationMs']=next(iter(durations))

    def utcTime(value):
        if not isinstance(value,str):
            return None
        try:
            stamp=dt.datetime.fromisoformat(value)
        except ValueError:
            return None
        return stamp.astimezone(dt.timezone.utc) if stamp.tzinfo is not None else None

    summaries=matched(run.get('GpuSummary'))+matched(run.get('DeviceSummary'))
    sharedInterval=False
    if not summaries and result['Gpu'] is None and result['Device_Key'] is None:
        # A device identity may be ambiguous while every source device reports
        # exactly the same run interval. Preserve that common source interval.
        summaries=[item for key in ('GpuSummary','DeviceSummary')
                   for item in arrayOrEmpty(run.get(key)) if isinstance(item,dict)]
        sharedInterval=True
    intervals=set();validIntervals=0
    for summary in summaries:
        start,end=utcTime(summary.get('StartTime')),utcTime(summary.get('EndTime'))
        if start and end and end>=start:
            intervals.add((start,end));validIntervals+=1
    if len(intervals)==1 and (not sharedInterval or validIntervals==len(summaries)):
        start,end=next(iter(intervals))
        result['RunStartAtUtc']=start.strftime('%Y-%m-%d %H:%M:%S.%f')
        result['RunEndAtUtc']=end.strftime('%Y-%m-%d %H:%M:%S.%f')
    return result

class ClickHouseStore:
    def __init__(self, config):
        self.config=config
        self.database=config.get('database','TeslaProduct')
        self.schemaCache={}
        self.writeRows=0
        self.writeBytes=0
        self.writeSeconds=0.0
        self.businessRows=0
        self.businessBytes=0
        self.businessSeconds=0.0
        self.readSeconds=0.0

    def request(self, sql, body=None, parameters=None):
        import urllib.request, urllib.parse, urllib.error
        import gzip as gz
        args={'query':sql,'output_format_json_quote_64bit_integers':'0',
            'input_format_try_infer_dates':'0','input_format_try_infer_datetimes':'0',
            'input_format_json_read_numbers_as_strings':'0',
            'input_format_json_try_infer_numbers_from_strings':'0'}
        args.update(parameters or {})
        headers={'X-ClickHouse-User':self.config['user'],
            'X-ClickHouse-Key':self.config['password']}
        if body is not None:
            body=gz.compress(body,compresslevel=1)
            headers['Content-Encoding']='gzip'
        req=urllib.request.Request(self.config['url']+'/?'+urllib.parse.urlencode(args),
            data=body,headers=headers,method='POST')
        started=time.monotonic()
        try:
            with urllib.request.urlopen(req,timeout=self.config.get('requestTimeoutSeconds',240)) as response:
                result=response.read()
        except urllib.error.HTTPError as error:
            message=error.read().decode('utf-8','replace')[:1800]
            # Credentials are headers and are never included in reports.
            raise RuntimeError('ClickHouse '+str(error.code)+': '+message) from None
        if sql.lstrip().upper().startswith(('SELECT','DESCRIBE','SHOW')):self.readSeconds+=time.monotonic()-started
        return result

    def query(self,sql,parameters=None):
        data=self.request(sql+' FORMAT JSONEachRow',parameters=parameters)
        return [json.loads(line) for line in data.splitlines() if line]

    def identifier(self,value):
        if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',value):
            raise ValueError('Unregistered SQL identifier')
        return '`'+value+'`'

    def fullName(self,table):
        return self.identifier(self.database)+'.'+self.identifier(table)

    def insert(self,table,rows):
        if not rows:return
        columns=list(rows[0])
        if any(set(row)!=set(columns) for row in rows):raise ValueError('Inconsistent insert columns')
        encoded=('\n'.join(jsonText(row) for row in rows)+'\n').encode()
        sql='INSERT INTO '+self.fullName(table)+' ('+','.join(self.identifier(c) for c in columns)+') FORMAT JSONEachRow'
        started=time.monotonic()
        self.request(sql,encoded)
        self.writeSeconds+=time.monotonic()-started
        self.writeRows+=len(rows);self.writeBytes+=len(encoded)
        if table not in ['operationRecord','validationRecord']:
            self.businessRows+=len(rows);self.businessBytes+=len(encoded);self.businessSeconds+=time.monotonic()-started

    def ensureSchema(self):
        self.request('CREATE DATABASE IF NOT EXISTS '+self.identifier(self.database))
        for name in ['validationRecord','operationRecord']:
            ddl='''(
              recordUid UUID, sourceContentUid String, loadAttemptUid UUID,
              recordType LowCardinality(String), recordSeq UInt64,
              status LowCardinality(String), recordedAt DateTime64(6,'UTC'), details JSON
            ) ENGINE=MergeTree ORDER BY (sourceContentUid,recordType,recordSeq,recordUid)'''
            self.request('CREATE TABLE IF NOT EXISTS '+self.fullName(name)+' '+ddl)
        self.ensureBusinessTable('boardChipInfo','common')

    def ensureBoardPathColumns(self,table):
        """Keep physical source columns reproducible during a clean rebuild."""
        memberChain = "JSONExtractArrayRaw(toJSONString(sourcePathInfo),'MemberChain')"
        stationRuns = "JSONExtractArrayRaw(toJSONString(sourcePathInfo),'Runs')"
        components = (
            "arrayReverse(arrayFlatten(arrayMap(member -> "
            "arrayMap(component -> replaceRegexpOne(component,'(?i)[.]zip$',''), "
            "splitByChar('/', replaceAll(JSONExtractString(member,'name'),char(92),'/'))), "
            +memberChain+")))"
        )
        runName = (
            "arrayFirst(component -> has(arrayMap(run -> JSONExtractString(run,'PathComponent'), "
            +stationRuns+"),component),"+components+")"
        )
        selectedRun = (
            "arrayFirst(run -> JSONExtractString(run,'PathComponent') = "+runName+","+stationRuns+")"
        )
        # Prefer the deepest matching member-directory component. Fall back to
        # the nearest enclosing archive that carries the station information.
        alterations = [
            "ADD COLUMN IF NOT EXISTS _stationPathRecord String ALIAS "+selectedRun,
        ]
        runFields = {
            'Facility':'Facility', 'nvpn':'PartNumber', 'BoardSku':'BoardSku',
            'SN':'ProdSN',
            'Station':'Station', 'StationTimestampRaw':'TimestampRaw',
        }
        fields = {
            name:"nullIf(JSONExtractString(_stationPathRecord,'"+key+"'),'')"
            for name,key in runFields.items()
        }
        boards = 'toJSONString(sourceData.^value.Document.BoardInfo)'
        rawSku = f"if(JSONLength({boards}) = 1, nullIf(JSONExtractString({boards}, 'i0', 'BoardSku'), ''), NULL)"
        fields['BoardSku'] = f"coalesce({rawSku}, {fields['BoardSku']})"
        rawSn = f"nullIf(JSONExtract({singlePublicChipExpression()}, 'ProdSN', 'Nullable(String)'), '')"
        fields['SN'] = f"coalesce({rawSn}, {fields['SN']})"
        fields['StationResult'] = (
            "transform(upper(JSONExtractString(_stationPathRecord,'StationResult')), "
            "['P','F'], ['pass','fail'], CAST(NULL AS Nullable(String)))"
        )
        # Present the calendar value as local text. UTC below is used solely
        # to validate/format the calendar components, without inferring a zone.
        timestamp = "ifNull(StationTimestampRaw,'')"
        dateParts = "concat(substring({t},1,4),'-',substring({t},5,2),'-',substring({t},7,2),' ',substring({t},10,2),':',substring({t},12,2),':',substring({t},14,2))".format(t=timestamp)
        fields['StationStartLocal'] = (
            "if(match("+timestamp+",'^[0-9]{8}T[0-9]{6}Z$'),"
            "formatDateTime(parseDateTimeBestEffortOrNull("+dateParts+",'UTC'),'%F %T','UTC'),NULL)"
        )
        fields['MleName'] = "nullIf(JSONExtractString(toJSONString(sourcePathInfo),'MleName'),'')"
        fields['MleMemberPath'] = "nullIf(JSONExtractString("+memberChain+"[-1],'name'),'')"
        fields['SourceZIP'] = "nullIf(JSONExtractString(toJSONString(sourcePathInfo),'SourceZIP'),'')"
        fields['MlePathSha256'] = "if(MleMemberPath IS NULL,NULL,lower(hex(SHA256(ifNull(MleMemberPath,'')))))"
        alterations.extend(
            "ADD COLUMN IF NOT EXISTS "+self.identifier(name)+" Nullable(String) DEFAULT "+expr
            + (" FIRST" if name == 'MlePathSha256' else '')
            for name,expr in fields.items()
        )
        self.request('ALTER TABLE '+self.fullName(table)+' '+', '.join(alterations))

    def ensureBusinessTable(self,name,kind):
        if name in self.schemaCache:return
        extra='' if kind=='common' else ', testUid String, testIndex UInt32, MlePathSha256 Nullable(String)'
        if kind=='index':extra+=', detailTable String'
        commonColumns = {'sourcePathInfo': 'JSON', 'productCodes': 'Array(String)',
                         'boardSkus': 'Array(String)'}
        if kind == 'common':
            extra += ''.join(f', {column} {typeName}' for column, typeName in commonColumns.items())
        ddl='''(
          sourceContentUid String, loadAttemptUid UUID, boardChipInfoUid String,
          runUid String, documentIndex UInt32, runIndex Int32,
          partitionMonth UInt32, sourceData JSON, structureMeta String'''+extra+'''
        ) ENGINE=MergeTree
        ORDER BY '''+('(runUid,boardChipInfoUid,loadAttemptUid)' if kind=='common' else
            '(boardChipInfoUid,runUid,testUid,loadAttemptUid)' if kind=='index' else '(testUid,loadAttemptUid)')
        self.request('CREATE TABLE IF NOT EXISTS '+self.fullName(name)+' '+ddl)
        if kind == 'common':
            additions = ', '.join(f'ADD COLUMN IF NOT EXISTS {column} {typeName}'
                                  for column, typeName in commonColumns.items())
            self.request('ALTER TABLE '+self.fullName(name)+' '+additions)
            self.ensureBoardPathColumns(name)
            chipDefaults=publicChipColumnDefaults(singlePublicChipExpression())
            columns=[]
            for column,typeName in PUBLIC_CONTEXT_COLUMNS.items():
                definition=f'ADD COLUMN IF NOT EXISTS {self.identifier(column)} {typeName}'
                if column in chipDefaults:
                    definition+=' DEFAULT '+chipDefaults[column]
                columns.append(definition)
            self.request('ALTER TABLE '+self.fullName(name)+' '+', '.join(columns))
        elif kind in ('index','detail'):
            self.request('ALTER TABLE '+self.fullName(name)+' ADD COLUMN IF NOT EXISTS MlePathSha256 Nullable(String)')
        rows=self.query('DESCRIBE TABLE '+self.fullName(name))
        self.schemaCache[name]=contentKey([(r['name'],r['type']) for r in rows])
        # The common-information entry is the physical table; do not recreate
        # the retired boardChipInfoPublished view during parser initialization.
        if name=='boardChipInfo':return
        # Views enforce one valid, fully verified published version.
        pub='SELECT sourceContentUid,argMax(tuple(loadAttemptUid,status),recordSeq) AS p FROM '+self.fullName('operationRecord')+" WHERE recordType='publication' GROUP BY sourceContentUid"
        view='CREATE VIEW IF NOT EXISTS '+self.fullName(name+'Published')+' AS SELECT * FROM '+self.fullName(name)+' WHERE (sourceContentUid,loadAttemptUid) IN (SELECT sourceContentUid,tupleElement(p,1) FROM ('+pub+") WHERE tupleElement(p,2)='published')"
        view = view.replace('CREATE VIEW IF NOT EXISTS', 'CREATE OR REPLACE VIEW', 1)
        self.request(view)

    def checkSchemas(self,targets):
        parameters={'param_db':self.database};placeholders=[]
        for index,table in enumerate(targets):
            parameters['param_t'+str(index)]=table;placeholders.append('{t'+str(index)+':String}')
        rows=self.query('SELECT table,name,type FROM system.columns WHERE database={db:String} AND table IN ('+','.join(placeholders)+') ORDER BY table,position',parameters)
        observed=collections.defaultdict(list)
        for row in rows:observed[row['table']].append((row['name'],row['type']))
        for table,target in targets.items():
            if contentKey(observed.get(table,[]))!=target['schema']:raise RuntimeError('Target schema changed after permit: '+table)

    def readAttempt(self,table,attempt):
        return self.query('SELECT * FROM '+self.fullName(table)+' WHERE loadAttemptUid={attempt:UUID}',
            {'param_attempt':attempt})

    def eventRow(self,source,attempt,kind,status,details,sequence=None):
        if kind=='publication' and sequence is None:
            latest=self.query('SELECT max(recordSeq) AS seq FROM '+self.fullName('operationRecord')+
                " WHERE recordType='publication' AND sourceContentUid={uid:String}",{'param_uid':source})[0]['seq']
            sequence=max(time.time_ns(),int(latest)+1)
        return {'recordUid':str(uuid.uuid4()),'sourceContentUid':source,
            'loadAttemptUid':attempt,'recordType':kind,
            'recordSeq':sequence or time.time_ns(),
            'status':status,'recordedAt':dt.datetime.now(dt.timezone.utc).isoformat(),
            'details':details}

def registeredToken(value):
    # Preserve simple product/test names; otherwise use a collision-resistant identifier.
    if isinstance(value,str) and re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,47}',value):
        return value
    words=re.sub('[^A-Za-z0-9_]','_',str(value)).strip('_')[:30]
    if not words or not words[0].isalpha():words='p_'+words
    return words+'_'+contentKey(value)[:12]

def verifiedTables(route):
    code=route.get('productCode')
    if not isinstance(code,str) or not re.fullmatch(r'G[0-9]{3,}',code):raise ValueError('Unresolved board product routing')
    product=code
    identity=[route['Script'],route['Name'],route['Num']]
    # Name alone is not a universal test identity across scripts or versions.
    detail=product+'_'+registeredToken(route['Name'])+'_'+contentKey(identity)[:10]
    return product+'_testInfo',detail

def commonRunBody(run):
    if isinstance(run,dict) and isinstance(run.get('Tests'),list):
        return {key:value for key,value in run.items() if key!='Tests'}
    return run


def commonSourceDocument(value):
    def project(doc):
        if not isinstance(doc.get('ModsRuns'),list):return doc
        return {**doc,'ModsRuns':[commonRunBody(run) for run in doc['ModsRuns']]}
    return [project(doc) for doc in value] if isinstance(value,list) else project(value)


def assembleVerifiedRows(document,report,digest,attempt,boardOnly=False):
    import mleValidation as validation
    tables={'boardChipInfo':[]};docs=document if isinstance(document,list) else [document]
    byRun=collections.defaultdict(list)
    for route in report['routes']:byRun[(route['documentIndex'],route['runIndex'])].append(route)
    contextRows={}
    sourcePathInfo=report.get('sourcePathInfo',{})
    memberChain=sourcePathInfo.get('MemberChain') or []
    memberPath=memberChain[-1].get('name') if memberChain else None
    pathSha256=hashlib.sha256(memberPath.encode('utf-8')).hexdigest() if memberPath else None
    byDocument = {binding['documentIndex']:binding for binding in report.get('productBindings', [])}
    for di,doc in enumerate(docs):
        documentUid=contentKey([digest,'document',di])
        runs=doc.get('ModsRuns')
        isRunArray=isinstance(runs,list)
        base={k:v for k,v in doc.items() if k!='ModsRuns'} if isRunArray else dict(doc)
        runItems=list(enumerate(runs)) if isRunArray and runs else [(-1,None)]
        for ri,run in runItems:
            runUid=contentKey([documentUid,'run',ri])
            contextUid=contentKey([documentUid,'context',ri])
            runBody=commonRunBody(run)
            value={'Document':base,'ModsRun':runBody,'modsRunsArray':isRunArray,
                'runCount':len(runs) if isRunArray else 0,
                'testsArray':not boardOnly and isinstance(run,dict) and isinstance(run.get('Tests'),list)}
            payload,shape=validation.packEnvelope(value)
            routes=byRun.get((di,ri),[])
            bindings = [route['productEvidence'] for route in routes] or [byDocument.get(di, {})]
            validBindings = [binding for binding in bindings if not binding.get('problems')]
            # Repeated tests on a board share one family and SKU per run.
            productCodes = sorted({binding['productCode'] for binding in validBindings if binding.get('productCode')})
            boardSkus = sorted({sku for binding in validBindings for sku in binding.get('resolvedBoardSkus', [])})
            months={r['partitionMonth'] for r in routes if r.get('partitionMonth')}
            context=publicContextValues(doc,run,ri)
            if boardOnly and context['RunStartAtUtc'] and context['RunEndAtUtc']:
                startMonth=context['RunStartAtUtc'][:7];endMonth=context['RunEndAtUtc'][:7]
                if startMonth==endMonth:months={int(startMonth.replace('-',''))}
            row={'sourceContentUid':digest,'loadAttemptUid':attempt,
                'boardChipInfoUid':contextUid,'runUid':runUid,'documentIndex':di,
                'runIndex':ri,'partitionMonth':next(iter(months)) if len(months)==1 else 0,
                'sourceData':payload,'structureMeta':shape,
                'sourcePathInfo':sourcePathInfo,'MlePathSha256':pathSha256,
                'productCodes':productCodes,'boardSkus':boardSkus,
                **context}
            tables['boardChipInfo'].append(row);contextRows[(di,ri)]=row
    if boardOnly:return tables
    for route in report['routes']:
        di,ri,ti=route['documentIndex'],route['runIndex'],route['testIndex']
        test=docs[di]['ModsRuns'][ri]['Tests'][ti]
        context=contextRows[(di,ri)]
        testUid=contentKey([context['runUid'],'test',ti])
        indexTable,detailTable=verifiedTables(route)
        common={k:context[k] for k in ['sourceContentUid','loadAttemptUid','boardChipInfoUid','runUid','documentIndex','runIndex']}
        common.update(testUid=testUid,testIndex=ti,partitionMonth=route['partitionMonth'] or 0,MlePathSha256=pathSha256)
        payload,shape=validation.packEnvelope(test)
        tables.setdefault(detailTable,[]).append({**common,'sourceData':payload,'structureMeta':shape})
        info=test.get('Info',{})
        indexInfo={k:info[k] for k in ['Gpu','Device_Key','TestSeq','ParentTestSeq','Num','Name'] if k in info}
        payload,shape=validation.packEnvelope({'Info':indexInfo})
        tables.setdefault(indexTable,[]).append({**common,'sourceData':payload,'structureMeta':shape,'detailTable':detailTable})
        route['testUid']=testUid;route['boardChipInfoUid']=context['boardChipInfoUid']
        route['runUid']=context['runUid'];route['indexTable']=indexTable;route['detailTable']=detailTable
    return tables

def reconstructVerifiedRows(commonRows,detailRows,topIsList):
    import mleValidation as validation
    docs={};runs=collections.defaultdict(dict);expectedRuns={}
    tests=collections.defaultdict(dict)
    for row in detailRows:
        key=(int(row['documentIndex']),int(row['runIndex']))
        ti=int(row['testIndex'])
        if ti in tests[key]:raise ValueError('Duplicate loaded test position')
        tests[key][ti]=validation.restoreEnvelope(row['sourceData'],row['structureMeta'])
    for row in commonRows:
        di,ri=int(row['documentIndex']),int(row['runIndex'])
        value=validation.restoreEnvelope(row['sourceData'],row['structureMeta'])
        if di in docs and canonicalHash(docs[di])!=canonicalHash(value['Document']):
            raise ValueError('Document context differs between runs')
        docs[di]=value['Document']
        if value['modsRunsArray']:expectedRuns[di]=value['runCount']
        if ri<0:continue
        if ri in runs[di]:raise ValueError('Duplicate loaded run position')
        run=value['ModsRun']
        if value['testsArray']:
            found=tests[(di,ri)]
            if sorted(found)!=list(range(len(found))):raise ValueError('Non-contiguous test positions')
            run['Tests']=[found[i] for i in range(len(found))]
        runs[di][ri]=run
    if sorted(docs)!=list(range(len(docs))):raise ValueError('Document positions incomplete')
    for di,count in expectedRuns.items():
        if sorted(runs[di])!=list(range(count)):raise ValueError('Run positions incomplete')
        docs[di]['ModsRuns']=[runs[di][i] for i in range(count)]
    result=[docs[i] for i in range(len(docs))]
    if not topIsList and len(result)!=1:raise ValueError('Root document shape differs')
    return result if topIsList else result[0]

class EtlResourceWait(RuntimeError):
    pass

class SourceDataRejected(ValueError):
    pass

class VerifiedMleEtl:
    def __init__(self,config,limit=None):
        self.config=config;self.runtime=Path(config.get('runtime',VERIFIED_RUNTIME))
        self.boardOnly=config.get('loadScope')=='boardChipInfo'
        self.runtime.mkdir(parents=True,exist_ok=True)
        self.limit=limit;self.store=ClickHouseStore(config);self.store.ensureSchema()
        self.stateDb=sqlite3.connect(self.runtime/'verifiedState.sqlite',timeout=30)
        self.stateDb.row_factory=sqlite3.Row
        self.stateDb.executescript('''PRAGMA journal_mode=WAL;
          CREATE TABLE IF NOT EXISTS contentState(
            sourceContentUid TEXT PRIMARY KEY,status TEXT,loadAttemptUid TEXT,
            ruleFingerprint TEXT,canonicalHash TEXT,sourcePath TEXT,
            tests INTEGER DEFAULT 0,rowsWritten INTEGER DEFAULT 0,
            inputBytes INTEGER DEFAULT 0,elapsedSec REAL DEFAULT 0,error TEXT,
            updatedAt TEXT);
          CREATE TABLE IF NOT EXISTS metricEvent(
            id INTEGER PRIMARY KEY,createdAt TEXT,sourceContentUid TEXT,stage TEXT,
            elapsedSec REAL,inputBytes INTEGER,rowsWritten INTEGER);
        ''')
        self.stateDb.execute('CREATE INDEX IF NOT EXISTS contentStateStatus ON contentState(status)')
        self.stateDb.execute('CREATE INDEX IF NOT EXISTS contentStateRecent ON contentState(status,updatedAt DESC)')
        self.stateDb.execute('CREATE TABLE IF NOT EXISTS profileBaseline(scopeUid TEXT,fieldPath TEXT,kinds TEXT,elementKinds TEXT,valueExamples TEXT,sourceContentUid TEXT,PRIMARY KEY(scopeUid,fieldPath))')
        self.stateDb.execute('CREATE TABLE IF NOT EXISTS sourcePackageState(packageUid TEXT PRIMARY KEY,sourceManifestStored INTEGER DEFAULT 0)')
        self.stateDb.commit()
        self.policy=readJson(self.runtime/'rules.json',{'version':1,'approvedReviews':[]})
        self.parserFingerprint=fileHash(HERE/'mleParser.py');self.validatorFingerprint=fileHash(HERE/'mleValidation.py')
        self.started=time.monotonic();self.current={}
        self.stageSeconds=collections.Counter();self.sessionCounts=collections.Counter()
        self.ruleFingerprint=contentKey([fileHash(HERE/'mleValidation.py'),fileHash(HERE/'mleParser.py'),fileHash(MLA_BIN),
            config.get('allowedMonths',[202611]),self.policy,'lossless-envelope-v1',config.get('loadScope','allTests')])
        self.plan=self.preparePlan()
        self.legacy=MleEtl(self.runtime,self.runtime/'structured',self.plan)
        self.legacySource=sqlite3.connect((Path(config['legacyRuntime'])/'queue.sqlite').as_uri()+'?mode=ro',uri=True,timeout=10)
        self.legacySource.row_factory=sqlite3.Row
        self.decoderSha256=fileHash(MLA_BIN)
        self.originalInventoryRead=self.legacy.inventoryRead;self.lastResourceCheck=0
        self.legacy.inventoryRead=self.checkResources
        self.state={'status':'running','stage':'starting','date':'2026-11-01',
            'pid':os.getpid(),'startedAt':nowIso(),'backend':'ClickHouse · TeslaProduct',
            'outputRoot':str(DATABASE_ROOT),'runtime':str(self.runtime),
            'ruleFingerprint':self.ruleFingerprint,'toolVersion':self.legacy.state['toolVersion'],'zipTotal':len(self.plan['packages']),
            'loadScope':config.get('loadScope','allTests')}
        self.writeProgress()
        self.store.insert('validationRecord',[self.store.eventRow('',str(uuid.UUID(int=0)),'ruleSet','frozen',{'ruleFingerprint':self.ruleFingerprint,'parserSha256':self.parserFingerprint,'validatorSha256':self.validatorFingerprint,'decoderSha256':self.decoderSha256,'policy':self.policy})])

    def preparePlan(self):
        legacyRuntime=Path(self.config['legacyRuntime'])
        plan=readJson(self.runtime/'plan.json')
        if plan:return plan
        old=readJson(legacyRuntime/'plan.json')
        if not old:raise RuntimeError('Legacy full-day plan is required')
        packages={item['sourcePath']:item for item in old['packages']}
        # Nov01 files can be physically retained under the preceding month's folders.
        for factory in Path('/data/zip').glob('*_1h_zip'):
            for month in ['10','11']:
                for path in (factory/'2026'/month).glob('*/*.zip'):
                    if re.search(r'_20261101\d{2}_\d{10}\.zip$',path.name):
                        stat=path.stat()
                        packages.setdefault(str(path),{'sourcePath':str(path),'sourceBytes':stat.st_size,
                            'sourceMtimeNs':stat.st_mtime_ns,'reason':'Nov01 source timestamp; all local month folders'})
        original=list(old['packages'])
        included={p['sourcePath'] for p in original}
        remaining=sorted((v for k,v in packages.items() if k not in included),key=lambda p:Path(p['sourcePath']).name)
        # Preserve existing inventory and checkpoints; all newly discovered sources remain in scope.
        # Reuse the immutable legacy inventory read-only; do not copy a multi-GB queue.
        # New archive inventory and task state are written only under /data/Database.
        result={**old,'packages':original+remaining,'outputRoot':str(self.runtime/'structured'),
            'revision':'verified-'+uuid.uuid4().hex,'expectedPackages':len(packages),
            'legacyOutputRoot':self.config['legacyOutput'],'schemaVersion':SCHEMA_VERSION}
        atomicJson(self.runtime/'plan.json',result)
        return result

    def writeProgress(self,**patch):
        self.state.update(patch)
        statuses={r['status']:r['n'] for r in self.stateDb.execute('SELECT status,count(*) n FROM contentState GROUP BY status')}
        sums=self.stateDb.execute('SELECT COALESCE(SUM(tests),0),COALESCE(SUM(rowsWritten),0),COALESCE(SUM(inputBytes),0) FROM contentState').fetchone()
        elapsed=max(.001,time.monotonic()-self.started)
        self.state.update(updatedAt=nowIso(),sessionElapsedSec=round(elapsed,3),
            counts=statuses,totalTests=sums[0],totalRowsWritten=sums[1],processedInputBytes=sums[2],
            stageSeconds=dict(self.stageSeconds),sessionCounts=dict(self.sessionCounts),
            insertRows=self.store.writeRows,insertBytes=self.store.writeBytes,
            insertSeconds=self.store.writeSeconds,insertRowsPerSec=round(self.store.writeRows/max(.001,self.store.writeSeconds),2),
            insertMBps=round(self.store.writeBytes/1e6/max(.001,self.store.writeSeconds),3),
            readbackSeconds=self.stageSeconds.get('loadVerifying',0),databaseQuerySeconds=self.store.readSeconds,
            businessInsertRows=self.store.businessRows,businessInsertBytes=self.store.businessBytes,
            businessInsertRowsPerSec=round(self.store.businessRows/max(.001,self.store.businessSeconds),2),
            businessInsertMBps=round(self.store.businessBytes/1e6/max(.001,self.store.businessSeconds),3),
            decodeMBps=round(self.legacy.state.get('sessionInputBytes',0)/1e6/max(.001,self.legacy.state.get('sessionDecodeSec',0)),3),
            maxRssBytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
            diskFreeBytes=shutil.disk_usage(DATABASE_ROOT).free)
        atomicJson(self.runtime/'progress.json',self.state)

    @contextlib.contextmanager
    def stage(self,name,**details):
        self.state['stageStartedAt']=nowIso()
        self.writeProgress(stage=name,**details)
        started=time.monotonic()
        try:yield
        finally:
            duration=time.monotonic()-started;self.stageSeconds[name]+=duration
            self.stateDb.execute('INSERT INTO metricEvent(createdAt,sourceContentUid,stage,elapsedSec,inputBytes,rowsWritten) VALUES(?,?,?,?,?,?)',
                (nowIso(),self.state.get('sourceContentUid',''),name,duration,0,0))
            self.stateDb.commit();self.writeProgress()

    def loadDocument(self,row,packageUid,logical):
        digest=row['sha256']
        candidates=[self.runtime/'structured/content'/digest,
            Path(self.config['legacyOutput'])/'content'/digest]
        for folder in candidates:
            manifest=readJson(folder/'manifest.json',{})
            if not manifest.get('validated') or not manifest.get('parquetHashes'):continue
            if manifest.get('mleSha256')!=digest:raise ValueError('Legacy manifest source identity mismatch')
            diagnostics=manifest.get('stats',{}).get('decoderDiagnostics','')
            assertDecoderCompleteness(diagnostics)
            if re.search(r'unsupported mle version|unknown versioned type|greater than the version handled|please upgrade|version mismatch|no versioning information found|serious issue on the logging side|BgLogger sample counts mismatched',diagnostics,re.I):
                raise SourceDataRejected('Cached decoder compatibility/integrity diagnostic requires review: '+diagnostics[:2000])
            with self.stage('validatingLegacyArtifacts'):
                for name,expected in manifest['parquetHashes'].items():
                    path=folder/name
                    if path.parent!=folder or fileHash(path)!=expected:raise ValueError('Legacy artifact checksum mismatch')
                document=restoreFacts(folder)
                if canonicalHash(document)!=manifest.get('canonicalJsonSha256'):
                    raise ValueError('Legacy full round-trip proof no longer matches')
            self.sessionCounts['reusedParquet']+=1
            return document,manifest
        if row['status']=='failed' and re.search(r'corrupt/missing data|BgLogger sample counts mismatched|unknown versioned type|unsupported mle version',row['error'] or '',re.I):
            raise SourceDataRejected('Previous compatible decoder rejected source: '+(row['error'] or '')[:2000])
        self.legacy.db.execute('INSERT OR IGNORE INTO mleContent(sha256,sourceBytes,status,attempts,updatedAt) VALUES(?,?,?,?,?)',(digest,row['sourceBytes'],'pending',0,nowIso()))
        self.legacy.db.commit()
        with self.stage('decodingAndStructuring'):
            originalSpool=self.legacy.spool
            fallback=Path(self.config['legacyRuntime'])/'spool'
            if not (originalSpool/(digest+'.mle')).exists() and (fallback/(digest+'.mle')).exists():
                self.legacy.spool=fallback
            try:self.legacy.processMle(row,packageUid,logical)
            finally:self.legacy.spool=originalSpool
            manifest=readJson(self.runtime/'structured/content'/digest/'manifest.json',{})
            if not manifest.get('validated'):raise RuntimeError('Decode/structure did not complete; no data is loaded')
            document=restoreFacts(self.runtime/'structured/content'/digest)
            if canonicalHash(document)!=manifest['canonicalJsonSha256']:raise ValueError('New staged round-trip mismatch')
            self.sessionCounts['decodedMle']+=1
            return document,manifest

    def assertFrozenRules(self):
        if fileHash(HERE/'mleParser.py')!=self.parserFingerprint or fileHash(HERE/'mleValidation.py')!=self.validatorFingerprint or fileHash(MLA_BIN)!=self.decoderSha256 or canonicalHash(readJson(self.runtime/'rules.json',{'version':1,'approvedReviews':[]}))!=canonicalHash(self.policy):
            raise RuntimeError('Rules or mapper changed after validation; current load is withheld until a fresh attempt')

    def checkResources(self,amount):
        self.originalInventoryRead(amount)
        now=time.monotonic()
        if now-self.lastResourceCheck<2:return
        self.lastResourceCheck=now
        free=shutil.disk_usage(DATABASE_ROOT).free
        if free<self.config.get('minimumFreeBytes',200*1024**3):
            raise EtlResourceWait('Data-disk reserve reached during archive inventory')

    def recoverAttempt(self,previous,digest,newAttempt):
        if not previous or previous['status'] not in ['processing','loading']:return
        oldAttempt=previous['loadAttemptUid']
        permits=self.store.query('SELECT details FROM '+self.store.fullName('operationRecord')+
            " WHERE recordType='loadPermit' AND loadAttemptUid={attempt:UUID} ORDER BY recordSeq DESC LIMIT 1",
            {'param_attempt':oldAttempt})
        counts={}
        if permits:
            for table,target in permits[0]['details'].get('targets',{}).items():
                exists=self.store.query('SELECT count() n FROM system.tables '
                    'WHERE database={db:String} AND name={table:String}',
                    {'param_db':self.store.database,'param_table':table})[0]['n']
                if not exists:
                    counts[table]={'expected':target['rows'],'observed':None,'missingRetiredTarget':True}
                    continue
                count=self.store.query('SELECT count() n FROM '+self.store.fullName(table)+
                    ' WHERE loadAttemptUid={attempt:UUID}',{'param_attempt':oldAttempt})[0]['n']
                counts[table]={'expected':target['rows'],'observed':count}
        self.store.insert('operationRecord',[self.store.eventRow(digest,newAttempt,'attemptRecovery','unpublished',
            {'previousAttempt':oldAttempt,'observedTargets':counts,
             'action':'Preserve old invisible attempt; revalidate and load a new version without appending to the uncertain attempt'})])

    def recordSourceReferences(self,fileDb,packageUid,item):
        previous=self.stateDb.execute('SELECT sourceManifestStored FROM sourcePackageState WHERE packageUid=?',(packageUid,)).fetchone()
        if previous and previous[0]:return
        cursor=fileDb.execute('SELECT fileUid,sha256,memberChain,name FROM sourceFile WHERE packageUid=? AND isMle=1 ORDER BY rowid',(packageUid,))
        while batch:=cursor.fetchmany(1000):
            events=[]
            for source in batch:
                event=self.store.eventRow(source['sha256'],str(uuid.UUID(int=0)),'sourceOccurrence','registered',
                    {'fileUid':source['fileUid'],'packageUid':packageUid,'sourcePath':item['sourcePath'],
                     'memberChain':source['memberChain'],'name':source['name']})
                event['recordUid']=str(uuid.uuid5(uuid.NAMESPACE_URL,'TeslaProduct/source/'+source['fileUid']))
                events.append(event)
            self.store.insert('operationRecord',events)
        self.stateDb.execute('INSERT OR REPLACE INTO sourcePackageState VALUES(?,1)',(packageUid,));self.stateDb.commit()

    def compareProfile(self,report):
        differences=[]
        for field in report['profile']['fields']:
            scope=contentKey(field.get('scope',{}));path=jsonText(field['pathTokens'])
            baseline=self.stateDb.execute('SELECT * FROM profileBaseline WHERE scopeUid=? AND fieldPath=?',(scope,path)).fetchone()
            if not baseline:
                differences.append({'kind':'newField','pathTokens':field['pathTokens'],'scope':field.get('scope',{}),'blocking':False});continue
            before=set(json.loads(baseline['kinds']))-{'null'};after=set(field['kinds'])-{'null'}
            beforeElements=set(json.loads(baseline['elementKinds']))-{'null'};afterElements=set(field.get('elementKinds',{}))-{'null'}
            changed=bool(before and after and before!=after) or bool(beforeElements and afterElements and beforeElements!=afterElements)
            unitChange=bool(field['pathTokens'] and field['pathTokens'][-1]=='Unit' and 'Units' in field['pathTokens'] and set(json.loads(baseline['valueExamples']))!=set(field.get('valueExamples',[])))
            if changed or unitChange:
                kind='unitChanged' if unitChange else 'sourceTypeChanged'
                differences.append({'kind':kind,'pathTokens':field['pathTokens'],'scope':field.get('scope',{}),'blocking':True,'baselineSource':baseline['sourceContentUid']})
                report['issues'].append({'ruleUid':'DYNAMIC_'+kind.upper(),'sourcePathTokens':field['pathTokens'],
                    'status':'unknown','blocking':True,'message':'Approved source baseline differs; new mapping/rule review required','evidence':{'before':sorted(before),'after':sorted(after)}})
        report['profileDifferences']=differences
        if report['gateDecision']=='allow' and any(d['blocking'] for d in differences):report['gateDecision']='hold'

    def rememberProfile(self,report,digest):
        for field in report['profile']['fields']:
            self.stateDb.execute('INSERT OR IGNORE INTO profileBaseline VALUES(?,?,?,?,?,?)',
                (contentKey(field.get('scope',{})),jsonText(field['pathTokens']),jsonText(sorted(field['kinds'])),
                 jsonText(sorted(field.get('elementKinds',{}))),jsonText(field.get('valueExamples',[])),digest))
        self.stateDb.commit()

    def saveContentState(self,digest,status,attempt,report=None,error='',inputBytes=0,elapsed=0,rows=0):
        report=report or {}
        self.stateDb.execute('''INSERT INTO contentState VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(sourceContentUid) DO UPDATE SET status=excluded.status,
          loadAttemptUid=excluded.loadAttemptUid,ruleFingerprint=excluded.ruleFingerprint,
          canonicalHash=excluded.canonicalHash,sourcePath=excluded.sourcePath,
          tests=excluded.tests,rowsWritten=excluded.rowsWritten,inputBytes=excluded.inputBytes,
          elapsedSec=excluded.elapsedSec,error=excluded.error,updatedAt=excluded.updatedAt''',
          (digest,status,attempt,self.ruleFingerprint,report.get('canonicalJsonSha256',''),
           self.state.get('currentPackage',''),report.get('testElementCount',len(report.get('routes',[]))),rows,inputBytes,elapsed,error[:3000],nowIso()))
        self.stateDb.commit()

    def contentNeedsProcessing(self,previous):
        if not previous:return True
        if previous['ruleFingerprint']==self.ruleFingerprint:
            return previous['status'] not in ['published','hold','reject']
        transition=self.policy.get('activeMonthTransition',{})
        currentPolicy={k:v for k,v in self.policy.items() if k!='activeMonthTransition'}
        compatible=(self.policy.get('enforceActiveMonths') is False
            and previous['ruleFingerprint'] in transition.get('fromRuleFingerprints',[transition.get('fromRuleFingerprint')])
            and transition.get('targetParserSha256')==self.parserFingerprint
            and transition.get('targetValidatorSha256')==self.validatorFingerprint
            and transition.get('targetDecoderSha256')==self.decoderSha256
            and transition.get('targetPolicySha256')==canonicalHash(currentPolicy)
            and transition.get('allowedMonths')==self.config.get('allowedMonths',[202611])
            and transition.get('loadScope')==self.config.get('loadScope','allTests'))
        if compatible:
            if previous['status'] in ['published','reject']:return False
            if previous['status']=='hold':
                rules={rule.strip() for rule in (previous['error'] or '').split(';')}
                return bool(rules & {'OUTSIDE_ACTIVE_MONTH','PARTITION_TIME_UNRESOLVED'})
        return True

    def process(self,row,packageUid,logical):
        import mleValidation as validation
        digest=row['sha256'];attempt=str(uuid.uuid4());started=time.monotonic();decoderReview=False
        self.writeProgress(sourceContentUid=digest,currentMle=logical,loadAttemptUid=attempt)
        previous=self.stateDb.execute('SELECT * FROM contentState WHERE sourceContentUid=?',(digest,)).fetchone()
        if not self.contentNeedsProcessing(previous):
            return
        self.recoverAttempt(previous,digest,attempt)
        self.saveContentState(digest,'processing',attempt,inputBytes=row['sourceBytes'])
        try:
            document,artifact=self.loadDocument(row,packageUid,logical)
            with self.stage('profilingAndValidating'):
                report=validation.analyzeDocument(document,digest,self.config.get('allowedMonths',[202611]),policy=self.policy,
                    sourceContext={'sourcePath':self.state.get('currentSourcePath',''),'packageUid':packageUid,'memberChain':json.loads(logical)})
                report.update(ruleFingerprint=self.ruleFingerprint,loadAttemptUid=attempt,
                    artifactCanonicalSha256=artifact['canonicalJsonSha256'])
                self.compareProfile(report)
                if report['canonicalJsonSha256']!=artifact['canonicalJsonSha256']:
                    raise ValueError('Decoded/staged canonical identity changed')
            self.store.insert('validationRecord',[self.store.eventRow(digest,attempt,'validation',report['gateDecision'],report)])
            if report['gateDecision']!='allow':
                active=self.store.query('SELECT loadAttemptUid,status FROM '+self.store.fullName('operationRecord')+" WHERE recordType='publication' AND sourceContentUid={uid:String} ORDER BY recordSeq DESC LIMIT 1",{'param_uid':digest})
                if active and active[0]['status']=='published':
                    self.store.insert('operationRecord',[self.store.eventRow(digest,active[0]['loadAttemptUid'],'publication','suspended',{'reason':'New validation gate requires review','validationAttempt':attempt})])
                self.saveContentState(digest,report['gateDecision'],attempt,report,error='; '.join(dict.fromkeys(i['ruleUid'] for i in report['issues'])),inputBytes=row['sourceBytes'],elapsed=time.monotonic()-started)
                self.sessionCounts[report['gateDecision']]+=1
                return
            with self.stage('structuring'):
                if len(report['routes'])!=report['testElementCount']:raise ValueError('Actual Tests coverage differs from routing manifest')
                tables=assembleVerifiedRows(document,report,digest,attempt,boardOnly=self.boardOnly)
                expectedHash=(canonicalHash(commonSourceDocument(document)) if self.boardOnly
                              else report['canonicalJsonSha256'])
                for name in tables:self.store.ensureBusinessTable(name,'common' if name=='boardChipInfo' else 'index' if name.endswith('_testInfo') else 'detail')
                # Validate the same reversible representation before any business write.
                details=[r for name,rows in tables.items() if name!='boardChipInfo' and not name.endswith('_testInfo') for r in rows]
                rebuilt=reconstructVerifiedRows(tables['boardChipInfo'],details,isinstance(document,list))
                if canonicalHash(rebuilt)!=expectedHash:raise ValueError('Pre-loading reconstruction differs from source projection')
                del rebuilt
                manifest={'sourcePath':self.state.get('currentSourcePath',''),'documentCount':len({r['documentIndex'] for r in tables['boardChipInfo']}),'runCount':sum(r['runIndex']>=0 for r in tables['boardChipInfo']),'loadAttemptUid':attempt,'sourceContentUid':digest,'canonicalJsonSha256':report['canonicalJsonSha256'],
                    'ruleFingerprint':self.ruleFingerprint,'decoderSha256':self.decoderSha256,'mapperVersion':'lossless-envelope-v1','topIsList':isinstance(document,list),
                    'loadScope':self.config.get('loadScope','allTests'),'projectionSha256':expectedHash,
                    'targets':{name:{'rows':len(rows),'hash':canonicalHash(rows),'schema':self.store.schemaCache[name]} for name,rows in tables.items()},
                    'sourcePackageUid':packageUid,'sourceMemberChain':json.loads(logical),'sourceFileUid':contentKey([packageUid,json.loads(logical)]),
                    'productRoutingVersion':'BoardSku-sourceMember-v2','productBindings':report.get('productBindings',[])}
                manifest['manifestSha256']=canonicalHash(manifest)
            self.store.insert('operationRecord',[self.store.eventRow(digest,attempt,'loadPermit','allowed',manifest)])
            self.saveContentState(digest,'loading',attempt,report,inputBytes=row['sourceBytes'])
            writeStart=self.store.writeRows
            with self.stage('loading'):
                self.assertFrozenRules();self.store.checkSchemas(manifest['targets'])
                for name,rows in tables.items():self.store.insert(name,rows)
            with self.stage('loadVerifying'):
                readTables={}
                for name,expectedRows in tables.items():
                    actual=self.store.readAttempt(name,attempt)
                    if len(actual)!=len(expectedRows):raise ValueError('Database row count mismatch: '+name)
                    expectedByNode={r.get('testUid',r['boardChipInfoUid']):r for r in expectedRows}
                    if len(expectedByNode)!=len(expectedRows):raise ValueError('Duplicate planned record identity')
                    seen=set()
                    for actualRow in actual:
                        key=actualRow.get('testUid',actualRow['boardChipInfoUid'])
                        if key in seen or key not in expectedByNode:raise ValueError('Unexpected/duplicate database identity')
                        seen.add(key);expected=expectedByNode[key]
                        for field in expected:
                            if field in ['sourceData','structureMeta']:continue
                            if actualRow[field]!=expected[field]:raise ValueError('Database association changed: '+name+'.'+field)
                        restored=validation.restoreEnvelope(actualRow['sourceData'],actualRow['structureMeta'])
                        original=validation.restoreEnvelope(expected['sourceData'],expected['structureMeta'])
                        if canonicalHash(restored)!=canonicalHash(original):raise ValueError('Database field/type/array mismatch: '+name)
                    readTables[name]=actual
                loadedDetails=[r for name,rows in readTables.items() if name!='boardChipInfo' and not name.endswith('_testInfo') for r in rows]
                rebuilt=reconstructVerifiedRows(readTables['boardChipInfo'],loadedDetails,isinstance(document,list))
                if canonicalHash(rebuilt)!=expectedHash:raise ValueError('Database source projection reconstruction mismatch')
            reconciliation={'sourceTests':report['testElementCount'],
                'expectedTests':0 if self.boardOnly else report['testElementCount'],'actualTests':len(loadedDetails),
                'canonicalJsonSha256':canonicalHash(rebuilt),'manifestSha256':manifest['manifestSha256'],
                'targets':{name:len(rows) for name,rows in readTables.items()},'fullReadback':'passed'}
            self.store.insert('validationRecord',[self.store.eventRow(digest,attempt,'reconciliation','passed',reconciliation)])
            with self.stage('publishing'):
                self.assertFrozenRules();self.store.checkSchemas(manifest['targets'])
                self.store.insert('operationRecord',[
                    self.store.eventRow(digest,attempt,'loadReceipt','verified',reconciliation),
                    self.store.eventRow(digest,attempt,'publication','published',{'manifest':manifest,'routes':[] if self.boardOnly else report['routes'],
                        'analysisRestrictions':report['analysisRestrictions']})])
            self.saveContentState(digest,'published',attempt,report,inputBytes=row['sourceBytes'],
                elapsed=time.monotonic()-started,rows=self.store.writeRows-writeStart)
            self.rememberProfile(report,digest)
            self.sessionCounts['published']+=1
        except Exception as error:
            decoderReview=isinstance(error,DecoderCompletenessReview)
            failureStatus='hold' if decoderReview else 'reject' if isinstance(error,SourceDataRejected) else 'failed'
            if failureStatus in ('hold','reject'):
                with contextlib.suppress(Exception):self.store.insert('validationRecord',[self.store.eventRow(digest,attempt,'decodingGate',failureStatus,{'error':str(error)[:3000],'ruleFingerprint':self.ruleFingerprint})])
            self.saveContentState(digest,failureStatus,attempt,error=str(error),inputBytes=row['sourceBytes'],elapsed=time.monotonic()-started)
            with contextlib.suppress(Exception):
                self.store.insert('operationRecord',[self.store.eventRow(digest,attempt,'attemptFailure','failed',{'error':str(error)[:3000],'businessVersionVisible':False})])
            self.sessionCounts[failureStatus]+=1
            print(nowIso(),'verifiedEtlFailure',digest[:16],str(error)[:500],flush=True)
        finally:
            terminal=self.stateDb.execute('SELECT status FROM contentState WHERE sourceContentUid=?',(digest,)).fetchone()
            staged=readJson(self.runtime/'structured/content'/digest/'manifest.json',{})
            if not decoderReview and terminal and terminal[0] in ['published','hold'] and staged.get('validated'):
                (self.runtime/'spool'/(digest+'.mle')).unlink(missing_ok=True)
            self.writeProgress()

    def run(self):
        os.nice(10)
        processed=0
        try:
            # Reuse verified JSON artifacts first, then repair missing decodes.
            work=[(cached,item) for cached in (True,False) for item in self.plan['packages']]
            for cachedPass,item in work:
                if not readJson(self.runtime/'control.json',{'enabled':True}).get('enabled',True):
                    self.writeProgress(status='paused',stage='paused');return 0
                self.writeProgress(currentPackage=Path(item['sourcePath']).name,currentSourcePath=item['sourcePath'],
                    processingPass='cachedJson' if cachedPass else 'missingJson')
                if shutil.disk_usage(DATABASE_ROOT).free<self.config.get('minimumFreeBytes',200*1024**3):
                    self.writeProgress(status='waitingForSpace',stage='resourceWait');return 3
                row=self.legacy.db.execute('SELECT * FROM packageJob WHERE sourcePath=?',(item['sourcePath'],)).fetchone()
                try:
                    oldRow=self.legacySource.execute('SELECT * FROM packageJob WHERE sourcePath=?',(item['sourcePath'],)).fetchone()
                    fileDb=self.legacy.db
                    if row['inventoryComplete']:uid=row['packageUid']
                    elif oldRow and oldRow['inventoryComplete']:
                        uid=oldRow['packageUid'];fileDb=self.legacySource
                    elif cachedPass:
                        continue
                    else:
                        with self.stage('inventory'):
                            self.legacy.packageExpanded=0
                            uid=self.legacy.inventoryPackage(item,row)
                    mles=fileDb.execute('''SELECT m.*,MIN(s.memberChain) logical FROM sourceFile s
                       JOIN mleContent m ON s.sha256=m.sha256 WHERE s.packageUid=? AND s.isMle=1
                       GROUP BY m.sha256 ORDER BY MIN(s.rowid)''',(uid,)).fetchall()
                    self.store.insert('operationRecord',[self.store.eventRow(item.get('sourceSha256') or contentKey(item['sourcePath']),str(uuid.UUID(int=0)),
                        'sourcePackage','inventoried',{'packageUid':uid,'sourcePath':item['sourcePath'],'sourceBytes':item['sourceBytes'],
                        'mleContents':len(mles),'emptyOrNoMle':not bool(mles)})])
                    self.recordSourceReferences(fileDb,uid,item)
                    for mle in mles:
                        if not readJson(self.runtime/'control.json',{'enabled':True}).get('enabled',True):
                            self.writeProgress(status='paused',stage='paused');return 0
                        if fileHash(HERE/'mleParser.py')!=self.parserFingerprint or fileHash(HERE/'mleValidation.py')!=self.validatorFingerprint or canonicalHash(readJson(self.runtime/'rules.json',{'version':1,'approvedReviews':[]}))!=canonicalHash(self.policy):
                            self.writeProgress(status='reloadRequired',stage='ruleReload');return 4
                        previous=self.stateDb.execute('SELECT status,ruleFingerprint,error FROM contentState WHERE sourceContentUid=?',(mle['sha256'],)).fetchone()
                        if not self.contentNeedsProcessing(previous):continue
                        ready=any(readJson(folder/mle['sha256']/'manifest.json',{}).get('validated')
                            for folder in (self.runtime/'structured/content',Path(self.config['legacyOutput'])/'content'))
                        if cachedPass!=ready:continue
                        self.process(mle,uid,mle['logical']);processed+=1
                        if self.limit and processed>=self.limit:
                            self.writeProgress(status='batchLimitReached',stage='idle');return 0
                    self.writeProgress(packagesVisited=self.state.get('packagesVisited',0)+1)
                except EtlResourceWait as error:
                    self.legacy.db.commit()
                    for temporary in self.legacy.tempRoot.iterdir():
                        if temporary.is_file() and re.fullmatch(r'[0-9a-f]{32}\.(bin|mle)',temporary.name):temporary.unlink()
                    self.writeProgress(status='waitingForSpace',stage='resourceWait',error=str(error));return 3
                except Exception as error:
                    self.store.insert('operationRecord',[self.store.eventRow(contentKey(item['sourcePath']),str(uuid.UUID(int=0)),
                        'sourceFailure','failed',{'sourcePath':item['sourcePath'],'error':str(error)[:2500]})])
                    self.writeProgress(lastPackageError=str(error)[:2000])
            self.writeProgress(status='completedWithReview' if any(self.state.get('counts',{}).get(k) for k in ['hold','reject','failed']) else 'complete',stage='finished')
            return 0
        except BaseException as error:
            self.writeProgress(status='interrupted',stage='interrupted',error=str(error)[:2000]);raise
        finally:
            self.legacy.db.close();self.legacySource.close();self.stateDb.close()

def setupVerifiedDatabase():
    """Independent user service; no sudo, existing MySQL changes, or external listener."""
    import secrets
    runtime=VERIFIED_RUNTIME
    runtime.mkdir(parents=True,exist_ok=True)
    configPath=runtime/'clickhouse.json'
    if configPath.exists():config=readJson(configPath)
    else:
        config={'url':'http://127.0.0.1:18123','database':'TeslaProduct','user':'mleEtl',
            'password':secrets.token_urlsafe(32),'runtime':str(runtime),
            'legacyRuntime':str(DEFAULT_RUNTIME),'legacyOutput':str(DEFAULT_OUTPUT),
            'allowedMonths':[202611],'minimumFreeBytes':200*1024**3}
        atomicJson(configPath,config);configPath.chmod(0o600)
    xml=runtime/'clickhouseConfig.xml'
    passwordHash=hashlib.sha256(config['password'].encode()).hexdigest()
    xml.write_text('<clickhouse><logger><level>warning</level><log>'+str(runtime/'clickhouse.log')+'</log><errorlog>'+str(runtime/'clickhouse.error.log')+'</errorlog><size>50M</size><count>3</count></logger><path>/data/Database/</path><tmp_path>/data/Database/tmp/</tmp_path><user_files_path>/data/Database/user_files/</user_files_path><format_schema_path>/data/Database/format_schemas/</format_schema_path><listen_host>127.0.0.1</listen_host><http_port>18123</http_port><tcp_port>19000</tcp_port><max_connections>64</max_connections><max_concurrent_queries>8</max_concurrent_queries><max_server_memory_usage>12884901888</max_server_memory_usage><background_pool_size>4</background_pool_size><background_merges_mutations_concurrency_ratio>2</background_merges_mutations_concurrency_ratio><background_schedule_pool_size>8</background_schedule_pool_size><background_move_pool_size>2</background_move_pool_size><mark_cache_size>268435456</mark_cache_size><profiles><default><max_threads>4</max_threads><max_memory_usage>6442450944</max_memory_usage><max_execution_time>180</max_execution_time><output_format_json_quote_64bit_integers>0</output_format_json_quote_64bit_integers><input_format_json_read_numbers_as_strings>0</input_format_json_read_numbers_as_strings><input_format_try_infer_dates>0</input_format_try_infer_dates><input_format_try_infer_datetimes>0</input_format_try_infer_datetimes><date_time_input_format>best_effort</date_time_input_format></default></profiles><users><mleEtl><password_sha256_hex>'+passwordHash+'</password_sha256_hex><networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota><access_management>1</access_management></mleEtl></users><quotas><default><interval><duration>3600</duration><queries>0</queries><errors>0</errors><result_rows>0</result_rows><read_rows>0</read_rows><execution_time>0</execution_time></interval></default></quotas><merge_tree><number_of_free_entries_in_pool_to_lower_max_size_of_merge>0</number_of_free_entries_in_pool_to_lower_max_size_of_merge><number_of_free_entries_in_pool_to_execute_mutation>0</number_of_free_entries_in_pool_to_execute_mutation><number_of_free_entries_in_pool_to_execute_optimize_entire_partition>0</number_of_free_entries_in_pool_to_execute_optimize_entire_partition></merge_tree></clickhouse>')
    xml.chmod(0o600)
    unit=Path.home()/'.config/systemd/user/teslaClickHouse.service';unit.parent.mkdir(parents=True,exist_ok=True)
    unit.write_text('[Unit]\nDescription=TeslaProduct local ClickHouse\n[Service]\nType=simple\nExecStart=/home/tesla_product/.local/share/teslaProduct/clickhouse/clickhouse server --config-file='+str(xml)+'\nRestart=on-failure\nRestartSec=10\nNice=10\nIOSchedulingClass=idle\n[Install]\nWantedBy=default.target\n')
    environment=dict(os.environ)
    environment.setdefault('XDG_RUNTIME_DIR','/run/user/'+str(os.getuid()))
    environment.setdefault('DBUS_SESSION_BUS_ADDRESS','unix:path='+environment['XDG_RUNTIME_DIR']+'/bus')
    for args in [['systemctl','--user','daemon-reload'],['systemctl','--user','enable','teslaClickHouse.service'],['systemctl','--user','restart','teslaClickHouse.service']]:
        result=subprocess.run(args,env=environment,capture_output=True,text=True,timeout=20)
        if result.returncode:raise RuntimeError(result.stderr[-1000:])
    if not (runtime/'rules.json').exists():atomicJson(runtime/'rules.json',{'version':1,'approvedReviews':[]})
    store=ClickHouseStore(config)
    for attempt in range(20):
        try:
            version=store.query('SELECT version() AS version')
            store.ensureSchema();print(jsonText({'database':'TeslaProduct','version':version,'dataRoot':str(DATABASE_ROOT),'listen':'127.0.0.1:18123'}));return
        except Exception:
            if attempt==19:raise
            time.sleep(1)

def verifiedMain(argv):
    parser=argparse.ArgumentParser(description='Validated, resumable November 1 ClickHouse ETL')
    parser.add_argument('mode',choices=['etlSetup','etlRun','etlStatus','etlQuery','etlSelfTest'])
    parser.add_argument('--config',type=Path,default=VERIFIED_RUNTIME/'clickhouse.json')
    parser.add_argument('--limit',type=int)
    parser.add_argument('--kind',choices=['files','tests'],default='files')
    parser.add_argument('--file-uid',default='')
    parser.add_argument('--page',type=int,default=1)
    args=parser.parse_args(argv)
    if args.mode=='etlSetup':setupVerifiedDatabase();return 0
    if args.mode=='etlSelfTest':
        import mleValidation as validation
        validation.selfTest()
        value=[{'ReportVersion':69,'ModsRuns':[{'RunId':0,'Tests':[]}, {'RunId':0}]}, {'ReportVersion':69}]
        report={'routes':[]}
        tables=assembleVerifiedRows(value,report,contentKey(value),str(uuid.uuid4()))
        restored=reconstructVerifiedRows(tables['boardChipInfo'],[],True)
        assert canonicalHash(restored)==canonicalHash(value)
        fixture=validation.strictLoad('/data/zip/mleStructured/2026-11-01/sampleJson/nov01-gc19/036_fusing_mode_6.json')
        digest=canonicalHash(fixture);r=validation.analyzeDocument(fixture,digest)
        assert r['testElementCount']==12 and len(r['routes'])==12 and r['gateDecision']=='hold'
        assert all(i['ruleUid']=='SUBSYSTEM_STATUS_SCOPE_REVIEW' for i in r['issues'])
        # In-memory approval fixture only; never written to the runtime policy or business database.
        policy={'approvedReviews':[dict(approved=True,sourceContentUid=digest,ruleUid=i['ruleUid'],evidenceSha256=i['evidenceSha256'],reviewer='selfTest fixture',reason='Codec/approval regression only',reviewUid=str(uuid.uuid4())) for i in r['issues']]}
        assert validation.analyzeDocument(fixture,digest,policy=policy)['gateDecision']=='allow'
        assert validation.analyzeDocument(fixture,'0'*64,policy=policy)['gateDecision']=='hold'
        tables=assembleVerifiedRows(fixture,r,digest,str(uuid.uuid4()))
        detailRows=[row for name,rows in tables.items() if name!='boardChipInfo' and not name.endswith('_testInfo') for row in rows]
        assert len(detailRows)==12
        assert canonicalHash(reconstructVerifiedRows(tables['boardChipInfo'],detailRows,True))==digest
        assert validation.analyzeDocument([],canonicalHash([]))['gateDecision']=='hold'
        print('ETL selfTest passed: real 12-test coverage, scope evidence, approval boundaries, all fields reconstructed, missing/empty containers, no fabricated tests');return 0
    config=readJson(args.config)
    if not config:raise SystemExit('Database configuration not prepared; run etlSetup after directory authorization')
    runtime=Path(config['runtime']);runtime.mkdir(parents=True,exist_ok=True)
    if args.mode=='etlStatus':
        print(json.dumps(readJson(runtime/'progress.json',{}),ensure_ascii=False,indent=2));return 0
    if args.mode=='etlQuery':return verifiedQuery(config,args.kind,args.page,args.file_uid)
    control=readJson(runtime/'control.json',{})
    if control.get('loadScope')=='boardChipInfo':config={**config,'loadScope':'boardChipInfo'}
    # The public-only loader can reuse completed Parquet while the separate legacy decoder runs.
    with contextlib.ExitStack() as locks:
        lock=locks.enter_context((runtime/'finalWriter.lock').open('a'))
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise SystemExit('Verified worker already owns this scope')
        if config.get('loadScope')!='boardChipInfo':
            decodeLock=locks.enter_context((runtime/'verifiedWorker.lock').open('a'))
            try:fcntl.flock(decodeLock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:raise SystemExit('Decode-only worker already owns the full-load scope')
        return VerifiedMleEtl(config,args.limit).run()

def verifiedQuery(config,kind,page,fileUid):
    """Read-only fixed queries for the existing dashboard; no arbitrary SQL accepted."""
    if not 1<=page<=1000000:raise ValueError('Invalid page')
    store=ClickHouseStore(config);offset=(page-1)*10
    pub="SELECT sourceContentUid,argMax(tuple(loadAttemptUid,status,details),recordSeq) AS p FROM "+store.fullName('operationRecord')+" WHERE recordType='publication' GROUP BY sourceContentUid"
    published="SELECT sourceContentUid,tupleElement(p,1) loadAttemptUid,tupleElement(p,3) details FROM ("+pub+") WHERE tupleElement(p,2)='published'"
    if kind=='files':
        count=store.query('SELECT count() n FROM ('+published+')')[0]['n']
        rows=store.query('SELECT sourceContentUid,loadAttemptUid,details FROM ('+published+') ORDER BY sourceContentUid LIMIT '+str(offset)+',10')
        result=[]
        for row in rows:
            manifest=row['details']['manifest'];routes=row['details'].get('routes',[])
            chain=manifest.get('sourceMemberChain',[])
            result.append({'fileUid':row['sourceContentUid'],'sha256':row['sourceContentUid'],
                'packageUid':manifest.get('sourcePackageUid',''),'packageName':'Published / verified',
                'mleName':chain[-1]['name'].split('/')[-1] if chain else 'MLE','name':chain[-1]['name'] if chain else 'MLE',
                'sourcePath':manifest.get('sourcePath',''),'memberChain':jsonText(chain),'runs':manifest.get('runCount',len({(r['documentIndex'],r['runIndex']) for r in routes})),
                'tests':len(routes),'outputBytes':0})
        print(jsonText({'kind':'files','page':page,'pageSize':10,'total':count,'rows':result,'queriedAt':nowIso(),'engine':'ClickHouse · published only'}));return 0
    if not re.fullmatch('[a-f0-9]{64}',fileUid):raise ValueError('Invalid MLE identifier')
    records=store.query('SELECT * FROM ('+published+') WHERE sourceContentUid={uid:String}',{'param_uid':fileUid})
    if not records:raise ValueError('Published content not found')
    record=records[0];routes=record['details'].get('routes',[]);selected=routes[offset:offset+10];rows=[]
    import mleValidation as validation
    loaded={}
    grouped=collections.defaultdict(list)
    for route in selected:grouped[route['detailTable']].append(route)
    for table,group in grouped.items():
        parameters={'param_attempt':record['loadAttemptUid']}
        placeholders=[]
        for index,route in enumerate(group):
            parameters['param_uid'+str(index)]=route['testUid']
            placeholders.append('{uid'+str(index)+':String}')
        data=store.query('SELECT testUid,sourceData.^value.Info AS infoPayload,sourceData.^value.Results AS resultPayload,structureMeta FROM '+store.fullName(table)+
            ' WHERE loadAttemptUid={attempt:UUID} AND testUid IN ('+','.join(placeholders)+')',parameters)
        if len(data)!=len(group):raise ValueError('Published test cardinality changed')
        for item in data:
            tree=json.loads(zlib.decompress(base64.b64decode(item['structureMeta'])))
            selectedTree=['o',[[key,spec] for key,spec in tree[1] if key in ['Info','Results']]]
            payload={'value':{}}
            for key,field in [('Info','infoPayload'),('Results','resultPayload')]:
                if any(k==key for k,_ in selectedTree[1]):payload['value'][validation.encodeKey(key)]=item[field]
            shape=base64.b64encode(zlib.compress(jsonText(selectedTree).encode())).decode()
            loaded[item['testUid']]=validation.restoreEnvelope(payload,shape)
    for route in selected:
        test=loaded[route['testUid']];info=test.get('Info') if isinstance(test.get('Info'),dict) else {};results=test.get('Results') if isinstance(test.get('Results'),dict) else {}
        rows.append({'testUid':route['testUid'],'documentIndex':route['documentIndex'],'runIndex':route['runIndex'],
            'testIndex':route['testIndex'],'testSeq':info.get('TestSeq'),'testName':info.get('Name'),
            'gpuIndex':info.get('Gpu'),'rc':results.get('Rc'),'rcText':results.get('RcText'),'durationUs':results.get('DurationUs')})
    runs=[]
    contexts=store.query('SELECT documentIndex,runIndex,sourceData,structureMeta FROM '+store.fullName('boardChipInfo')+
        ' WHERE loadAttemptUid={attempt:UUID} AND sourceContentUid={uid:String}',
        {'param_attempt':record['loadAttemptUid'],'param_uid':fileUid})
    for row in contexts:
        if row['runIndex']<0:continue
        context=validation.restoreEnvelope(row['sourceData'],row['structureMeta']);run=context['ModsRun']
        final=run.get('FinalRcData',{}) if isinstance(run.get('FinalRcData'),dict) else {}
        runs.append({'documentIndex':row['documentIndex'],'runIndex':row['runIndex'],
            'rawRunId':run.get('RunId'),'testCount':sum(r['documentIndex']==row['documentIndex'] and r['runIndex']==row['runIndex'] for r in routes),
            'finalRc':final.get('RcNumber'),'finalRcText':final.get('RcText')})
    chain=record['details']['manifest'].get('sourceMemberChain',[])
    sourcePath=record['details']['manifest'].get('sourcePath','')
    print(jsonText({'kind':'tests','page':page,'pageSize':10,'total':len(routes),'rows':rows,
        'runs':runs,'source':{'name':chain[-1]['name'] if chain else 'MLE','sourcePath':sourcePath,'packageUid':record['details']['manifest'].get('sourcePackageUid',''),
        'fileUid':fileUid,'sourceFileUid':record['details']['manifest'].get('sourceFileUid',''),'sha256':fileUid,'memberChain':jsonText(chain)},'engine':'ClickHouse · full readback verified','queriedAt':nowIso()}))
    return 0



# ================= Ordered MODS / Tests ingestion =================
"""Load product MODS runs and tests from verified November 1 MLE artifacts."""

import argparse
import base64
import collections
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
import contextlib
from datetime import datetime, timezone
import fcntl
from itertools import islice
import json
import multiprocessing
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
import threading
import uuid
import zlib

from mleValidation import encodeKey, packEnvelope, restoreEnvelope


RUNTIME = VERIFIED_RUNTIME / 'testModsInfo'
SOURCE_DATE = '2026-11-01'
PRODUCT = 'G520'
VERSION = 'test-mods-info-v1'
TEST_PRODUCTS = ('G548', 'G525', 'G540', 'G558', 'G550', 'G153', 'G190', 'G193', 'G172', 'G147', 'G535')
TEST_PRODUCT_VERSION = 'product-test-info-v1'
RUN_FIELDS = {
    'RunId', 'MleMode', 'CommandLine', 'ModsHeader', 'Units', 'Tests',
    'GpuSummary', 'DeviceSummary', 'FinalRcData',
}
LINK_COLUMNS = {
    'runUid': 'String',
    'boardChipInfoUid': 'String',
    'boardLoadAttemptUid': 'UUID',
    'loadAttemptUid': 'UUID',
    'sourceContentUid': 'String',
    'documentIndex': 'UInt32',
    'runIndex': 'Int32',
    'partitionMonth': 'UInt32',
}
RUN_COLUMNS = {
    **LINK_COLUMNS,
    'RunId': 'Nullable(Int64)',
    'MleMode': 'Nullable(Int64)',
    'Script': 'Nullable(String)',
    'ScriptArgs': 'Nullable(String)',
    'ModsHeader': (
        'Array(Tuple(HeaderIndex UInt32, GpuName Nullable(String), '
        'Product Nullable(String), Data JSON, structureMeta String))'
    ),
    'Units': 'Map(String, String)',
    'sourceData': 'JSON',
    'structureMeta': 'String',
}
TEST_INFO_SCALARS = {
    'Name': 'LowCardinality(Nullable(String))',
    'Num': 'Nullable(Int64)',
    'ParentNum': 'Nullable(Int64)',
    'TestSeq': 'Nullable(Int64)',
    'ParentTestSeq': 'Nullable(Int64)',
    'Gpu': 'Nullable(Int64)',
    'Device_Key': 'Nullable(Int64)',
    'StartingPState': 'Nullable(String)',
}
PSTATE_FIELDS = {
    'ClkGpc': 'Float64', 'ClkM': 'Float64', 'ClkNvd': 'Float64', 'ClkPexGen': 'Int64',
    'ClkPwr': 'Float64', 'ClkSys': 'Float64', 'ClkXbar': 'Float64',
    'MSVDD': 'Float64', 'NVVDD': 'Float64', 'PcieSpeed': 'Float64',
}
PEX_FIELDS = {
    'ActualBwKbps': 'Int64', 'ExpectedPercent': 'Float64', 'LinkWidth': 'Int64',
    'PexGen': 'String', 'TheoreticalBwKbps': 'Int64',
}
PEX_ARRAY_PATH = ('Info', 'PexBandwidthInfo')
IST_OBJECT_ARRAYS = {
    ('Info', 'ISTTestInfo', 'StartTemperature'): (
        'ISTTestInfo_StartTemperature', {'Sensor': 'String', 'TempMc': 'Int64'},
    ),
    ('Info', 'ISTTestInfo', 'Voltage'): (
        'ISTTestInfo_Voltage', {'Domain': 'String', 'VoltageMv': 'Int64'},
    ),
}
TEST_OBJECT_ARRAYS = {PEX_ARRAY_PATH: ('PexBandwidthInfo', PEX_FIELDS), **IST_OBJECT_ARRAYS}


def objectArrayType(fields):
    members = ', '.join(f'{key} Nullable({kind})' for key, kind in fields.items())
    return f'Array(Tuple({members}))'


TEST_OBJECT_ARRAY_TYPES = {objectArrayType(fields): fields for _, fields in TEST_OBJECT_ARRAYS.values()}
PEX_ARRAY_TYPE = objectArrayType(PEX_FIELDS)
PEX_JSON_ARRAY_TYPE = 'Array(JSON)'
PEX_SPLIT_COLUMNS = {f'PexBandwidthInfo_{key}': f'Array(Nullable({kind}))' for key, kind in PEX_FIELDS.items()}
PEX_POSITIONS_COLUMN = 'PexBandwidthInfoPositions'
TEST_RUN_TIME_COLUMNS = {
    'RunStartAtUtc': "Nullable(DateTime64(6, 'UTC'))",
    'RunEndAtUtc': "Nullable(DateTime64(6, 'UTC'))",
}
TEST_COLUMNS = {
    **LINK_COLUMNS,
    'testUid': 'String',
    'testIndex': 'UInt32',
    'BoardSku': 'LowCardinality(String)',
    **TEST_INFO_SCALARS,
    **{f'PStateTargets_{key}': f'Nullable({kind})' for key, kind in PSTATE_FIELDS.items()},
    'PexBandwidthInfo': PEX_ARRAY_TYPE,
    'StartTimeUs': 'Nullable(Int64)',
    'EndTimeUs': 'Nullable(Int64)',
    'Rc': 'Nullable(Int64)',
    'RcText': 'Nullable(String)',
    'DurationUs': 'Nullable(Int64)',
    **TEST_RUN_TIME_COLUMNS,
    'Data': 'JSON',
    'Results': 'JSON',
    'sourceData': 'JSON',
    'structureMeta': 'String',
}
SCHEMAS = {
    PRODUCT + '_ModsRuns': (RUN_COLUMNS, ('runUid', 'loadAttemptUid')),
    PRODUCT + '_testInfo': (TEST_COLUMNS, ('runUid', 'loadAttemptUid', 'testIndex', 'testUid')),
}
SCRIPT = Path(__file__).resolve()


class ReviewRequired(ValueError):
    """A source or association cannot be published without review."""


class DetailLoadPaused(RuntimeError):
    """An explicitly paused projection must not be recreated or refilled."""


def checkedStore():
    config = readJson(VERIFIED_RUNTIME / 'clickhouse.json')
    if not isinstance(config, dict) or config.get('database') != 'TeslaProduct':
        raise RuntimeError('TeslaProduct ClickHouse configuration is unavailable')
    return ClickHouseStore({**config, 'requestTimeoutSeconds': 35})


def tableSchema(store, name):
    return store.query(
        'SELECT name, type FROM system.columns '
        'WHERE database={database:String} AND table={table:String} ORDER BY position',
        {'param_database': store.database, 'param_table': name},
    )


def checkTable(store, name):
    actual = {r['name']: r['type'] for r in tableSchema(store, name)}
    if not actual:
        return False
    columns, order = SCHEMAS[name]
    mismatches = [
        key for key, value in columns.items()
        if re.sub(r'\s+', '', actual.get(key, '')) != re.sub(r'\s+', '', value)
    ]
    table = store.query(
        'SELECT engine, partition_key, sorting_key FROM system.tables '
        'WHERE database={database:String} AND name={table:String}',
        {'param_database': store.database, 'param_table': name},
    )[0]
    if (mismatches or (name.endswith('_testInfo') and 'Info' in actual)
            or table['engine'] != 'MergeTree' or table['partition_key'] != ''
            or re.sub(r'[\s()]', '', table['sorting_key']) != ','.join(order)):
        raise RuntimeError(f'Incompatible existing table {name}: {mismatches or table}')
    return True


def createTable(store, name, columns, order):
    definitions = [f'{store.identifier(key)} {kind}' for key, kind in columns.items()]
    if 'PexBandwidthInfo' in columns:
        definitions.extend(
            f'PexBandwidthInfo_{key} Array(Nullable({kind})) ALIAS arrayMap(entry -> entry.{key}, PexBandwidthInfo)'
            for key, kind in PEX_FIELDS.items()
        )
    store.request(
        f'CREATE TABLE IF NOT EXISTS {store.fullName(name)} ({", ".join(definitions)}) '
        f"ENGINE=MergeTree ORDER BY ({', '.join(order)}) "
        'SETTINGS non_replicated_deduplication_window=4096'
    )


def createTables(store):
    # Check both existing tables before changing either one.
    missing = [name for name in SCHEMAS if not checkTable(store, name)]
    for name in missing:
        createTable(store, name, *SCHEMAS[name])
        if not checkTable(store, name):
            raise RuntimeError(f'Table {name} was not created')
    return missing


def objectOrEmpty(value):
    return value if isinstance(value, dict) else {}


def originalText(value):
    return value if isinstance(value, str) else None


def originalInteger(value):
    return value if type(value) is int and -(2**63) <= value < 2**63 else None


def infoObject(value, allowed, path):
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ReviewRequired(f'{path} is not an object')
    unknown = value.keys() - allowed
    if unknown:
        raise ReviewRequired(f'Unregistered {path} fields: {", ".join(sorted(unknown))}')
    return value


def infoScalar(value, kind, path):
    if value is None:
        return None
    if kind == 'String' and isinstance(value, str):
        return value
    if kind == 'Bool' and type(value) is bool:
        return value
    if kind == 'Int64' and originalInteger(value) is not None:
        return value
    if kind == 'Float64' and type(value) in (int, float):
        if type(value) is float or abs(value) <= 2**53:
            return float(value)
    raise ReviewRequired(f'{path} cannot be stored as {kind} without losing data')


def readObjectArray(value, fields, path):
    if value is not None and not isinstance(value, list):
        raise ReviewRequired(f'{path} is not an array')
    entries = [infoObject(entry, fields.keys(), f'{path}[]') for entry in value or []]
    return [
        {key: infoScalar(entry.get(key), kind, f'{path}[].{key}') for key, kind in fields.items()}
        for entry in entries
    ]


def deduplicateObjects(entries, fields=None):
    positions, unique, indices = [], [], {}
    for entry in entries:
        key = canonicalHash(entry) if fields is None else tuple(entry[field] for field in fields)
        if key not in indices:
            unique.append(entry)
            indices[key] = len(unique)
        positions.append(indices[key])
    return unique, positions if len(unique) < len(entries) else []


def splitTestInfo(value):
    info = infoObject(value, TEST_INFO_SCALARS.keys() | {'PStateTargets', 'PexBandwidthInfo'}, 'Tests.Info')
    pstate = infoObject(info.get('PStateTargets'), PSTATE_FIELDS.keys(), 'Tests.Info.PStateTargets')
    return {
        **{key: infoScalar(info.get(key), 'String' if key in ('Name', 'StartingPState') else 'Int64', f'Tests.Info.{key}')
           for key in TEST_INFO_SCALARS},
        **{f'PStateTargets_{key}': infoScalar(pstate.get(key), kind, f'Tests.Info.PStateTargets.{key}')
           for key, kind in PSTATE_FIELDS.items()},
        'PexBandwidthInfo': readObjectArray(info.get('PexBandwidthInfo'), PEX_FIELDS, 'Tests.Info.PexBandwidthInfo'),
    }


def unitPaths(value, path=()):
    if isinstance(value, dict):
        for key, child in value.items():
            if key == 'Unit' and path and isinstance(child, str):
                yield '.'.join(part.replace('\\', '\\\\').replace('.', '\\.') for part in path), child
            else:
                yield from unitPaths(child, (*path, key))


def testColumns(base, sku, testIndex, test):
    if not isinstance(test, dict):
        raise ReviewRequired('A Tests element is not an object')
    data, result = (objectOrEmpty(test.get(key)) for key in ('Data', 'Results'))
    payload, shape = packEnvelope(test)
    fields = payload['value']
    sections = {
        key: fields.pop(key)
        for key in ('Data', 'Results') if isinstance(fields.get(key), dict)
    }
    fields.pop('Info', None)
    return {
        **base,
        'testUid': contentKey([base['runUid'], 'test', testIndex]),
        'testIndex': testIndex, 'BoardSku': sku,
        **splitTestInfo(test.get('Info')),
        'StartTimeUs': originalInteger(data.get('StartTimeUs')),
        'EndTimeUs': originalInteger(data.get('EndTimeUs')),
        'Rc': originalInteger(result.get('Rc')), 'RcText': originalText(result.get('RcText')),
        'DurationUs': originalInteger(result.get('DurationUs')),
        **{k: sections.get(k, {}) for k in ('Data', 'Results')},
        'sourceData': payload, 'structureMeta': shape,
    }


def testRunTimes(board, run, test):
    times = {key: board[key] for key in TEST_RUN_TIME_COLUMNS}
    if all(value is not None for value in times.values()):
        return times
    info = objectOrEmpty(objectOrEmpty(test).get('Info'))
    device = info.get('Gpu'), info.get('Device_Key')
    summaries = run.get('GpuSummary')
    if not all(type(value) is int for value in device) or not isinstance(summaries, list):
        return times
    intervals = set()
    for summary in summaries:
        if not isinstance(summary, dict):
            continue
        identity = summary.get('Gpu'), summary.get('Device_Key')
        if identity != device or any(type(value) is not int for value in identity):
            continue
        try:
            start = datetime.fromisoformat(summary['StartTime'])
            end = datetime.fromisoformat(summary['EndTime'])
            if start.tzinfo is not None and end.tzinfo is not None and start <= end:
                intervals.add((start.astimezone(timezone.utc), end.astimezone(timezone.utc)))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    if len(intervals) == 1:
        start, end = next(iter(intervals))
        return {
            'RunStartAtUtc': start.strftime('%Y-%m-%d %H:%M:%S.%f'),
            'RunEndAtUtc': end.strftime('%Y-%m-%d %H:%M:%S.%f'),
        }
    return times


def restoreTest(row):
    fields = dict(row['sourceData'].get('value', {}))
    fields.update({k: row[k] for k in ('Data', 'Results') if row[k]})
    if 'Info' in row:
        if row['Info']:
            fields['Info'] = row['Info']
    else:
        info = {key: row[key] for key in TEST_INFO_SCALARS if row[key] is not None}
        pstate = {key: row[f'PStateTargets_{key}'] for key in PSTATE_FIELDS
                  if row[f'PStateTargets_{key}'] is not None}
        if pstate:
            info['PStateTargets'] = pstate
        bandwidth = row.get('PexBandwidthInfo')
        if bandwidth is None:
            bandwidth = [dict(zip(PEX_FIELDS, entry, strict=True))
                         for entry in zip(*(row[f'PexBandwidthInfo_{key}'] for key in PEX_FIELDS), strict=True)]
        entries = {
            f'i{index}': {key: val for key, val in entry.items() if val is not None}
            for index, entry in enumerate(bandwidth)
        }
        if any(entries.values()):
            info['PexBandwidthInfo'] = entries
        else:
            tree = json.loads(zlib.decompress(base64.b64decode(row['structureMeta'])))
            infoTree = dict(tree[1]).get('Info')
            if isinstance(infoTree, list) and infoTree[0] == 'o':
                pexTree = dict(infoTree[1]).get('PexBandwidthInfo')
                if isinstance(pexTree, list) and pexTree[0] == 's':
                    info['PexBandwidthInfo'] = {'length': pexTree[1]}
                elif entries:
                    info['PexBandwidthInfo'] = entries
        if info:
            fields['Info'] = info
    return restoreEnvelope({'value': fields}, row['structureMeta'])


def headerColumns(run, board):
    headers = run.get('ModsHeader')
    if not isinstance(headers, list):
        return []
    common = {
        'Gpu': 'Gpu', 'Device_Key': 'Device_Key', 'ProdSerialNum': 'SN',
        'ChipName': 'Chip', 'BoardInfo': 'BoardSku',
    }
    result = []
    for index, header in enumerate(headers):
        if not isinstance(header, dict):
            raise ReviewRequired('A ModsHeader element is not an object')
        residual = dict(header)
        if len(headers) == 1:
            for key, field in common.items():
                value = board.get(field)
                if value is not None and type(header.get(key)) is type(value) and header[key] == value:
                    residual.pop(key)
        values, shape = packEnvelope(residual)
        result.append({
            'HeaderIndex': index, 'GpuName': originalText(header.get('GpuName')),
            'Product': originalText(header.get('Product')), 'Data': values,
            'structureMeta': shape,
        })
    return result


def runColumns(base, run, board):
    command = objectOrEmpty(run.get('CommandLine'))
    residual = {k: v for k, v in run.items() if k not in RUN_FIELDS}
    # Preserve the Tests field's presence, original kind, and length independently
    # of the public-table projection, which deliberately omits the test elements.
    shape = {'Extra': residual}
    if 'Tests' in run:
        shape['Tests'] = [None] * len(run['Tests']) if isinstance(run['Tests'], list) else run['Tests']
    shape['CommandLineExtra'] = {k: v for k, v in command.items() if k not in ('Script', 'ScriptArgs')}
    payload, metadata = packEnvelope(shape)
    return {
        **base,
        'RunId': originalInteger(run.get('RunId')), 'MleMode': originalInteger(run.get('MleMode')),
        'Script': originalText(command.get('Script')), 'ScriptArgs': originalText(command.get('ScriptArgs')),
        'ModsHeader': headerColumns(run, board), 'Units': dict(unitPaths(run.get('Units'))),
        'sourceData': payload, 'structureMeta': metadata,
    }


def verifiedDocument(config, digest, originalHash):
    paths = (VERIFIED_RUNTIME / 'structured/content', Path(config['legacyOutput']) / 'content')
    for root in paths:
        path = root / digest
        manifest = readJson(path / 'manifest.json', {})
        if manifest.get('validated') and manifest.get('mleSha256') == digest:
            try:
                assertDecoderCompleteness(manifest.get('stats', {}).get('decoderDiagnostics', ''))
            except DecoderCompletenessReview as error:
                raise ReviewRequired(str(error)) from error
            document = restoreFacts(path)
            if canonicalHash(document) != originalHash or originalHash != manifest.get('canonicalJsonSha256'):
                raise ReviewRequired('Decoded document hash differs from the published source')
            return document
    raise FileNotFoundError('Verified decoded artifact is not present')


def promoteObjects(store, ledger, rows):
    table = PRODUCT + '_ModsRuns'
    added = {}
    for runRow, run in rows:
        for key, value in run.items():
            if key in RUN_FIELDS or key.lower() in {k.lower() for k in RUN_COLUMNS}:
                continue
            kind = 'object' if isinstance(value, dict) else (
                'object array' if isinstance(value, list) and value and all(isinstance(x, dict) for x in value) else None
            )
            registered = ledger.execute('SELECT kind FROM runObject WHERE name=?', (key,)).fetchone()
            if registered and kind != registered[0] and value not in (None, []):
                raise ReviewRequired(f'Top-level object changed shape: {key}')
            if not kind or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}', key):
                continue
            if not registered:
                name = store.identifier(key)
                store.request(f'ALTER TABLE {store.fullName(table)} ADD COLUMN IF NOT EXISTS {name} JSON')
                types = {r['name']: r['type'] for r in tableSchema(store, table)}
                if types.get(key) != 'JSON':
                    raise ReviewRequired(f'Existing run object column has a different type: {key}')
                ledger.execute('INSERT INTO runObject VALUES(?, ?)', (key, kind))
                ledger.commit()
            runRow[key] = packEnvelope(value)[0]
            added[key] = kind
    return added


def activePublicRuns(store):
    plan = readJson(VERIFIED_RUNTIME / 'plan.json', {})
    if plan.get('date') != SOURCE_DATE:
        raise RuntimeError('November 1 source plan is unavailable')
    paths = {p['sourcePath'] for p in plan['packages']}
    with contextlib.closing(sqlite3.connect(
        (VERIFIED_RUNTIME / 'verifiedState.sqlite').as_uri() + '?mode=ro', uri=True, timeout=5
    )) as parent:
        published = {
            (uid, attempt): (source, digest)
            for uid, attempt, source, digest in parent.execute(
                "SELECT sourceContentUid,loadAttemptUid,sourcePath,canonicalHash "
                "FROM contentState WHERE status='published' ORDER BY (tests>0) DESC,updatedAt,sourceContentUid"
            ) if digest
        }
    rows = store.query(
        'SELECT sourceContentUid,runUid,boardChipInfoUid,loadAttemptUid,documentIndex,'
        'runIndex,partitionMonth,BoardSku,SN,Chip,Gpu,Device_Key,SourceZIP,'
        'RunStartAtUtc,RunEndAtUtc '
        'FROM TeslaProduct.boardChipInfo WHERE startsWith(BoardSku,{prefix:String}) '
        'AND runIndex>=0 SETTINGS max_threads=2',
        {'param_prefix': PRODUCT + '-'},
    )
    groups = collections.defaultdict(dict)
    selectedSources = {}
    for row in rows:
        key = row['sourceContentUid'], row['loadAttemptUid']
        source = row.pop('SourceZIP')
        known = published.get(key)
        if known and source in paths and known[0] in (source, Path(source).name):
            item = row['documentIndex'], row['runIndex']
            if item in groups[key] and groups[key][item] != row:
                raise ReviewRequired(f'A public run has competing contexts: {row["runUid"]}')
            groups[key][item] = row
            selectedSources[key] = source, known[1]
    return [(key, selectedSources[key], groups[key]) for key in published if key in groups]


def keyedReadback(store, table, rows, parentAttempt):
    if not rows:
        return {}
    fields = sorted(set().union(*(row.keys() for row in rows)))
    identity = 'testUid' if table.endswith('_testInfo') else 'runUid'
    result = store.query(
        'SELECT ' + ','.join(store.identifier(name) for name in fields)
        + ' FROM ' + store.fullName(table) + ' WHERE runUid IN {runs:Array(String)} '
        'AND boardLoadAttemptUid={parent:UUID} AND loadAttemptUid={attempt:UUID} SETTINGS max_threads=2',
        {
            'param_runs': '[' + ','.join("'" + x + "'" for x in sorted({r['runUid'] for r in rows})) + ']',
            'param_parent': parentAttempt, 'param_attempt': rows[0]['loadAttemptUid'],
        },
    )
    if len({row[identity] for row in result}) != len(result):
        raise ReviewRequired(f'Duplicate actual {identity} in {table}')
    return {row[identity]: row for row in result}


def comparableRow(table, row):
    values = dict(row)
    shape = values.pop('structureMeta')
    if table.endswith('_testInfo'):
        values['sourceData'] = restoreTest(row)
        for key in ('Info', 'Data', 'Results', 'PexBandwidthInfo', *PEX_SPLIT_COLUMNS):
            values.pop(key, None)
        for key, kind in PSTATE_FIELDS.items():
            column = f'PStateTargets_{key}'
            if kind == 'Float64' and values[column] is not None:
                values[column] = 0.0 + float(values[column])
    else:
        values['sourceData'] = restoreEnvelope(values['sourceData'], shape)
        values['ModsHeader'] = [
            {
                'HeaderIndex': entry['HeaderIndex'], 'GpuName': entry['GpuName'],
                'Product': entry['Product'],
                'Data': restoreEnvelope(entry['Data'], entry['structureMeta']),
            }
            for entry in values['ModsHeader']
        ]
        for key in values.keys() - RUN_COLUMNS.keys():
            _, objectShape = packEnvelope(values['sourceData']['Extra'][key])
            values[key] = restoreEnvelope(values[key], objectShape)
    return canonicalHash(values)


def matchingRow(table, expected, actual):
    try:
        projected = {key: actual[key] for key in expected}
        return comparableRow(table, expected) == comparableRow(table, projected)
    except (KeyError, ValueError, TypeError):
        return False


def migrateTestInfo(store):
    """Verify the split representation of every existing row before changing table names."""
    name = PRODUCT + '_testInfo'
    with (RUNTIME / 'worker.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError('Stop the test worker before migrating its table') from error
        existing = {entry['name'] for entry in tableSchema(store, name)}
        if 'Info' not in existing:
            if not checkTable(store, name):
                raise RuntimeError(f'{name} does not exist')
            return {'table': name, 'status': 'alreadySplit'}
        unexpected = existing - TEST_COLUMNS.keys() - PEX_SPLIT_COLUMNS.keys() - {'Info'}
        if unexpected:
            raise RuntimeError(f'Migration would omit existing columns: {sorted(unexpected)}')
        columns, order = SCHEMAS[name]
        shadow = name + 'InfoMigration_' + uuid.uuid4().hex[:12]
        createTable(store, shadow, columns, order)
        expected = {}
        countSql = 'SELECT count() AS rows FROM '
        sourceCount = store.query(countSql + store.fullName(name))[0]['rows']
        batchSize = 256
        for offset in range(0, sourceCount, batchSize):
            current = store.query(
                f'SELECT * FROM {store.fullName(name)} ORDER BY {", ".join(order)} '
                f'LIMIT {batchSize} OFFSET {offset}'
            )
            batch = []
            for row in current:
                original = restoreTest(row)
                base = {key: row[key] for key in LINK_COLUMNS}
                base.update({key: row.get(key) for key in TEST_RUN_TIME_COLUMNS})
                projection = testColumns(base, row['BoardSku'], row['testIndex'], original)
                identity = tuple(row[key] for key in order)
                if (tuple(projection[key] for key in order) != identity or identity in expected
                        or canonicalHash(restoreTest(projection)) != canonicalHash(original)):
                    raise ReviewRequired(f'Info split changed source or record identity: {row["testUid"]}')
                expected[identity] = comparableRow(name, projection)
                batch.append(projection)
            store.insert(shadow, batch)
        if len(expected) != sourceCount or store.query(countSql + store.fullName(shadow))[0]['rows'] != sourceCount:
            raise ReviewRequired('New and original test row counts differ')
        for offset in range(0, sourceCount, batchSize):
            current = store.query(
                f'SELECT * FROM {store.fullName(shadow)} ORDER BY {", ".join(order)} '
                f'LIMIT {batchSize} OFFSET {offset}'
            )
            for row in current:
                identity = tuple(row[key] for key in order)
                if expected.pop(identity, None) != comparableRow(name, row):
                    raise ReviewRequired(f'Migrated test differs during readback: {row["testUid"]}')
        if expected or store.query(countSql + store.fullName(name))[0]['rows'] != sourceCount:
            raise ReviewRequired('Test migration did not verify every original record')
        store.request(f'EXCHANGE TABLES {store.fullName(name)} AND {store.fullName(shadow)}')
        if not checkTable(store, name) or store.query(countSql + store.fullName(name))[0]['rows'] != sourceCount:
            raise RuntimeError(f'Check the original table retained as {shadow}')
        store.request(f'DROP TABLE {store.fullName(shadow)}')
        return {'table': name, 'status': 'split', 'verifiedRows': sourceCount,
                'infoColumns': len(TEST_INFO_SCALARS) + len(PSTATE_FIELDS) + len(PEX_FIELDS)}


def writeAndReadback(store, table, rows, parentAttempt):
    if not rows:
        return {}
    identity = 'testUid' if table.endswith('_testInfo') else 'runUid'
    existing = keyedReadback(store, table, rows, parentAttempt)
    expected = {row[identity]: row for row in rows}
    if set(existing) - set(expected) or len(expected) != len(rows):
        raise ReviewRequired(f'Unexpected or duplicate {identity} for {table}')
    for key, actual in existing.items():
        wanted = expected[key]
        if not matchingRow(table, wanted, actual):
            raise ReviewRequired(f'Existing {table} row conflicts with verified replay')
    pending = [row for row in rows if row[identity] not in existing]
    # Different runs can introduce different top-level columns. Group homogeneous writes.
    batches = collections.defaultdict(list)
    for row in pending:
        batches[tuple(sorted(row))].append(row)
    for batch in batches.values():
        store.insert(table, batch)
    values = keyedReadback(store, table, rows, parentAttempt)
    if set(values) != set(expected):
        raise RuntimeError(f'{table} source and readback keys differ')
    for key, actual in values.items():
        if not matchingRow(table, expected[key], actual):
            raise ReviewRequired(f'{table} row changed during storage')
    return values


def loadSource(store, ledger, key, source, boards):
    digest, parent = key
    sourcePath, originalHash = source
    document = verifiedDocument(store.config, digest, originalHash)
    docs = document if isinstance(document, list) else [document]
    attempt = str(uuid.uuid5(uuid.NAMESPACE_URL, contentKey([VERSION, PRODUCT, digest, parent])))
    runRows, testRows, sourceRuns = [], [], {}
    for (di, ri), board in sorted(boards.items()):
        doc, run = docs[di], docs[di]['ModsRuns'][ri]
        listedBoards = doc.get('BoardInfo', [])
        if isinstance(listedBoards, list) and len(listedBoards) > 1:
            raise ReviewRequired('Multiple source boards require an unambiguous per-device public binding')
        if board['runUid'] != contentKey([contentKey([digest, 'document', di]), 'run', ri]):
            raise ReviewRequired('Public run identity differs from the verified source')
        base = {k: board[k] for k in LINK_COLUMNS if k not in ('boardLoadAttemptUid', 'loadAttemptUid')}
        base.update(boardLoadAttemptUid=parent, loadAttemptUid=attempt)
        # Keep invalid or unconfirmed dates out of operational month partitions.
        if not 200001 <= base['partitionMonth'] <= 209912:
            base['partitionMonth'] = 0
        tests = run.get('Tests')
        if tests is not None and not isinstance(tests, list):
            raise ReviewRequired('Tests is neither an array nor null')
        r = runColumns(base, run, board)
        runRows.append((r, run))
        sourceRuns[base['runUid']] = run
        for index, test in enumerate(tests or []):
            testBase = {**base, **testRunTimes(board, run, test)}
            row = testColumns(testBase, board['BoardSku'], index, test)
            if canonicalHash(restoreTest(row)) != canonicalHash(test):
                raise ReviewRequired('Pre-insert test round-trip differs from source')
            testRows.append(row)

    promoteObjects(store, ledger, runRows)
    runTable, testTable = SCHEMAS
    runs = writeAndReadback(store, runTable, [r for r, _ in runRows], parent)
    tests = writeAndReadback(store, testTable, testRows, parent)
    restoredTests = collections.defaultdict(dict)
    for row in tests.values():
        restoredTests[row['runUid']][row['testIndex']] = restoreTest(row)
    public = store.query(
        'SELECT runUid,sourceData,structureMeta FROM TeslaProduct.boardChipInfo '
        'WHERE runUid IN {runs:Array(String)} AND loadAttemptUid={parent:UUID} SETTINGS max_threads=2',
        {
            'param_runs': '[' + ','.join("'" + x + "'" for x in sorted(runs)) + ']',
            'param_parent': parent,
        },
    )
    if len(public) != len(runs) or {row['runUid'] for row in public} != set(runs):
        raise ReviewRequired('Public run version cannot be read back uniquely')
    for row in public:
        uid = row['runUid']
        publicContext = restoreEnvelope(row['sourceData'], row['structureMeta'])
        originalDocument = {k: v for k, v in docs[runs[uid]['documentIndex']].items() if k != 'ModsRuns'}
        if canonicalHash(publicContext['Document']) != canonicalHash(originalDocument):
            raise ReviewRequired('Public document context differs from the decoded source')
        restored = publicContext['ModsRun']
        metadata = restoreEnvelope(runs[uid]['sourceData'], runs[uid]['structureMeta'])
        indexed = restoredTests[uid]
        if 'Tests' in metadata:
            expected = metadata['Tests']
            if isinstance(expected, list):
                if sorted(indexed) != list(range(len(expected))):
                    raise ReviewRequired('Readback test positions are incomplete')
                restored['Tests'] = [indexed[i] for i in range(len(expected))]
            else:
                restored['Tests'] = expected
        elif indexed:
            raise ReviewRequired('Unexpected tests for a run without Tests')
        if canonicalHash(restored) != canonicalHash(sourceRuns[uid]):
            raise ReviewRequired('Three-table run reconstruction differs from source JSON')
    publications = store.fullName('operationRecord')
    current = store.query(
        f"SELECT loadAttemptUid,status FROM {publications} "
        "WHERE recordType='publication' AND sourceContentUid={uid:String} ORDER BY recordSeq DESC LIMIT 1",
        {'param_uid': digest},
    )
    if not current or current[0] != {'loadAttemptUid': parent, 'status': 'published'}:
        raise ReviewRequired('Public version changed before the verified detail could be published')
    published = store.query(
        f"SELECT count() AS n FROM {publications} WHERE recordType='testModsPublication' "
        "AND sourceContentUid={uid:String} AND loadAttemptUid={attempt:UUID} AND status='published'",
        {'param_uid': digest, 'param_attempt': attempt},
    )
    if not published[0]['n']:
        store.insert('operationRecord', [store.eventRow(digest, attempt, 'testModsPublication', 'published', {
            'product': PRODUCT, 'sourceDate': SOURCE_DATE, 'sourcePath': sourcePath,
            'boardLoadAttemptUid': parent, 'canonicalJsonSha256': originalHash,
            'runRows': len(runRows), 'testRows': len(testRows), 'fullRunReadback': 'passed',
        })])
    return sourcePath, len(runRows), len(testRows)


def atomicStatus(name, payload):
    path = RUNTIME / name
    temp = path.with_suffix(f'.{os.getpid()}.tmp')
    temp.write_text(jsonText({'updatedAt': nowIso(), **payload}))
    os.replace(temp, path)


def productTestSchema(store, table):
    rows = store.query(
        'SELECT name,type,comment,default_kind FROM system.columns '
        'WHERE database={database:String} AND table={table:String} ORDER BY position',
        {'param_database': store.database, 'param_table': table},
    )
    actual = {row['name']: row['type'] for row in rows}
    if any(actual.get(name) != kind for name, kind in TEST_RUN_TIME_COLUMNS.items()):
        raise ReviewRequired(f'Unexpected run time column types for {table}')
    base = set(LINK_COLUMNS) | TEST_RUN_TIME_COLUMNS.keys() | {'testUid', 'testIndex', 'BoardSku',
                                'Data', 'Results', 'sourceData', 'structureMeta'}
    if PEX_POSITIONS_COLUMN in actual:
        if (actual.get(PEX_POSITIONS_COLUMN) != 'Array(UInt32)'
                or actual.get('PexBandwidthInfo') not in (PEX_ARRAY_TYPE, PEX_JSON_ARRAY_TYPE)):
            raise ReviewRequired('G548 PCIe bandwidth values and source positions are required')
        base.add(PEX_POSITIONS_COLUMN)
    packedIst = {column: (path, objectArrayType(members))
                 for path, (column, members) in IST_OBJECT_ARRAYS.items() if column in actual}
    for column in packedIst:
        positions = column + 'Positions'
        if actual.get(positions) != 'Array(UInt32)':
            raise ReviewRequired(f'IST source positions are required for {table}.{column}')
        base.add(positions)
    fields = {}
    for row in rows:
        name, kind, comment = row['name'], row['type'], row['comment']
        if name in base:
            continue
        if (kind == 'JSON' or kind.startswith('Array(')) and re.fullmatch(r'Tests\[\]\.Info\.[A-Za-z0-9_]+', comment):
            if row['default_kind'] == 'ALIAS':
                raise ReviewRequired(f'Unexpected dynamic Info object alias for {table}.{name}')
            if any(other['comment'].startswith(comment+'.') for other in rows):
                raise ReviewRequired(f'Info object migration is still in progress for {table}.{name}')
            fields[('Info', comment.rsplit('.', 1)[1])] = name, kind
            continue
        if name in packedIst:
            path, expected = packedIst[name]
            if kind != expected or row['default_kind'] == 'ALIAS':
                raise ReviewRequired(f'Unexpected IST array type for {table}.{name}')
            fields[path] = name, kind
            continue
        if name == 'PexBandwidthInfo':
            if kind not in (PEX_ARRAY_TYPE, PEX_JSON_ARRAY_TYPE) or row['default_kind'] == 'ALIAS':
                raise ReviewRequired(f'Unexpected PCIe bandwidth array type for {table}')
            fields[PEX_ARRAY_PATH] = name, kind
            continue
        if 'PexBandwidthInfo' in actual and name in PEX_SPLIT_COLUMNS:
            if row['default_kind'] != 'ALIAS' or kind != PEX_SPLIT_COLUMNS[name]:
                raise ReviewRequired(f'Unexpected PCIe compatibility column: {table}.{name}')
            base.add(name)
            continue
        if not re.fullmatch(r'Tests\[\]\.(?:Info|Data|Results)(?:\.[A-Za-z0-9_]+(?:\[\])?)+', comment):
            raise ReviewRequired(f'Unregistered source path for {table}.{name}')
        path = []
        for part in comment.split('.')[1:]:
            path.extend((part[:-2], None) if part.endswith('[]') else (part,))
        match = re.fullmatch(r'(?:Array\(|LowCardinality\()?Nullable\((String|Int64|Float64|Bool)\)\)?', kind)
        if not match or path.count(None) != int(kind.startswith('Array(')) or tuple(path) in fields:
            raise ReviewRequired(f'Unsupported or duplicate projection: {table}.{name}')
        fields[tuple(path)] = (name, match[1])
    if {row['name'] for row in rows} != base | {name for name, _ in fields.values()}:
        raise ReviewRequired(f'Incomplete product test schema for {table}')
    return fields


def readTestField(value, path, kind, fieldPath=None):
    if fieldPath is None:
        fieldPath = path
    if value is None:
        if kind == 'JSON':
            return {}
        return [] if None in path or kind.startswith('Array(') else None
    if not path:
        if kind == 'JSON':
            if not isinstance(value, dict):
                raise ReviewRequired('Tests[].' + '.'.join(fieldPath) + ' is not an object')
            return value
        if kind == PEX_JSON_ARRAY_TYPE:
            if not isinstance(value, list) or any(item is not None and not isinstance(item, dict) for item in value):
                raise ReviewRequired('Tests.Info.PexBandwidthInfo is not an object array')
            return value
        if kind.startswith('Array(') and kind not in TEST_OBJECT_ARRAY_TYPES:
            if not isinstance(value, list):
                raise ReviewRequired('Tests[].' + '.'.join(fieldPath) + ' is not an array')
            return value
        if kind in TEST_OBJECT_ARRAY_TYPES:
            return readObjectArray(value, TEST_OBJECT_ARRAY_TYPES[kind], 'Tests[].' + '.'.join(fieldPath))
        return infoScalar(value, kind, 'Tests[]')
    key, *tail = path
    if key is None and isinstance(value, list):
        return [readTestField(entry, tail, kind, fieldPath) for entry in value]
    if key is not None and isinstance(value, dict):
        return readTestField(value.get(key), tail, kind, fieldPath)
    raise ReviewRequired(f'Source type does not match registered path: {path}')


def restoreProductTest(row, fields):
    shape = row['structureMeta']
    tree = json.loads(zlib.decompress(base64.b64decode(shape)))
    arrays = {}
    for path, (column, _) in TEST_OBJECT_ARRAYS.items():
        if column not in row:
            continue
        values = row[column]
        positions = row.get(column + 'Positions', [])
        if any(not 1 <= index <= len(values) for index in positions):
            raise ReviewRequired(f'Source position out of bounds for {column}')
        arrays[path] = [values[index - 1] for index in positions] if positions else values

    def infoValue(spec, path, indices=()):
        if spec == 'n':
            return None
        field = fields.get(path)
        if field and field[1].startswith('Array(') and path not in arrays:
            return packEnvelope(row[field[0]])[0]['value']
        if spec[0] == 'o':
            field = fields.get(path)
            if field is not None and field[1] == 'JSON':
                payload, _ = packEnvelope(row[field[0]])
                return payload['value']
            return {encodeKey(key): infoValue(child, (*path, key), indices) for key, child in spec[1]}
        if spec[0] == 'a':
            if path == PEX_ARRAY_PATH and fields[path][1] == PEX_JSON_ARRAY_TYPE:
                payload, _ = packEnvelope(arrays[path])
                return payload['value']
            return {f'i{index}': infoValue(child, (*path, None), (*indices, index))
                    for index, child in enumerate(spec[1])}
        if spec[0] == 's':
            # restoreEnvelope verifies that an array without projected values is empty or all null.
            return {'length': spec[1]}
        if indices and path[-2] is None and path[:-2] in arrays:
            return arrays[path[:-2]][indices[-1]][path[-1]]
        if path not in fields:
            raise ReviewRequired(f'Info field has no typed column: {path}')
        value = row[fields[path][0]]
        for index in indices:
            value = value[index]
        return value

    payload = dict(row['sourceData'].get('value', {}))
    payload.update({k: row[k] for k in ('Data', 'Results') if row[k]})
    info = dict(tree[1]).get('Info')
    if info is not None:
        payload['Info'] = infoValue(info, ('Info',))
    return restoreEnvelope({'value': payload}, shape)


def productTestArray(values):
    items = sorted(set(values))
    if not all(re.fullmatch(r'[A-Za-z0-9-]+', item) for item in items):
        raise ReviewRequired('Unexpected character in a product or source key')
    return '[' + ','.join(f"'{item}'" for item in items) + ']'


def productTestSources(store, products):
    plan = readJson(VERIFIED_RUNTIME / 'plan.json', {})
    if plan.get('date') != SOURCE_DATE:
        raise ReviewRequired('November 1 source plan is unavailable')
    paths = {p['sourcePath'] for p in plan['packages']}
    with contextlib.closing(sqlite3.connect(
        (VERIFIED_RUNTIME / 'verifiedState.sqlite').as_uri() + '?mode=ro', uri=True, timeout=5
    )) as parent:
        published = {
            (uid, attempt): (tests, source, digest)
            for uid, attempt, tests, source, digest in parent.execute(
                'SELECT sourceContentUid,loadAttemptUid,tests,sourcePath,canonicalHash '
                "FROM contentState WHERE status='published' AND tests>=0"
            )
        }
    rows = store.query(
        'SELECT sourceContentUid,loadAttemptUid,documentIndex,runIndex,runUid,boardChipInfoUid,'
        'partitionMonth,BoardSku,boardSkus,SN,Chip,Gpu,Device_Key,productCodes,SourceZIP,RunStartAtUtc,RunEndAtUtc '
        'FROM TeslaProduct.boardChipInfo '
        'WHERE hasAny(productCodes,{products:Array(String)}) AND runIndex>=0 '
        'SETTINGS max_threads=2,max_result_rows=0',
        {'param_products': productTestArray(products)},
    )
    sources = {product: {} for product in products}
    sourceProducts = {}
    routingReview = {}
    for row in rows:
        key = row['sourceContentUid'], row['loadAttemptUid']
        if key not in published:
            continue
        tests, source, digest = published[key]
        path = row['SourceZIP']
        if path not in paths or source not in (path, Path(path).name):
            continue
        codes = row['productCodes']
        if len(codes)!=1:
            routingReview[key]='Multiple product families in one public context'
            continue
        [product] = codes
        if row['BoardSku'] is None and len(row['boardSkus'])==1:
            row['BoardSku']=row['boardSkus'][0]
        if (sourceProducts.setdefault(key, product) != product
                or not isinstance(row['BoardSku'],str) or not row['BoardSku'].startswith(product + '-')):
            routingReview[key]='Public SKU is missing or does not uniquely match the product'
            continue
        _, _, _, runs = sources[product].setdefault(key, (tests, path, digest, {}))
        position = row['documentIndex'], row['runIndex']
        if position in runs or not digest:
            raise ReviewRequired(f'Non-unique or incomplete public run context for source {key[0]}')
        runs[position] = row
    for key in routingReview:
        for work in sources.values():work.pop(key,None)
    atomicStatus('sourceRoutingReview.json',{'count':len(routingReview),
        'examples':[{'sourceContentUid':key[0],'reason':reason} for key,reason in list(routingReview.items())[:20]]})
    return sources


def productTestAttempt(product, key):
    version = VERSION if product == PRODUCT else TEST_PRODUCT_VERSION
    return str(uuid.uuid5(uuid.NAMESPACE_URL, contentKey([version, product, *key])))


def prepareProductTests(config, product, fields, key, source, document=None):
    total, path, digest, boards = source
    if document is None:
        document = verifiedDocument(config, key[0], digest)
    docs = document if isinstance(document, list) else [document]
    attempt = productTestAttempt(product, key)
    rows, hashes = [], {}
    for di, doc in enumerate(docs):
        for ri, run in enumerate(doc.get('ModsRuns') or []):
            tests = run.get('Tests')
            if tests is None or tests == []:
                continue
            if not isinstance(tests, list) or (di, ri) not in boards:
                raise ReviewRequired(f'Invalid tests or missing public run at document {di}, run {ri}')
            board = boards[di, ri]
            if board['runUid'] != contentKey([contentKey([key[0], 'document', di]), 'run', ri]):
                raise ReviewRequired('Public run identity differs from the verified source')
            base = {k: board[k] for k in LINK_COLUMNS if k not in ('boardLoadAttemptUid', 'loadAttemptUid')}
            base.update(boardLoadAttemptUid=key[1], loadAttemptUid=attempt)
            for index, test in enumerate(tests):
                if not isinstance(test, dict):
                    raise ReviewRequired('A Tests element is not an object')
                payload, shape = packEnvelope(test)
                packed = payload['value']
                sections = {name: packed.pop(name) if isinstance(packed.get(name), dict) else {}
                            for name in ('Data', 'Results')}
                packed.pop('Info', None)
                uid = contentKey([base['runUid'], 'test', index])
                row = {
                    **base, **testRunTimes(board, run, test),
                    'testUid': uid, 'testIndex': index, 'BoardSku': board['BoardSku'],
                    **{name: readTestField(test, field, kind) for field, (name, kind) in fields.items()},
                    **sections, 'sourceData': payload, 'structureMeta': shape,
                }
                for path, (column, members) in TEST_OBJECT_ARRAYS.items():
                    if path in fields and (path != PEX_ARRAY_PATH or fields[path][1] == PEX_JSON_ARRAY_TYPE):
                        keys = None if fields[path][1] == PEX_JSON_ARRAY_TYPE else members
                        row[column], row[column + 'Positions'] = deduplicateObjects(row[column], keys)
                hashes[uid] = canonicalHash(test)
                if canonicalHash(restoreProductTest(row, fields)) != hashes[uid]:
                    raise ReviewRequired('Product test projection differs from the verified source')
                rows.append(row)
    if total != len(rows) or len(hashes) != total:
        raise ReviewRequired(f'Expected {total} original Tests elements, prepared {len(rows)}')
    return rows, hashes, {'product': product, 'sourceDate': SOURCE_DATE, 'sourcePath': path,
                          'boardLoadAttemptUid': key[1], 'canonicalJsonSha256': digest,
                          'testRows': total, 'testReadback': 'passed'}


def validateProductTestReadback(table, fields, checks):
    scalarColumns = set(checks[0][0]) - {'Data', 'Results', 'sourceData', 'structureMeta'}
    for column, kind in fields.values():
        if kind == 'JSON':
            scalarColumns.discard(column)
    if fields.get(PEX_ARRAY_PATH) == ('PexBandwidthInfo', PEX_JSON_ARRAY_TYPE):
        # The source shape restores explicit nulls and numeric types after JSON readback.
        scalarColumns.discard('PexBandwidthInfo')
    for row, ref, digest in checks:
        if any(row[c] != ref[c] for c in scalarColumns):
            raise ReviewRequired(f'Test identity or typed values changed in {table}')
        if canonicalHash(restoreProductTest(row, fields)) != digest:
            raise ReviewRequired(f'Test fields or array positions changed in {table}')


def writeProductTests(store, table, fields, batch, pool):
    rows = [row for sourceRows, _, _ in batch for row in sourceRows]
    hashes = {uid: digest for _, sourceHashes, _ in batch for uid, digest in sourceHashes.items()}
    expected = {(row['loadAttemptUid'], row['testUid']): row for row in rows}
    if len(rows) != len(expected):
        raise ReviewRequired('Duplicate test identity in the prepared batch')
    columns = rows[0].keys()
    params = {
        'param_runs': productTestArray(row['runUid'] for row in rows),
        'param_attempts': productTestArray(row['loadAttemptUid'] for row in rows),
    }
    select = (
        'SELECT ' + ','.join(store.identifier(c) for c in columns) + ' FROM ' + store.fullName(table)
        + ' WHERE runUid IN {runs:Array(String)} AND loadAttemptUid IN {attempts:Array(UUID)} '
        'SETTINGS max_threads=1,max_block_size=64,max_result_rows=0,max_result_bytes=0'
    )
    original = store.query(select, params)
    present = {(row['loadAttemptUid'], row['testUid']) for row in original}
    if len(original) != len(present) or present - expected.keys():
        raise ReviewRequired(f'Unexpected or duplicate test rows in {table}')
    missing = [row for key, row in expected.items() if key not in present]
    if missing:
        # Bound each HTTP insert independently; a source is published only
        # after all chunks have been read back and reconciled.
        chunk, chunkBytes = [], 0
        for row in missing:
            size = len(jsonText(row).encode())
            if chunk and (len(chunk) >= 256 or chunkBytes + size > 8 * 1024**2):
                store.insert(table, chunk)
                chunk, chunkBytes = [], 0
            chunk.append(row)
            chunkBytes += size
        if chunk:
            store.insert(table, chunk)
    actual = store.query(select, params) if missing else original
    actualByKey = {(row['loadAttemptUid'], row['testUid']): row for row in actual}
    if len(actualByKey) != len(actual) or actualByKey.keys() != expected.keys():
        raise ReviewRequired(f'Duplicate, unexpected or missing test rows after reading {table}')
    checks = []
    for row in actual:
        key = row['loadAttemptUid'], row['testUid']
        checks.append((row, expected[key], hashes[row['testUid']]))
    futures = [pool.submit(validateProductTestReadback, table, fields, checks[i:i + 128])
               for i in range(0, len(checks), 128)]
    for future in futures:
        future.result()

    operations = store.fullName('operationRecord')
    upstream = {rows[0]['sourceContentUid']: rows[0]['boardLoadAttemptUid'] for rows, _, _ in batch}
    versions = store.query(
        f'SELECT sourceContentUid,argMax(loadAttemptUid,recordSeq) AS parent,argMax(status,recordSeq) AS status '
        f"FROM {operations} WHERE recordType='publication' AND sourceContentUid IN {{uids:Array(String)}} "
        'GROUP BY sourceContentUid',
        {'param_uids': productTestArray(upstream)},
    )
    if {row['sourceContentUid']: row['parent'] for row in versions if row['status'] == 'published'} != upstream:
        raise ReviewRequired('Public board context changed before test publication')
    store.insert('operationRecord', [
        store.eventRow(rows[0]['sourceContentUid'], rows[0]['loadAttemptUid'],
                       'testInfoPublication', 'published', details)
        for rows, _, details in batch
    ])
    return len(missing)


def initializeProductTestProcess():
    import pyarrow
    pyarrow.set_cpu_count(2)
    pyarrow.set_io_thread_count(2)


def inferredInfoKind(values):
    values = [v for v in values if v is not None]
    if not values:
        return None
    if all(isinstance(v, dict) for v in values):
        return 'JSON'
    if all(isinstance(v, list) for v in values):
        children = [child for value in values for child in value if child is not None]
        if not children:
            return None
        if all(isinstance(v, dict) for v in children):
            return 'Array(JSON)'
        inner = inferredInfoKind(children)
        if inner and inner.startswith('Nullable('):
            return 'Array(' + inner + ')'
        raise ReviewRequired('A dynamic Info array has mixed or unsupported element types')
    types = {type(v) for v in values}
    if types == {bool}: return 'Nullable(Bool)'
    if types == {int} and all(-(2**63) <= v < 2**63 for v in values): return 'Nullable(Int64)'
    if types == {float}: return 'Nullable(Float64)'
    if types == {str}: return 'Nullable(String)'
    raise ReviewRequired('A dynamic Info field changed source type; retain decoded evidence for review')


def ensureProductSourceTables(store, product, document, schemaLock):
    if not re.fullmatch(r'G[0-9]+', product):
        raise ReviewRequired('Invalid product table prefix')
    with schemaLock:
        runTable, table = product + '_ModsRuns', product + '_testInfo'
        createTable(store, runTable, RUN_COLUMNS, ('runUid', 'loadAttemptUid'))
        if not any(run.get('Tests') for doc in (document if isinstance(document,list) else [document])
                   for run in (doc.get('ModsRuns') or [])):
            return {}
        if not tableSchema(store, table):
            columns = {**LINK_COLUMNS, 'testUid':'String', 'testIndex':'UInt32',
                       'BoardSku':'LowCardinality(String)', **TEST_RUN_TIME_COLUMNS,
                       'StartTimeUs':'Nullable(Int64)', 'EndTimeUs':'Nullable(Int64)',
                       'DurationUs':'Nullable(Int64)', 'Rc':'Nullable(Int64)',
                       'RcText':'Nullable(String)', 'Data':'JSON', 'Results':'JSON',
                       'sourceData':'JSON', 'structureMeta':'String'}
            createTable(store, table, columns, ('runUid','loadAttemptUid','testIndex','testUid'))
            for name in ('StartTimeUs','EndTimeUs','DurationUs','Rc','RcText'):
                section = 'Data' if name in ('StartTimeUs','EndTimeUs') else 'Results'
                store.request(f'ALTER TABLE {store.fullName(table)} COMMENT COLUMN {name} '
                              + "'Tests[]." + section + '.' + name + "'")
        registered = {**{name:'Tests[].Info.'+name for name in TEST_INFO_SCALARS},
                      **{'PStateTargets_'+name:'Tests[].Info.PStateTargets.'+name for name in PSTATE_FIELDS},
                      'PexBandwidthInfo':'Tests[].Info.PexBandwidthInfo',
                      **{name:'Tests[].Data.'+name for name in ('StartTimeUs','EndTimeUs')},
                      **{name:'Tests[].Results.'+name for name in ('Rc','RcText','DurationUs')}}
        for existingColumn in store.query('SELECT name,comment FROM system.columns '
                'WHERE database={db:String} AND table={table:String}',
                {'param_db':store.database,'param_table':table}):
            name=existingColumn['name']
            if not existingColumn['comment'] and name in registered:
                store.request('ALTER TABLE '+store.fullName(table)+' COMMENT COLUMN '
                              +store.identifier(name)+" '"+registered[name]+"'")
        fields = productTestSchema(store, table)
        observed = collections.defaultdict(list)
        for doc in document if isinstance(document, list) else [document]:
            for run in doc.get('ModsRuns') or []:
                for test in run.get('Tests') or []:
                    info = test.get('Info')
                    if not isinstance(info, dict):
                        raise ReviewRequired('A Tests element lacks object-valued Info')
                    for key, value in info.items():
                        observed[key].append(value)
        existing = {row['name'] for row in tableSchema(store, table)}
        for key, values in observed.items():
            if ('Info', key) in fields or any(path[:2] == ('Info',key) for path in fields):
                continue
            if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,100}', key):
                raise ReviewRequired('Unregistered dynamic Info field name: ' + key)
            kind = inferredInfoKind(values)
            if kind is None:
                continue
            column = key if key not in existing else 'Info_' + key
            if column in existing:
                raise ReviewRequired('Info projection column collision: ' + column)
            store.request(f'ALTER TABLE {store.fullName(table)} ADD COLUMN IF NOT EXISTS '
                          f'{store.identifier(column)} {kind} COMMENT '+"'Tests[].Info."+key+"'")
            if key == 'PexBandwidthInfo' and kind == PEX_JSON_ARRAY_TYPE:
                store.request(f'ALTER TABLE {store.fullName(table)} ADD COLUMN IF NOT EXISTS '
                              f'{PEX_POSITIONS_COLUMN} Array(UInt32)')
            existing.add(column)
        return productTestSchema(store, table)


def loadProductSourceInOrder(config, product, key, source, schemaLock, readbackPool):
    started = time.monotonic()
    store = ClickHouseStore({**config, 'requestTimeoutSeconds':180})
    total, sourcePath, digest, boards = source
    document = verifiedDocument(config, key[0], digest)
    fields = ensureProductSourceTables(store, product, document, schemaLock)
    docs = document if isinstance(document, list) else [document]
    runAttempt = productTestAttempt(product,key)
    runRows, originalRuns = [], {}
    for (di,ri), board in sorted(boards.items()):
        run = docs[di]['ModsRuns'][ri]
        base = {k:board[k] for k in LINK_COLUMNS if k not in ('boardLoadAttemptUid','loadAttemptUid')}
        base.update(boardLoadAttemptUid=key[1],loadAttemptUid=runAttempt)
        projectedRun=runColumns(base,run,board)
        with schemaLock:
            for name,value in run.items():
                if name in RUN_FIELDS or name.lower() in {key.lower() for key in RUN_COLUMNS}:
                    continue
                if not (isinstance(value,dict) or (isinstance(value,list) and value and all(isinstance(v,dict) for v in value))):
                    continue
                if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,100}',name):
                    continue
                store.request('ALTER TABLE '+store.fullName(product+'_ModsRuns')
                    +' ADD COLUMN IF NOT EXISTS '+store.identifier(name)+" JSON COMMENT 'ModsRuns[]."+name+"'")
                projectedRun[name]=packEnvelope(value)[0]
        runRows.append(projectedRun)
        originalRuns[board['runUid']] = run
    # Each MLE is ordered: verified common context -> MODS read-back -> Tests.
    runs = writeAndReadback(store,product+'_ModsRuns',runRows,key[1])
    prepared = prepareProductTests(config,product,fields,key,source,document=document)
    inserted = writeProductTests(store,product+'_testInfo',fields,[prepared],readbackPool) if total else 0
    rows, hashes, details = prepared
    restoredTests = collections.defaultdict(dict)
    # The database read-back has already checked the complete source test hashes.
    for row in rows:
        restoredTests[row['runUid']][row['testIndex']] = restoreProductTest(row,fields)
    public = store.query('SELECT runUid,sourceData,structureMeta FROM TeslaProduct.boardChipInfo '
        'WHERE sourceContentUid={uid:String} AND loadAttemptUid={parent:UUID} AND runIndex>=0 '
        'SETTINGS max_threads=1,max_block_size=64',{'param_uid':key[0],'param_parent':key[1]})
    if {row['runUid'] for row in public} != set(runs):
        raise ReviewRequired('Common and MODS run catalog cardinalities differ')
    for row in public:
        context = restoreEnvelope(row['sourceData'],row['structureMeta'])
        original = originalRuns[row['runUid']]
        di = runs[row['runUid']]['documentIndex']
        if canonicalHash(context['Document']) != canonicalHash({k:v for k,v in docs[di].items() if k!='ModsRuns'}):
            raise ReviewRequired('Common board/chip context differs from source JSON')
        rebuilt = context['ModsRun']
        if 'Tests' in original:
            if isinstance(original['Tests'],list):
                indexed=restoredTests[row['runUid']]
                if sorted(indexed)!=list(range(len(original['Tests']))):
                    raise ReviewRequired('Source test positions are incomplete')
                rebuilt['Tests']=[indexed[i] for i in range(len(original['Tests']))]
            else: rebuilt['Tests']=original['Tests']
        if canonicalHash(rebuilt)!=canonicalHash(original):
            raise ReviewRequired('Common, MODS and Tests do not reconstruct the complete original run')
    childRows={}
    sensorRows=[]
    for row in rows:
        original=docs[row['documentIndex']]['ModsRuns'][row['runIndex']]['Tests'][row['testIndex']]
        sensor=objectOrEmpty(original.get('Data')).get('SensorData')
        if isinstance(sensor,dict) and sensor:
            sensorRows.append({'testUid':row['testUid'],'loadAttemptUid':row['loadAttemptUid'],'SensorData':sensor})
    if sensorRows:
        target=product+'_Sensor'
        store.request('CREATE TABLE IF NOT EXISTS '+store.fullName(target)
            +" (testUid String,loadAttemptUid UUID,SensorData JSON COMMENT 'ModsRuns[].Tests[].Data.SensorData')"
            +' ENGINE=MergeTree ORDER BY (testUid,loadAttemptUid)')
        existing={(row['testUid'],row['loadAttemptUid']) for row in store.query(
            'SELECT testUid,loadAttemptUid FROM '+store.fullName(target)+' WHERE loadAttemptUid={attempt:UUID}',
            {'param_attempt':productTestAttempt(product,key)})}
        for start in range(0,len(sensorRows),8):
            writeG548SensorRows(store,target,sensorRows[start:start+8],existing)
        childRows[target]=len(sensorRows)
    if product=='G548' and any(objectOrEmpty(summary.get('SensorSummary')).get('Dies')
            for run in originalRuns.values() for summary in (run.get('GpuSummary') or []) if isinstance(summary,dict)):
        with schemaLock:
            childRows['G548_Dies']=materializeG548GpuSummaryDies(store,key[0]).get('rows',0)
    store.insert('operationRecord',[store.eventRow(key[0],runAttempt,'testModsPublication','published',
        {**details,'runRows':len(runs),'testRows':total,'fullRunReadback':'passed',
         'childRows':childRows,'sequence':['boardChipInfo',product+'_ModsRuns',product+'_testInfo',*childRows]})])
    return {'product':product,'sources':1,'runs':len(runs),'tests':total,'insertedTests':inserted,
            'childRows':childRows,
            'elapsedSeconds':round(time.monotonic()-started,3),
            'insertRows':store.businessRows,'insertBytes':store.businessBytes,
            'insertSeconds':round(store.businessSeconds,3),
            'insertRowsPerSec':round(store.businessRows/store.businessSeconds,2) if store.businessSeconds else 0}


def backfillProductSources(continuous=True):
    RUNTIME.mkdir(parents=True,exist_ok=True)
    with (RUNTIME/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        mapperSha256=fileHash(SCRIPT)
        ledger=sqlite3.connect(RUNTIME/'progress.sqlite',timeout=30)
        ledger.execute('PRAGMA journal_mode=WAL')
        ledger.execute('CREATE TABLE IF NOT EXISTS orderedSource('
            'uid TEXT,parentVersion TEXT,product TEXT,mapperSha256 TEXT,status TEXT,'
            'detail TEXT,updatedAt REAL,PRIMARY KEY(uid,parentVersion,product,mapperSha256))')
        ledger.commit()
        schemaLocks=collections.defaultdict(threading.Lock)
        with ThreadPoolExecutor(max_workers=2) as writers, ThreadPoolExecutor(max_workers=2) as readers:
            while (RUNTIME/'enabled').is_file():
                store=checkedStore()
                try:
                    products=tuple(sorted({*TEST_PRODUCTS,PRODUCT,*[
                        row['product'] for row in store.query('SELECT DISTINCT arrayJoin(productCodes) product '
                            'FROM TeslaProduct.boardChipInfo') if re.fullmatch(r'G[0-9]+',row['product'])]}))
                    sources=productTestSources(store,products)
                    done={(row['sourceContentUid'],row['boardLoadAttemptUid'],row['product']) for row in store.query(
                        'SELECT sourceContentUid,toString(details.boardLoadAttemptUid) boardLoadAttemptUid,'
                        "toString(details.product) product FROM TeslaProduct.operationRecord "
                        "WHERE recordType='testModsPublication' AND status='published' SETTINGS max_result_rows=0")}
                    pending=[(product,key,source) for product,work in sources.items() for key,source in work.items()
                             if (key[0],key[1],product) not in done]
                    loadedTests={(row['sourceContentUid'],row['parent'],row['product']) for row in store.query(
                        'SELECT sourceContentUid,toString(details.boardLoadAttemptUid) parent,'
                        "toString(details.product) product FROM TeslaProduct.operationRecord "
                        "WHERE recordType='testInfoPublication' AND status='published' SETTINGS max_result_rows=0")}
                    previous={(uid,parent,product):(status,stamp) for uid,parent,product,status,stamp in ledger.execute(
                        'SELECT uid,parentVersion,product,status,updatedAt FROM orderedSource WHERE mapperSha256=?',
                        (mapperSha256,))}
                    pending=[item for item in pending if not (
                        previous.get((item[1][0],item[1][1],item[0]),('',''))[0]=='review'
                        or (previous.get((item[1][0],item[1][1],item[0]),('',0))[0] in ('retry','paused')
                            and time.time()-previous[(item[1][0],item[1][1],item[0])][1]<300))]
                    # Bound each scheduling pass so newly published source MLEs
                    # enter promptly instead of waiting behind an old full-day queue.
                    pending.sort(key=lambda item:((item[1][0],item[1][1],item[0]) in loadedTests,
                                                 item[2][0]==0,item[2][0],item[0],item[1]))
                    atomicStatus('productTestsStatus.json',{'phase':'loading' if pending else 'waiting',
                        'pid':os.getpid(),'writeConcurrency':2,'batchRows':256,
                        'eligibleSources':sum(map(len,sources.values())),'pendingSources':len(pending),
                        'pendingTests':sum(item[2][0] for item in pending)})
                    for offset in range(0,min(len(pending),128),2):
                        if not (RUNTIME/'enabled').is_file():return
                        if fileHash(SCRIPT)!=mapperSha256:
                            atomicStatus('productTestsStatus.json',{'phase':'reloadRequired','pid':os.getpid()})
                            return
                        batch=pending[offset:offset+2]
                        futures={writers.submit(loadProductSourceInOrder,store.config,product,key,source,schemaLocks[product],readers):(product,key,source)
                                 for product,key,source in batch}
                        results=[]
                        for future in as_completed(futures):
                            product,key,source=futures[future]
                            try:
                                result=future.result()
                                results.append(result)
                                phase='verified'
                            except Exception as error:
                                phase=('paused' if isinstance(error,DetailLoadPaused) else
                                       'review' if isinstance(error,ReviewRequired) else 'retry')
                                result={'product':product,'sourceContentUid':key[0],
                                        'phase':phase,'error':str(error)[:1000]}
                                results.append(result)
                                target='operationRecord' if phase=='paused' else 'validationRecord'
                                store.insert(target,[store.eventRow(key[0],productTestAttempt(product,key),
                                    'detailLoadControl' if phase=='paused' else 'orderedIngestionGate',
                                    'paused' if phase=='paused' else 'hold' if phase=='review' else 'failed',
                                    {**result,'boardLoadAttemptUid':key[1],'mapperSha256':mapperSha256})])
                            with ledger:
                                ledger.execute('INSERT OR REPLACE INTO orderedSource VALUES(?,?,?,?,?,?,?)',
                                    (key[0],key[1],product,mapperSha256,phase,jsonText(result),time.time()))
                        atomicStatus('productTestsStatus.json',{'phase':'loading','pid':os.getpid(),
                            'writeConcurrency':2,'batchRows':256,'pendingSources':max(0,len(pending)-offset-2),
                            'batchResults':results})
                        print(jsonText({'at':nowIso(),'batch':results}),flush=True)
                except Exception as error:
                    atomicStatus('productTestsStatus.json',{'phase':'retry','pid':os.getpid(),'error':str(error)[:1000]})
                if not continuous:return
                time.sleep(30)


def loadProductTests(products):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with (RUNTIME / 'productTests.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store = checkedStore()
        sources = productTestSources(store, products)
        published = {
            (row['sourceContentUid'], row['loadAttemptUid']): int(row['testRows'])
            for row in store.query(
                'SELECT sourceContentUid,loadAttemptUid,'
                'toInt64OrZero(toString(details.testRows)) AS testRows '
                "FROM TeslaProduct.operationRecord WHERE recordType='testInfoPublication' "
                "AND status='published' SETTINGS max_result_rows=0"
            )
        }
        totals = {
            product: {'sources': len(work), 'tests': sum(source[0] for source in work.values()),
                      'verifiedSources': 0, 'verifiedTests': 0, 'insertedTests': 0}
            for product, work in sources.items()
        }
        started = time.monotonic()
        failures = []

        def status(phase, product=None):
            payload = {'phase': phase, 'product': product, 'pid': os.getpid(), 'totals': totals,
                       'elapsedSeconds': round(time.monotonic() - started, 2), 'errors': failures[-10:],
                       'failureCount': len(failures)}
            atomicStatus('productTestsStatus.json', payload)
            print(jsonText(payload), flush=True)

        status('loading')
        with ProcessPoolExecutor(max_workers=8, initializer=initializeProductTestProcess,
                                 mp_context=multiprocessing.get_context('spawn')) as pool:
            for product, work in sources.items():
                table = product + '_testInfo'
                fields = productTestSchema(store, table)
                summary = totals[product]
                pending = []
                for key, value in work.items():
                    if published.get((key[0], productTestAttempt(product, key))) == value[0]:
                        summary['verifiedSources'] += 1
                        summary['verifiedTests'] += value[0]
                    else:
                        pending.append((key, value))
                items = iter(pending)
                while subset := list(islice(items, 96)):
                    futures = [pool.submit(prepareProductTests, store.config, product, fields, key, source)
                               for key, source in subset]
                    batch = []
                    for (key, _), future in zip(subset, futures, strict=True):
                        try:
                            batch.append(future.result())
                        except (ValueError, KeyError, IndexError, TypeError, OSError) as error:
                            failures.append({'source': key[0], 'testTable': table, 'reason': str(error)[:500]})
                    if batch:
                        try:
                            summary['insertedTests'] += writeProductTests(store, table, fields, batch, pool)
                            summary['verifiedSources'] += len(batch)
                            summary['verifiedTests'] += sum(len(rows) for rows, _, _ in batch)
                        except (OSError, ValueError, RuntimeError, KeyError, IndexError, TypeError) as error:
                            failures.append({'source': subset[0][0][0], 'testTable': table,
                                             'batchSources': len(batch), 'reason': str(error)[:500]})
                            status('retryRequired', product)
                            raise
                    status('loading', product)
        status('review' if failures else 'complete')
        if failures:
            raise ReviewRequired(f'{len(failures)} sources did not pass test validation')


def prepareG548SensorRows(config, sourceUid, digest, tests):
    document = verifiedDocument(config, sourceUid, digest)
    docs = document if isinstance(document, list) else [document]
    rows = []
    for test in tests:
        run = docs[test['documentIndex']]['ModsRuns'][test['runIndex']]
        index = test['testIndex']
        runUid = contentKey([contentKey([sourceUid, 'document', test['documentIndex']]), 'run', test['runIndex']])
        if runUid != test['runUid'] or contentKey([runUid, 'test', index]) != test['testUid']:
            raise ReviewRequired(f'SensorData source position does not match {test["testUid"]}')
        sensorData = objectOrEmpty(run['Tests'][index].get('Data')).get('SensorData')
        if not isinstance(sensorData, dict) or not sensorData:
            raise ReviewRequired(f'SensorData published in the directory is absent from the source: {test["testUid"]}')
        rows.append({
            'testUid': test['testUid'], 'loadAttemptUid': test['loadAttemptUid'], 'SensorData': sensorData,
        })
    return rows


def writeG548SensorRows(store, target, rows, existing):
    if target.startswith('G548_Sensor') and not readJson(
            VERIFIED_RUNTIME/'sensorLoadControl.json',{}).get('G548',{}).get('enabled',True):
        raise DetailLoadPaused('G548_Sensor is paused by user pending original JSON sample validation')
    expected = {(row['testUid'], row['loadAttemptUid']): row['SensorData'] for row in rows}
    if len(expected) != len(rows):
        raise ReviewRequired('Duplicate test identity in the SensorData batch')
    store.insert(target, [row for row in rows if (row['testUid'], row['loadAttemptUid']) not in existing])
    verified = store.query(
        f'SELECT testUid,loadAttemptUid,SensorData FROM {store.fullName(target)} '
        'WHERE (testUid,loadAttemptUid) IN (SELECT tupleElement(pair,1),tupleElement(pair,2) '
        'FROM (SELECT arrayJoin({keys:Array(Tuple(String,UUID))}) AS pair)) '
        'SETTINGS max_threads=1,max_block_size=8,max_result_rows=0,max_result_bytes=0',
        {'param_keys': '[' + ','.join(f"('{uid}','{attempt}')" for uid, attempt in expected) + ']'},
    )
    for row in verified:
        # JSON text may display a whole-valued Float64 without a decimal suffix.
        # Compare the values, object keys, null slots and ordered arrays directly.
        key = row['testUid'], row['loadAttemptUid']
        if expected.pop(key, None) != row['SensorData']:
            raise ReviewRequired(f'SensorData changed when read back for {row["testUid"]}')
    if expected:
        raise ReviewRequired(f'SensorData readback is missing {len(expected)} test records')


def materializeG548Sensor(store):
    """Build the on-demand SensorData object table from verified G548 source documents."""
    table = 'G548_Sensor'
    planned = collections.defaultdict(list)
    with (RUNTIME / 'productTests.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        published = store.query(
            'SELECT sourceContentUid,boardLoadAttemptUid,loadAttemptUid,runUid,testUid,documentIndex,runIndex,testIndex '
            'FROM TeslaProduct.G548_testInfo '
            'WHERE (sourceContentUid,loadAttemptUid) IN ('
            'SELECT sourceContentUid,loadAttemptUid FROM TeslaProduct.operationRecord '
            "WHERE recordType='testInfoPublication' GROUP BY sourceContentUid,loadAttemptUid "
            "HAVING argMax(status,recordSeq)='published') "
            'AND notEmpty(JSONAllPaths(Data.^SensorData)) SETTINGS max_threads=2,max_block_size=256'
        )
        for test in published:
            planned[test['sourceContentUid'], test['boardLoadAttemptUid']].append(test)
        if not planned:
            return {'table': table, 'status': 'noSensorData', 'rows': 0}
        print(jsonText({'stage': 'sourceVerification', 'mles': len(planned), 'tests': len(published)}), flush=True)
        sources = productTestSources(store, ('G548',))['G548']
        if planned.keys() - sources.keys():
            raise ReviewRequired('SensorData tests are missing a verified MLE source')

        exists = bool(tableSchema(store, table))
        target = table if exists else table + 'Staging'
        store.request(
            f'CREATE TABLE IF NOT EXISTS {store.fullName(target)} (testUid String,loadAttemptUid UUID,'
            "SensorData JSON COMMENT 'ModsRuns[].Tests[].Data.SensorData') "
            'ENGINE=MergeTree ORDER BY (testUid,loadAttemptUid)'
        )
        if {row['name']: row['type'] for row in tableSchema(store, target)} != {
            'testUid': 'String', 'loadAttemptUid': 'UUID', 'SensorData': 'JSON',
        }:
            raise ReviewRequired(f'Unexpected schema for {target}')
        existing = {
            (r['testUid'], r['loadAttemptUid'])
            for r in store.query(f'SELECT testUid,loadAttemptUid FROM {store.fullName(target)}')
        }
        wanted = {(r['testUid'], r['loadAttemptUid']) for r in published}
        if len(wanted) != len(published) or existing - wanted:
            raise ReviewRequired('Unexpected identity in the G548 SensorData table')

        verifiedMles = verifiedRows = 0
        items = iter(planned.items())
        with ProcessPoolExecutor(max_workers=4, initializer=initializeProductTestProcess,
                                 mp_context=multiprocessing.get_context('spawn')) as pool:
            while subset := list(islice(items, 4)):
                futures = [
                    pool.submit(prepareG548SensorRows, store.config, key[0], sources[key][2], refs)
                    for key, refs in subset
                ]
                batch = [row for future in futures for row in future.result()]
                for start in range(0, len(batch), 24):
                    writeG548SensorRows(store, target, batch[start:start + 24], existing)
                verifiedMles += len(subset)
                verifiedRows += len(batch)
                if verifiedMles % 20 == 0:
                    print(jsonText({'stage': 'readback', 'mles': verifiedMles, 'tests': verifiedRows}), flush=True)
        actual = store.query(f'SELECT count() AS rows FROM {store.fullName(target)}')[0]['rows']
        if actual != len(wanted) or verifiedRows != len(wanted):
            raise ReviewRequired('SensorData source and stored test counts differ')
        if not exists:
            store.request(f'RENAME TABLE {store.fullName(target)} TO {store.fullName(table)}')
        return {'table': table, 'status': 'verified', 'rows': actual, 'verifiedSourceMles': verifiedMles}


def flattenDieSummary(value, path=()):
    """Keep source leaf names and types when expanding one run-summary die."""
    if not isinstance(value, dict):
        raise ReviewRequired('GpuSummary.SensorSummary.Dies[] must contain objects')
    fields = {}
    for name, child in value.items():
        current = (*path, name)
        if isinstance(child, dict):
            if not child:
                raise ReviewRequired(f'Empty die-summary object requires review: {current}')
            fields.update(flattenDieSummary(child, current))
            continue
        kind = ('Bool' if type(child) is bool else 'Int64' if type(child) is int
                else 'Float64' if type(child) is float else 'String' if type(child) is str else None)
        column = '_'.join(current)
        if kind is None or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', column):
            raise ReviewRequired(f'Unregistered die-summary field or type: {current}')
        fields[current] = (column, kind, infoScalar(child, kind, '.'.join(current)))
    return fields


def restoreDieSummary(row, fields):
    result = {}
    for path, (column, kind, _) in fields.items():
        cursor = result
        for name in path[:-1]:
            cursor = cursor.setdefault(name, {})
        cursor[path[-1]] = infoScalar(row[column], kind, '.'.join(path))
    return result


def materializeG548GpuSummaryDies(store, sourceUid):
    """Load run-level Dies[] separately from per-test sensor summaries."""
    if not re.fullmatch(r'[0-9a-f]{64}', sourceUid or ''):
        raise ReviewRequired('An explicit verified MLE sourceContentUid is required')
    table = 'G548_Dies'
    identity = ('runUid', 'loadAttemptUid', 'gpuSummaryIndex', 'dieIndex')
    fixed = {
        'runUid': 'String', 'loadAttemptUid': 'UUID', 'gpuSummaryIndex': 'UInt32',
        'dieIndex': 'UInt32', 'Gpu': 'Nullable(Int64)', 'Device_Key': 'Nullable(Int64)',
    }
    with (RUNTIME / 'productTests.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        refs = store.query(
            'SELECT DISTINCT sourceContentUid,boardLoadAttemptUid,loadAttemptUid,runUid,documentIndex,runIndex '
            'FROM TeslaProduct.G548_testInfo WHERE sourceContentUid={uid:String} '
            'AND (sourceContentUid,loadAttemptUid) IN ('
            'SELECT sourceContentUid,loadAttemptUid FROM TeslaProduct.operationRecord '
            "WHERE recordType='testInfoPublication' GROUP BY sourceContentUid,loadAttemptUid "
            "HAVING argMax(status,recordSeq)='published')",
            {'param_uid': sourceUid},
        )
        if not refs:
            raise ReviewRequired('The source has no verified G548 test-directory version')
        sources = productTestSources(store, ('G548',))['G548']
        keys = {(r['sourceContentUid'], r['boardLoadAttemptUid']) for r in refs}
        if len(keys) != 1 or not keys <= sources.keys():
            raise ReviewRequired('The public source version is missing or ambiguous')
        source = sources[next(iter(keys))]
        decoded = verifiedDocument(store.config, sourceUid, source[2])
        docs = decoded if isinstance(decoded, list) else [decoded]
        prepared, columns, paths = [], {}, {}
        seenRuns = set()
        for ref in refs:
            runUid = contentKey([contentKey([sourceUid, 'document', ref['documentIndex']]), 'run', ref['runIndex']])
            if runUid != ref['runUid'] or runUid in seenRuns:
                raise ReviewRequired('The run position or processing version is ambiguous')
            seenRuns.add(runUid)
            run = docs[ref['documentIndex']]['ModsRuns'][ref['runIndex']]
            summaries = run.get('GpuSummary', [])
            if not isinstance(summaries, list):
                raise ReviewRequired('GpuSummary must be an array')
            for gi, gpu in enumerate(summaries):
                if not isinstance(gpu, dict):
                    raise ReviewRequired('GpuSummary[] must contain objects')
                summary = objectOrEmpty(gpu.get('SensorSummary'))
                dies = summary.get('Dies', [])
                if not isinstance(dies, list):
                    raise ReviewRequired('GpuSummary.SensorSummary.Dies must be an array')
                for di, die in enumerate(dies):
                    fields = flattenDieSummary(die)
                    row = {
                        'runUid': runUid, 'loadAttemptUid': ref['loadAttemptUid'],
                        'gpuSummaryIndex': gi, 'dieIndex': di,
                        **{k: infoScalar(gpu.get(k), 'Int64', k) for k in ('Gpu', 'Device_Key')},
                    }
                    for path, (column, kind, value) in fields.items():
                        if column in fixed or (column in paths and paths[column] != path):
                            raise ReviewRequired(f'Die-summary column name collision: {column}')
                        if column in columns and columns[column] != f'Nullable({kind})':
                            raise ReviewRequired(f'Die-summary type changed: {column}')
                        columns[column], paths[column], row[column] = f'Nullable({kind})', path, value
                    if canonicalHash(restoreDieSummary(row, fields)) != canonicalHash(die):
                        raise ReviewRequired('The expanded columns do not reconstruct the source die')
                    prepared.append((row, fields, die))
        if not prepared:
            return {'table': table, 'status': 'noDies', 'rows': 0}

        expectedSchema = {**fixed, **columns}
        actualSchema = {r['name']: r['type'] for r in tableSchema(store, table)}
        if actualSchema:
            for column, kind in expectedSchema.items():
                if column not in actualSchema or actualSchema[column] != kind:
                    raise ReviewRequired(f'Die-summary schema change requires review: {column}')
        else:
            definitions = ','.join(f'{store.identifier(c)} {kind}' for c, kind in expectedSchema.items())
            store.request(f'CREATE TABLE {store.fullName(table)} ({definitions}) '
                          f'ENGINE=MergeTree ORDER BY ({",".join(identity)})')
        comments = []
        for column, path in paths.items():
            sourcePath = 'ModsRuns[].GpuSummary[].SensorSummary.Dies[].' + '.'.join(path)
            literal = "'" + sourcePath.replace('\\', '\\\\').replace("'", "\\'") + "'"
            comments.append(f'COMMENT COLUMN {store.identifier(column)} {literal}')
        store.request(f'ALTER TABLE {store.fullName(table)} ' + ','.join(comments))
        params = {'param_runs': productTestArray(seenRuns)}
        select = (f'SELECT * FROM {store.fullName(table)} WHERE runUid IN {{runs:Array(String)}} '
                  'SETTINGS max_threads=1,max_block_size=8')
        existing = store.query(select, params)
        byKey = {tuple(r[k] for k in identity): r for r in existing}
        expected = {tuple(r[k] for k in identity): (r, f, d) for r, f, d in prepared}
        if len(byKey) != len(existing) or len(expected) != len(prepared) or byKey.keys() - expected.keys():
            raise ReviewRequired('Duplicate or unexpected die-summary identity')
        missing = []
        for key, (row, fields, die) in expected.items():
            if key not in byKey:
                missing.append({c: row.get(c) for c in expectedSchema})
            elif any(byKey[key][c] != row.get(c) for c in expectedSchema):
                raise ReviewRequired('Existing die-summary values differ from the verified source')
        store.insert(table, missing)
        actual = store.query(select, params)
        if len(actual) != len(expected) or len({tuple(r[k] for k in identity) for r in actual}) != len(expected):
            raise ReviewRequired('Die-summary readback count or identity differs')
        for row in actual:
            original, fields, die = expected[tuple(row[k] for k in identity)]
            if (any(row[c] != original.get(c) for c in expectedSchema)
                    or canonicalHash(restoreDieSummary(row, fields)) != canonicalHash(die)):
                raise ReviewRequired('Die-summary readback does not reconstruct the verified source')
        details = {
            'table': table, 'sourcePath': source[1], 'canonicalJsonSha256': source[2],
            'rows': len(actual), 'insertedRows': len(missing),
            'sourceObjectSha256': canonicalHash([d for _, _, d in prepared]),
        }
        store.insert('operationRecord', [store.eventRow(
            sourceUid, refs[0]['loadAttemptUid'], 'gpuSummaryDiesPublication', 'published', details,
        )])
        return {'table': table, 'status': 'verified', 'rows': len(actual),
                'insertedRows': len(missing), 'columns': len(expectedSchema)}


def worker():
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with (RUNTIME / 'worker.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        with contextlib.closing(sqlite3.connect(RUNTIME / 'progress.sqlite', timeout=10)) as ledger:
            ledger.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS source(
                    uid TEXT, parentVersion TEXT, status TEXT, runRows INTEGER,
                    testRows INTEGER, detail TEXT, updatedAt TEXT, PRIMARY KEY(uid,parentVersion)
                );
                CREATE TABLE IF NOT EXISTS runObject(name TEXT PRIMARY KEY, kind TEXT NOT NULL);
            """)
            store = checkedStore()
            createTables(store)
            while (RUNTIME / 'enabled').is_file():
                try:
                    work = activePublicRuns(store)
                    for key, source, boards in work:
                        if not (RUNTIME / 'enabled').is_file():
                            return
                        old = ledger.execute('SELECT status FROM source WHERE uid=? AND parentVersion=?', key).fetchone()
                        if old and old[0] in ('verified', 'review'):
                            continue
                        atomicStatus('status.json', {'phase': 'loading', 'sourceContentUid': key[0], 'pid': os.getpid()})
                        try:
                            path, runRows, testRows = loadSource(store, ledger, key, source, boards)
                            status, detail = 'verified', path
                        except ReviewRequired as error:
                            status, detail, runRows, testRows = 'review', str(error), 0, 0
                        except (OSError, RuntimeError, sqlite3.Error) as error:
                            status, detail, runRows, testRows = 'retry', str(error)[:500], 0, 0
                        with ledger:
                            ledger.execute('INSERT OR REPLACE INTO source VALUES(?,?,?,?,?,?,?)',
                                           (*key, status, runRows, testRows, detail, nowIso()))
                        print(jsonText({'at':nowIso(), 'sourceContentUid':key[0], 'status':status,
                                        'runs':runRows, 'tests':testRows, 'detail':detail}), flush=True)
                        if status == 'retry':
                            # A timed-out remote insert can still be finishing.
                            time.sleep(10)
                    totals = {s: {'sources': n, 'runs': rr, 'tests': tr} for s, n, rr, tr in ledger.execute(
                        'SELECT status,count(*),sum(runRows),sum(testRows) FROM source GROUP BY status'
                    )}
                    atomicStatus('status.json', {'phase':'waiting', 'pid':os.getpid(), 'eligibleSources':len(work), 'totals':totals})
                except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
                    atomicStatus('status.json', {'phase':'retry', 'pid':os.getpid(), 'error':str(error)[:500]})
                time.sleep(20)


def ensure():
    if not (RUNTIME / 'enabled').is_file():
        return
    with (RUNTIME / 'launcher.lock').open('a') as launcher:
        fcntl.flock(launcher, fcntl.LOCK_EX)
        with (RUNTIME / 'worker.lock').open('a') as workerLock:
            try:
                fcntl.flock(workerLock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                atomicStatus('watchdog.json', {'phase':'running'})
                return
        with (RUNTIME / 'worker.log').open('ab', buffering=0) as log:
            process = subprocess.Popen(
                [str(ETL_PYTHON), '-B', str(SCRIPT), 'testMods', 'run'], stdin=subprocess.DEVNULL,
                stdout=log, stderr=log, start_new_session=True,
            )
        atomicStatus('watchdog.json', {'phase':'started', 'pid':process.pid})


def testModsMain():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('create', 'start', 'run', 'ensure', 'status', 'splitTestInfo',
                                         'loadProductTests', 'materializeG548Sensor', 'materializeG548GpuSummaryDies'))
    parser.add_argument('--product', choices=TEST_PRODUCTS)
    parser.add_argument('--source-content-uid')
    args = parser.parse_args()
    mode = args.mode
    if mode == 'run':
        backfillProductSources()
    elif mode == 'loadProductTests':
        loadProductTests((args.product,) if args.product else TEST_PRODUCTS)
    elif mode == 'splitTestInfo':
        print(jsonText(migrateTestInfo(checkedStore())))
    elif mode == 'materializeG548Sensor':
        store = checkedStore()
        store.config['requestTimeoutSeconds'] = 120
        print(jsonText(materializeG548Sensor(store)))
    elif mode == 'materializeG548GpuSummaryDies':
        store = checkedStore()
        store.config['requestTimeoutSeconds'] = 120
        print(jsonText(materializeG548GpuSummaryDies(store, args.source_content_uid)))
    elif mode == 'ensure':
        ensure()
    elif mode == 'status':
        print(jsonText({
            'enabled':(RUNTIME/'enabled').is_file(),
            'worker':readJson(RUNTIME/'status.json', {}),
            'watchdog':readJson(RUNTIME/'watchdog.json', {}),
        }))
    else:
        created = createTables(checkedStore())
        if mode == 'start':
            RUNTIME.mkdir(parents=True, exist_ok=True)
            (RUNTIME / 'enabled').touch()
            ensure()
        print(jsonText({'tables':list(SCHEMAS), 'created':created, 'mode':mode}))



if __name__ == '__main__':
    if sys.argv[1:2] == ['testMods']:
        del sys.argv[1]
        raise SystemExit(testModsMain())
    if sys.argv[1:]==['decodeOnly']:
        raise SystemExit(runDecodeOnly())
    raise SystemExit(verifiedMain(sys.argv[1:]) if len(sys.argv)>1 and sys.argv[1].startswith('etl') else main())
