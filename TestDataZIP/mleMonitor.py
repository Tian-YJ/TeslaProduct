#!/usr/bin/env python3
"""Read-only ETL/ClickHouse monitor and independent keepalive for TeslaProduct.

No decoding, cleaning, business loading, or email sending is performed here.
Snapshots are consumed by the existing ZIP dashboard. Raw credentials never
enter snapshots. An enabled parser control file authorizes restart after failure.
"""
from __future__ import annotations
import argparse
import collections
import contextlib
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import uuid

HERE=Path(__file__).resolve().parent
RUNTIME=Path('/data/Database/.mleEtl')
PYTHON=Path('/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python')

def readJson(path,default=None):
    try:return json.loads(Path(path).read_text())
    except (OSError,ValueError):return {} if default is None else default

def atomicJson(path,value):
    path=Path(path);temporary=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    with temporary.open('w') as output:
        json.dump(value,output,ensure_ascii=False,separators=(',',':'),allow_nan=False)
        output.flush();os.fsync(output.fileno())
    os.replace(temporary,path)

def nowIso():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')

def probeProcess(pid):
    try:
        root=Path('/proc')/str(int(pid))
        args=root.joinpath('cmdline').read_bytes().split(b'\0')
        if not any(a.endswith(b'/mleParser.py') for a in args):return {'alive':False}
        stat=root.joinpath('stat').read_text().rsplit(')',1)[1].split()
        status={}
        for line in root.joinpath('status').read_text().splitlines():
            if line.startswith(('VmRSS:','VmHWM:')):status[line.split(':')[0]]=int(line.split()[1])*1024
        io={}
        for line in root.joinpath('io').read_text().splitlines():
            key,value=line.split(':',1);io[key]=int(value)
        descendants=[]
        def children(parent):
            try:ids=Path('/proc',str(parent),'task',str(parent),'children').read_text().split()
            except OSError:return
            for child in ids:
                try:
                    childRoot=Path('/proc')/child;childStat=childRoot.joinpath('stat').read_text().rsplit(')',1)[1].split()
                    if childStat[0]=='Z':continue
                    childStatus=childRoot.joinpath('status').read_text().splitlines()
                    rss=next((int(l.split()[1])*1024 for l in childStatus if l.startswith('VmRSS:')),0)
                    descendants.append({'pid':int(child),'rssBytes':rss,'cpuSeconds':sum(int(childStat[i]) for i in [11,12,13,14])/os.sysconf('SC_CLK_TCK')})
                    children(child)
                except (OSError,ValueError,IndexError):pass
        children(pid)
        return {'alive':stat[0] not in ['Z','T','t'],'state':stat[0],'descendants':descendants,
            'cpuSeconds':sum(int(stat[i]) for i in [11,12,13,14])/os.sysconf('SC_CLK_TCK')+sum(c['cpuSeconds'] for c in descendants),
            'rssBytes':status.get('VmRSS',0)+sum(c['rssBytes'] for c in descendants),'peakRssBytes':status.get('VmHWM',0),
            'readBytes':io.get('read_bytes',0),'writeBytes':io.get('write_bytes',0),
            'pid':int(pid)}
    except (OSError,ValueError,IndexError):return {'alive':False}

_queueCache = {}

def collectQueue(config, progress, counts):
    """Read inventories and checkpoints only; never traverse ZIP payloads."""
    global _queueCache
    now = time.monotonic()
    if not _queueCache or now - _queueCache.get('collected', 0) >= 60:
        plan = readJson(RUNTIME/'plan.json')
        packages = plan.get('packages', [])
        planned = {item['sourcePath'] for item in packages}
        inventory = {}
        roots = [Path(config.get('legacyRuntime', '/data/zip/logs/mle_etl_20261101')), RUNTIME]
        identified = None
        for directory in roots:
            path = directory/'queue.sqlite'
            if not path.exists():
                continue
            db = sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=3)
            db.row_factory = sqlite3.Row
            try:
                for row in db.execute('SELECT p.sourcePath,p.packageUid,p.status,p.inventoryComplete,p.error,p.updatedAt,r.mleRefs FROM packageJob p LEFT JOIN packageRollup r USING(packageUid)'):
                    item = dict(row)
                    if item['sourcePath'] not in planned:
                        continue
                    old = inventory.get(item['sourcePath'])
                    if old is None or item['inventoryComplete'] or not old['inventoryComplete']:
                        inventory[item['sourcePath']] = item
            finally:
                db.close()
        oldPath, newPath = roots[0]/'queue.sqlite', RUNTIME/'queue.sqlite'
        if oldPath.exists() and newPath.exists():
            db = sqlite3.connect(oldPath.as_uri()+'?mode=ro', uri=True, timeout=3)
            try:
                # Only use the rollup when the whole inventory belongs to this plan.
                oldPaths = {r[0] for r in db.execute('SELECT sourcePath FROM packageJob')}
                db.execute('ATTACH DATABASE ? AS currentInventory', (newPath.as_uri()+'?mode=ro',))
                newPaths = {r[0] for r in db.execute('SELECT sourcePath FROM currentInventory.packageJob')}
                if oldPaths <= planned and newPaths <= planned:
                    base = db.execute('SELECT mleUnique FROM mleRollup LIMIT 1').fetchone()
                    extra = db.execute('SELECT count(*) FROM currentInventory.mleContent n WHERE NOT EXISTS (SELECT 1 FROM main.mleContent o WHERE o.sha256=n.sha256)').fetchone()[0]
                    identified = (base[0] if base else 0) + extra
            finally:
                db.close()
        rows = []
        for item in packages:
            source = item['sourcePath'];record = inventory.get(source, {})
            status = 'inventoried' if record.get('inventoryComplete') else 'queued'
            if record.get('status') in ['emptyZip', 'noMle', 'failed']:
                status = record['status']
            rows.append({'sourcePath':source,'name':Path(source).name,
                'sourceBytes':item.get('sourceBytes',0),'status':status,
                'mleRefs':record.get('mleRefs'),'updatedAt':record.get('updatedAt'),
                'error':record.get('error'),'inventoryComplete':bool(record.get('inventoryComplete'))})
        _queueCache = {'collected':now,'rows':rows,'identifiedMle':identified,
            'inventoriedZips':sum(r['inventoryComplete'] for r in rows)}
    rows = [dict(row) for row in _queueCache['rows']]
    current = progress.get('currentSourcePath')
    for row in rows:
        row['active'] = row['sourcePath'] == current
    identified = _queueCache.get('identifiedMle')
    known = sum(counts.values())
    return {'zipTotal':len(rows),'inventoriedZips':_queueCache['inventoriedZips'],
        'zipAwaitingInventory':len(rows)-_queueCache['inventoriedZips'],
        'identifiedMle':identified,'pendingCurrentRules':max(0,identified-known) if identified is not None else None,
        'rows':rows}

_fileProgressCache = {}
_fileProgressThread = None


def publishedFileVersions(store, tableNames):
    if 'boardChipInfo' not in tableNames:
        return set(), set()
    publications = store.query("""
        SELECT sourceContentUid,
               argMax(loadAttemptUid,recordSeq) AS attempt,
               argMax(status,recordSeq) AS status,
               argMax(toUInt64OrNull(toString(details.manifest.runCount)),recordSeq) AS runs,
               argMax(toUInt64OrNull(toString(details.manifest.targets.boardChipInfo.rows)),recordSeq) AS expectedRows
        FROM TeslaProduct.operationRecord
        WHERE recordType='publication'
        GROUP BY sourceContentUid
        SETTINGS max_threads=1,max_result_rows=0
    """)
    boardRows = {(row['sourceContentUid'],row['loadAttemptUid']):row['n'] for row in store.query("""
        SELECT sourceContentUid,loadAttemptUid,count() AS n
        FROM TeslaProduct.boardChipInfo GROUP BY sourceContentUid,loadAttemptUid
        SETTINGS max_threads=1,max_result_rows=0
    """)}
    current = {
        row['sourceContentUid']:row for row in publications
        if row['status']=='published' and row['expectedRows']
        and boardRows.get((row['sourceContentUid'],row['attempt']))==row['expectedRows']
    }
    completed = {uid for uid,row in current.items() if row['runs']==0}
    receipts = store.query("""
        SELECT sourceContentUid,loadAttemptUid,
               toString(details.boardLoadAttemptUid) AS parent,
               toString(details.product) AS product,
               toUInt64OrNull(toString(details.runRows)) AS runs,
               toUInt64OrNull(toString(details.testRows)) AS tests
        FROM TeslaProduct.operationRecord
        WHERE recordType='testModsPublication' AND status='published'
          AND toString(details.fullRunReadback)='passed'
        SETTINGS max_threads=1,max_result_rows=0
    """)
    byProduct = collections.defaultdict(list)
    for row in receipts:
        board = current.get(row['sourceContentUid'])
        if board and board['attempt']==row['parent'] and board['runs']==row['runs'] and row['tests'] is not None:
            byProduct[row['product']].append(row)
    for product, items in byProduct.items():
        counts = []
        for name in (f'{product}_ModsRuns', f'{product}_testInfo'):
            if name not in tableNames:
                break
            counts.append({
                (row['sourceContentUid'],row['boardLoadAttemptUid'],row['loadAttemptUid']):row['n']
                for row in store.query(
                    f'SELECT sourceContentUid,boardLoadAttemptUid,loadAttemptUid,count() AS n FROM {store.fullName(name)} '
                    'GROUP BY sourceContentUid,boardLoadAttemptUid,loadAttemptUid SETTINGS max_threads=1,max_result_rows=0'
                )
            })
        if len(counts)==2:
            for row in items:
                key = row['sourceContentUid'],row['parent'],row['loadAttemptUid']
                if counts[0].get(key,0)==row['runs'] and counts[1].get(key,0)==row['tests']:
                    completed.add(row['sourceContentUid'])
        elif len(counts)==1:
            for row in items:
                key=row['sourceContentUid'],row['parent'],row['loadAttemptUid']
                if row['tests']==0 and counts[0].get(key,0)==row['runs']:
                    completed.add(row['sourceContentUid'])
    return set(current), completed


def collectFileProgress(config, store, tableNames):
    """Track the exact ZIP version and count MLE occurrences by their validated content identity."""
    started = time.monotonic()
    if 'payload' in _fileProgressCache and started-_fileProgressCache['collected']<60:
        return _fileProgressCache['payload']
    board, completed = publishedFileVersions(store, tableNames)
    memberships = collections.defaultdict(list)
    for row in store.query("""
        SELECT toString(details.packageUid) AS package,sourceContentUid,
               uniqExact(toString(details.fileUid)) AS occurrences
        FROM TeslaProduct.operationRecord
        WHERE recordType='sourceOccurrence' AND status='registered'
            AND notEmpty(toString(details.fileUid)) AND notEmpty(toString(details.packageUid))
        GROUP BY package,sourceContentUid
        SETTINGS max_threads=1,max_result_rows=0,max_result_bytes=0
    """):
        memberships[row['package']].append((row['sourceContentUid'],row['occurrences']))
    plan = readJson(RUNTIME/'plan.json').get('packages',[])
    planned = {item['sourcePath']:item for item in plan}
    pending = {path:{'bytes':item['sourceBytes'],'state':'inventory'} for path,item in planned.items()}
    decoded, decodeFailed, review = set(), set(), set()
    jobs = {}
    with contextlib.ExitStack() as stack:
        for root in (Path(config.get('legacyRuntime','/data/zip/logs/mle_etl_20261101')),RUNTIME):
            database = root/'queue.sqlite'
            if not database.is_file():
                continue
            db = stack.enter_context(contextlib.closing(sqlite3.connect(database.as_uri()+'?mode=ro',uri=True,timeout=3)))
            rootPlan = {item['sourcePath']:item for item in readJson(root/'plan.json').get('packages',[])}
            for path,uid,sha,status,inventory,mleRefs,mleDone,mleFailed in db.execute(
                'SELECT p.sourcePath,p.packageUid,p.sourceSha256,p.status,p.inventoryComplete,r.mleRefs,r.mleDone,r.mleFailed '
                'FROM packageJob p LEFT JOIN packageRollup r USING(packageUid)'
            ):
                item = planned.get(path)
                original = rootPlan.get(path)
                if not item or not original:
                    continue
                if (item['sourceBytes'],item.get('sourceMtimeNs')) != (original['sourceBytes'],original.get('sourceMtimeNs')):
                    continue
                if inventory and uid and sha:
                    previous = jobs.get(path)
                    if previous and previous[1]!=sha:
                        pending[path]['state']='version'
                    jobs[path]=(uid,sha,mleRefs or 0,mleDone or 0,mleFailed or 0)
                elif status=='failed':
                    pending[path]['state']='review'
            decoded.update(row[0] for row in db.execute("SELECT sha256 FROM mleContent WHERE status='complete'"))
            decodeFailed.update(row[0] for row in db.execute("SELECT sha256 FROM mleContent WHERE status='failed'"))
        checkpoints = RUNTIME/'verifiedState.sqlite'
        if checkpoints.is_file():
            db = stack.enter_context(contextlib.closing(sqlite3.connect(checkpoints.as_uri()+'?mode=ro',uri=True,timeout=3)))
            for uid,status,digest in db.execute('SELECT sourceContentUid,status,canonicalHash FROM contentState'):
                if digest:
                    decoded.add(uid)
                if status in ('hold','reject','failed'):
                    review.add(uid)
        review.update(decodeFailed-decoded)
        decoded.update(board)
        for path,(uid,_,total,decodedInInventory,failedInInventory) in jobs.items():
            progress = pending[path]
            if progress['state']=='version':
                continue
            try:
                stat=Path(path).stat()
            except OSError:
                continue
            if (stat.st_size,stat.st_mtime_ns)!=(planned[path]['sourceBytes'],planned[path].get('sourceMtimeNs')):
                progress['state']='version'
                progress['bytes']=stat.st_size
                continue
            members = memberships.get(uid,())
            registered = sum(count for _,count in members)
            if registered>total:
                progress['state']='review'
                continue
            parsed = sum(count for sha,count in members if sha in decoded)
            loaded = sum(count for sha,count in members if sha in completed)
            partial = sum(count for sha,count in members if sha in board and sha not in completed)
            issues = sum(count for sha,count in members if sha in review and sha not in completed)
            if registered<total:
                parsed=max(parsed,decodedInInventory)
                issues=max(issues,failedInInventory)
            progress.update(state='inventoried',total=total,parsed=min(total,parsed),loaded=loaded,
                            partial=partial,review=issues,registered=registered)
    result={'checkedAt':nowIso(),'files':pending}
    _fileProgressCache.update(collected=started,payload=result,error=None)
    return result


def refreshFileProgress(config, store, tableNames):
    try:
        collectFileProgress(config,store,tableNames)
    except (OSError,RuntimeError,ValueError,sqlite3.Error) as error:
        _fileProgressCache['error']=str(error)[:300]


def fileProgressSnapshot(config, store, tableNames):
    global _fileProgressThread
    now=time.monotonic()
    if ((_fileProgressThread is None or not _fileProgressThread.is_alive())
            and now-_fileProgressCache.get('attempted',-60)>=60):
        _fileProgressCache['attempted']=now
        _fileProgressThread=threading.Thread(
            target=refreshFileProgress,args=(config,store,tableNames),
            name='zip-file-progress',daemon=True,
        )
        _fileProgressThread.start()
    return _fileProgressCache


def collect(previous=None, backgroundFileProgress=False):
    import mleParser
    config=readJson(RUNTIME/'clickhouse.json')
    progress=readJson(RUNTIME/'progress.json')
    checked=time.time();previous=previous or {}
    process=probeProcess(progress.get('pid',0))
    elapsed=checked-previous.get('timestamp',checked)
    before=previous.get('process',{})
    if elapsed>0 and process.get('pid')==before.get('pid'):
        for key,target in [('readBytes','readBytesPerSec'),('writeBytes','writeBytesPerSec')]:
            process[target]=max(0,process.get(key,0)-before.get(key,0))/elapsed
        process['cpuPercent']=max(0,process.get('cpuSeconds',0)-before.get('cpuSeconds',0))*100/elapsed
    report={'checkedAt':nowIso(),'timestamp':checked,'etl':progress,'process':process,
        'keepaliveEnabled':bool(readJson(RUNTIME/'control.json').get('enabled')),
        'dataRoot':'/data/Database','freeBytes':shutil.disk_usage('/data/Database').free,
        'database':{'name':'TeslaProduct','available':False},'recentIssues':[],
        'legacy':{'status':'paused','note':'Legacy complete counts are not ClickHouse publication counts'}}
    report['orderedIngestion']=readJson(RUNTIME/'testModsInfo/productTestsStatus.json')
    legacy=readJson('/data/zip/logs/mle_etl_20261101/progress.json')
    report['legacy'].update(status=legacy.get('status'),totals=legacy.get('totals',{}))
    path=RUNTIME/'verifiedState.sqlite'
    if path.exists():
        db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=3);db.row_factory=sqlite3.Row
        try:
            report['counts']={r['status']:r['n'] for r in db.execute('SELECT status,count(*) n FROM contentState GROUP BY status')}
            report['countsCurrentRules']={r['status']:r['n'] for r in db.execute('SELECT status,count(*) n FROM contentState WHERE ruleFingerprint=? GROUP BY status',(progress.get('ruleFingerprint',''),))}
            recent=[]
            for status in ['hold','reject','failed']:
                recent.extend(dict(r) for r in db.execute('SELECT sourceContentUid,loadAttemptUid,sourcePath,status,error,tests,updatedAt FROM contentState WHERE status=? ORDER BY updatedAt DESC LIMIT 10',(status,)))
            report['recentIssues']=sorted(recent,key=lambda r:r['updatedAt'],reverse=True)[:10]
            stageTotals={r['stage']:dict(r) for r in previous.get('stageTotals',[])} if 'lastMetricEventId' in previous else {}
            sameSession=previous.get('sessionStartedAt')==progress.get('startedAt')
            sessionTotals={r['stage']:dict(r) for r in previous.get('sessionStageTotals',[])} if sameSession else {}
            if not sameSession:
                sessionTotals={r['stage']:dict(r) for r in db.execute('SELECT stage,count(*) AS units,sum(elapsedSec) AS elapsedSec FROM metricEvent WHERE createdAt>=? GROUP BY stage',(progress.get('startedAt','9999'),))}
            report['sessionStartedAt']=progress.get('startedAt')
            last=int(previous.get('lastMetricEventId',0))
            for row in db.execute('SELECT id,stage,elapsedSec,createdAt FROM metricEvent WHERE id>? ORDER BY id',(last,)):
                aggregate=stageTotals.setdefault(row['stage'],{'stage':row['stage'],'units':0,'elapsedSec':0})
                aggregate['units']+=1;aggregate['elapsedSec']+=row['elapsedSec'];last=row['id']
                if sameSession and row['createdAt']>=progress.get('startedAt','9999'):
                    session=sessionTotals.setdefault(row['stage'],{'stage':row['stage'],'units':0,'elapsedSec':0})
                    session['units']+=1;session['elapsedSec']+=row['elapsedSec']
            report['sessionStageTotals']=list(sessionTotals.values())
            report['stageTotals']=list(stageTotals.values());report['lastMetricEventId']=last
            currentCounts=report['counts'];oldCounts=previous.get('counts',{})
            if elapsed>0:
                report['publishedMlePerMinute']=max(0,currentCounts.get('published',0)-oldCounts.get('published',0))*60/elapsed
                currentDone=sum(n for k,n in currentCounts.items() if k in ['published','hold','reject','failed'])
                oldDone=sum(n for k,n in oldCounts.items() if k in ['published','hold','reject','failed'])
                report['reviewedMlePerMinute']=max(0,currentDone-oldDone)*60/elapsed
        finally:db.close()
    try:report['queue']=collectQueue(config,progress,report.get('countsCurrentRules',{}))
    except (OSError,sqlite3.Error,ValueError) as error:report['queueError']=str(error)[:300]
    if config:
        store=mleParser.ClickHouseStore({**config,'requestTimeoutSeconds':8})
        try:
            version=store.query('SELECT version() AS version')[0]['version']
            tables=store.query("SELECT table,sum(rows) AS rows,sum(bytes_on_disk) AS bytesOnDisk,sum(data_compressed_bytes) AS compressedBytes,sum(data_uncompressed_bytes) AS uncompressedBytes,count() AS activeParts FROM system.parts WHERE active AND database='TeslaProduct' GROUP BY table ORDER BY table")
            publications=store.query("SELECT status,count() AS n FROM (SELECT sourceContentUid,argMax(status,recordSeq) AS status FROM TeslaProduct.operationRecord WHERE recordType='publication' GROUP BY sourceContentUid) GROUP BY status")
            report['publicationStates']={r['status']:r['n'] for r in publications}
            report['publishedContentCount']=report['publicationStates'].get('published',0)
            if elapsed>0 and 'publishedContentCount' in previous:report['publishedMlePerMinute']=max(0,report['publishedContentCount']-previous['publishedContentCount'])*60/elapsed
            report['database']={'name':'TeslaProduct','available':True,'version':version,
                'tables':tables,'physicalTableCount':len(tables),'rows':sum(t['rows'] for t in tables),
                'bytesOnDisk':sum(t['bytesOnDisk'] for t in tables)}
            try:
                tableNames={row['table'] for row in tables}
                if backgroundFileProgress:
                    archive=fileProgressSnapshot(config,mleParser.ClickHouseStore(store.config),tableNames)
                    if archive.get('payload'):
                        report['fileProgress']=archive['payload']
                    if archive.get('error'):
                        report['fileProgressError']=archive['error']
                else:
                    report['fileProgress']=collectFileProgress(config,store,tableNames)
            except (OSError,RuntimeError,ValueError,sqlite3.Error) as error:
                report['fileProgressError']=str(error)[:300]
        except Exception as error:report['database']['error']=str(error)[:500]
    report['notice']='Only published versions passed both pre-loading gates and full ClickHouse read-back. Holds retain original facts; failed tests are not discarded.'
    return report

def serviceEnvironment():
    env=dict(os.environ)
    env.setdefault('XDG_RUNTIME_DIR','/run/user/'+str(os.getuid()))
    env.setdefault('DBUS_SESSION_BUS_ADDRESS','unix:path='+env['XDG_RUNTIME_DIR']+'/bus')
    return env

def serviceCommand(*args):
    result=subprocess.run(['systemctl','--user',*args],env=serviceEnvironment(),
        capture_output=True,text=True,timeout=20)
    if result.returncode and args[0] not in ['is-active','show']:
        raise RuntimeError(result.stderr[-1000:])
    return result

def keepAlive():
    control=readJson(RUNTIME/'control.json')
    if not control.get('enabled'):return
    progress=readJson(RUNTIME/'progress.json')
    if progress.get('status') in ['paused','complete','completedWithReview','batchLimitReached']:
        if progress.get('status') in ['complete','completedWithReview']:
            (RUNTIME/'enabled').unlink(missing_ok=True)
            atomicJson(RUNTIME/'control.json',{'enabled':False,'updatedAt':nowIso(),'reason':'All source packages attempted; review remains explicit'})
        return
    if probeProcess(progress.get('pid',0)).get('alive'):return
    # systemd serializes starts and also restarts an unexpectedly failed worker.
    # Do not bypass its backoff if a space wait or restart is already scheduled.
    result=serviceCommand('show','teslaMleParser.service','--property=ActiveState,SubState','--value')
    state=result.stdout.splitlines()
    if 'activating' in state or 'active' in state:return
    result=serviceCommand('start','teslaMleParser.service')
    atomicJson(RUNTIME/'keepaliveStatus.json',{'checkedAt':nowIso(),'exitCode':result.returncode,
        'message':'Parser user service started; monitor owns keepalive'})

def run(interval):
    RUNTIME.mkdir(parents=True,exist_ok=True)
    with (RUNTIME/'monitor.lock').open('a') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return
        previous=readJson(RUNTIME/'monitor.json')
        while True:
            try:
                keepAlive();snapshot=collect(previous,backgroundFileProgress=True)
                atomicJson(RUNTIME/'monitor.json',snapshot)
                samples=RUNTIME/'monitorSamples.jsonl'
                if samples.exists() and samples.stat().st_size>20*1024**2:
                    os.replace(samples,RUNTIME/'monitorSamples.previous.jsonl')
                with samples.open('a') as output:
                    compact={k:v for k,v in snapshot.items() if k not in ['legacy','recentIssues','queue','fileProgress']}
                    output.write(json.dumps(compact,ensure_ascii=False,separators=(',',':'))+'\n')
                previous=snapshot
            except Exception as error:
                atomicJson(RUNTIME/'monitorError.json',{'checkedAt':nowIso(),'error':str(error)[:1500]})
            time.sleep(interval)

def installService(startParser=True):
    units=Path.home()/'.config/systemd/user'
    units.mkdir(parents=True,exist_ok=True)
    (units/'teslaMleMonitor.service').write_text('[Unit]\nDescription=TeslaProduct verified MLE ETL monitor and keepalive\nAfter=teslaClickHouse.service\n[Service]\nExecStart='+str(PYTHON)+' -B '+str(HERE/'mleMonitor.py')+' run\nRestart=always\nRestartSec=10\nNice=15\n[Install]\nWantedBy=default.target\n')
    (units/'teslaMleParser.service').write_text('[Unit]\nDescription=TeslaProduct November 1 validated ETL\nAfter=teslaClickHouse.service teslaMleMonitor.service\nRequires=teslaClickHouse.service\n[Service]\nType=simple\nExecCondition=/usr/bin/test -f '+str(RUNTIME/'enabled')+'\nExecStart='+str(PYTHON)+' -B '+str(HERE/'mleParser.py')+' etlRun\nRestart=on-failure\nRestartSec=30\nNice=10\nIOSchedulingClass=idle\nTimeoutStopSec=45\n[Install]\nWantedBy=default.target\n')
    serviceCommand('daemon-reload')
    serviceCommand('enable','teslaClickHouse.service','teslaMleMonitor.service','teslaMleParser.service')
    serviceCommand('restart','teslaMleMonitor.service')
    if startParser:
        if (RUNTIME/'decode-only.enabled').exists():
            (RUNTIME/'decode-only.enabled').unlink()
            serviceCommand('stop','teslaMleDecodeOnly.service')
        atomicJson(RUNTIME/'control.json',{'enabled':True,'updatedAt':nowIso(),'owner':'mleMonitor.py'})
        (RUNTIME/'enabled').touch()
        progress=readJson(RUNTIME/'progress.json')
        if progress.get('status') in ['batchLimitReached','paused']:
            atomicJson(RUNTIME/'progress.json',{**progress,'status':'resuming','updatedAt':nowIso()})
        serviceCommand('start','teslaMleParser.service')
    print('Independent parser and monitor keepalive services enabled')

def pauseParser():
    atomicJson(RUNTIME/'control.json',{'enabled':False,'updatedAt':nowIso(),'owner':'mleMonitor.py'})
    (RUNTIME/'enabled').unlink(missing_ok=True)
    serviceCommand('stop','teslaMleParser.service')
    previous=readJson(RUNTIME/'progress.json')
    atomicJson(RUNTIME/'progress.json',{**previous,'status':'paused','stage':'paused','updatedAt':nowIso()})
    print('Parser paused; monitor stays online')

def startDecodeOnly():
    if (RUNTIME/'enabled').exists() or readJson(RUNTIME/'control.json').get('enabled'):
        raise RuntimeError('Pause the final loader first')
    units=Path.home()/'.config/systemd/user'
    units.mkdir(parents=True,exist_ok=True)
    unit=units/'teslaMleDecodeOnly.service'
    unit.write_text('[Unit]\nDescription=TeslaProduct MLE decoding and local validation\n'
        '[Service]\nType=simple\nExecCondition=/usr/bin/test -f '+str(RUNTIME/'decode-only.enabled')+
        '\nExecCondition=/usr/bin/test ! -f '+str(RUNTIME/'enabled')+
        '\nExecStart='+str(PYTHON)+' -B '+str(HERE/'mleParser.py')+' decodeOnly'
        '\nRestart=on-failure\nRestartSec=120\nSuccessExitStatus=2\nNice=10\n'
        'IOSchedulingClass=idle\n[Install]\nWantedBy=default.target\n')
    (RUNTIME/'decode-only.enabled').touch()
    serviceCommand('daemon-reload')
    serviceCommand('enable','--now',unit.name)
    print('Decode-only service started')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=['once','run','start','install','ensure','pause','status','startDecodeOnly'])
    parser.add_argument('--interval',type=int,default=10)
    args=parser.parse_args()
    if args.mode in ['start','install']:installService(startParser=args.mode=='start')
    elif args.mode=='ensure':keepAlive()
    elif args.mode=='pause':pauseParser()
    elif args.mode=='startDecodeOnly':startDecodeOnly()
    elif args.mode=='status':print(json.dumps(readJson(RUNTIME/'monitor.json'),ensure_ascii=False,indent=2))
    elif args.mode=='run':run(max(3,args.interval))
    else:
        result=collect(readJson(RUNTIME/'monitor.json'));atomicJson(RUNTIME/'monitor.json',result)
        print(json.dumps(result,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
