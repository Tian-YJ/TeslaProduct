#!/usr/bin/env python3
"""ZIP 下载、NAS 复制与只读看板统一入口。

本文件内划分四个独立逻辑模块；自定义函数和方法采用小驼峰命名。
私有方法保留前导下划线，Python 特殊方法和 HTTP 钩子保持必要的框架兼容：
  COPY              NAS -> .122 / 三机暂存、ZIP 校验、SSH 回传和复制保活。
  DIRECT_DOWNLOAD   原脚本的远端 FTP 十月直下逻辑，与 NAS copy 独立。
  DASHBOARD         远端/本机对账、HTML 模板与只读 HTTP 服务。
  LIVE_RECOVERY     实时小时 ZIP 三机补下载、NAS 优先、受限回传和三小时观察。

用法：
  python3 download.py dashboard --ensure-serving
  python3 download.py dashboard --render-only
  python3 download.py copy --nas-live-mode ensure --nas-live-base /data/zip/logs/nas_live_copy_20261109
  python3 download.py copy --keepalive --src /mnt/HDZipPackage --dst /data/zip
  python3 download.py direct --sync-config-dir /data/zip/logs/sync_config_latest

兼容已有 --serve、--ensure-serving、--worker、--nas-live-mode、
--download-october 等参数。无参数时生成看板。
所有新任务和保活均使用 download.py；旧名称只用于识别迁移中尚未结束的进程，
不要求旧脚本文件或链接存在。
11 月分布式 FTP 补下载仍沿用现有 runtime worker，本次不迁移它们的下载状态。
"""
from __future__ import annotations
from types import ModuleType

# ==================== 共用配置与基础函数 ====================
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

DEFAULT_SRC = Path("/mnt/HDZipPackage")
DEFAULT_DST = Path("/data/zip")
DEFAULT_LOG = Path("/data/zip/logs/hd_zip_land_copy.log")
DEFAULT_STATE = Path("/data/zip/logs/hd_zip_land_copy.state.json")
DEFAULT_PID = Path("/data/zip/logs/hd_zip_land_copy.pid")
DEFAULT_OCT_LOG = Path("/data/zip/logs/hd_zip_download_october.log")
DEFAULT_OCT_STATE = Path("/data/zip/logs/hd_zip_download_october.state.json")
DEFAULT_SYNC_SRC = Path("/data/zip")
DEFAULT_SYNC_DST = Path("/mnt/zip223")
DEFAULT_SYNC_LOG = Path("/data/zip/logs/hd_zip_sync_keepalive.log")
DEFAULT_SYNC_PID = Path("/data/zip/logs/hd_zip_sync_keepalive.pid")
DEFAULT_SYNC_TARGET_SOURCE = "10.23.200.223:/data/zip"
SYNC_CONFIG_CANDIDATES = (
    Path("/home/tesla_pde/LogParser/SyncFTPLogs"),
    Path("/home/tesla_pde/LogParserGit/LogParser/SyncFTPLogs"),
    Path.home() / "LogParser" / "SyncFTPLogs",
    Path.home() / "LogParserGit" / "LogParser" / "SyncFTPLogs",
)
POLL_SECONDS = 5
DISCOVERY_DAYS = 3
STABLE_POLLS = 2
OCT_NAME_RE = re.compile(r"_202610(\d{2})")
OCT_TIMESTAMP_RE = re.compile(r"_(202610\d{4})")
LFTP_ROOTS = (
    "/netapp-hq14/consumers/engineering",
    "/rno2-cdot19-corp01/opsdata03/Engineering03",
)

def verifiedNasRetentionKeys(tasks):
    """Return November ZIP identities backed by a verified NAS retention receipt."""
    root = Path('/data/zipTaskStaging/nasCopyRetained')
    keys = set()
    for task in tasks.values():
        if task.get('storage_host') != '10.22.24.123' or task.get('status') != 'landed_verified':
            continue
        target = Path(task.get('target') or '')
        name = Path(task.get('source_relative') or '').name
        size = task.get('expected_bytes')
        if (root not in target.parents or '..' in target.parts or target.name != name
                or not re.search(r'_(202611\d{4})_\d{10}\.zip$', name, re.I)
                or not isinstance(size, int) or size < 22
                or not re.fullmatch(r'[0-9a-f]{64}', task.get('sha256') or '')):
            continue
        keys.add((name, size))
    return keys

def log(log_path: Path, msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")

def loadState(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"sizes": {}}

def saveState(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp, path)

def _cmdline(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    except OSError:
        return ""

def _ensureDirs(dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    (dst / "logs").mkdir(parents=True, exist_ok=True)

# ==================== 模块一：NAS COPY ====================
def _buildCopyModule():
    """模块一：NAS copy、校验、回传和保活。

只读取 NAS 原文件；复制与远端 FTP 下载相互独立。
保留当前队列、日志、端口绑定和完整度判定规则，不在本次合并中调整。
"""
    def recentDayDirs(site_root: Path, days: int) -> list[Path]:
        today = datetime.now().date()
        out: list[Path] = []
        for offset in range(days):
            d = today.fromordinal(today.toordinal() - offset)
            day_dir = site_root / f"{d.year:04d}" / f"{d.month:02d}" / f"{d.day:02d}"
            if day_dir.is_dir():
                out.append(day_dir)
        return out

    def isCompleteZip(path: Path) -> bool:
        if not path.is_file() or path.name.startswith("."):
            return False
        lower = path.name.lower()
        if (
            lower.endswith(".part")
            or ".part." in lower
            or lower.endswith(".lftp-pget-status")
            or ".partial." in lower
        ):
            return False
        return lower.endswith(".zip")

    def candidateZips(src_root: Path, days: int) -> list[Path]:
        found: list[Path] = []
        for site in sorted(src_root.glob("*_1h_zip")):
            if not site.is_dir():
                continue
            for day_dir in recentDayDirs(site, days):
                try:
                    entries = list(day_dir.iterdir())
                except OSError:
                    continue
                for path in entries:
                    if isCompleteZip(path):
                        found.append(path)
        return found

    def alreadyCopied(src: Path, dst: Path) -> bool:
        if not dst.is_file():
            return False
        try:
            ss, ds = src.stat(), dst.stat()
            return ss.st_size == ds.st_size and ss.st_size > 0
        except OSError:
            return False

    def copyFile(src: Path, src_root: Path, dst_root: Path, log_path: Path) -> bool:
        rel = str(src.relative_to(src_root))
        dst = dst_root / rel
        try:
            st = src.stat()
        except OSError as err:
            log(log_path, f"FAIL {rel} err={err}")
            return False
        if st.st_size <= 0:
            log(log_path, f"skip_empty {rel}")
            return False
        if alreadyCopied(src, dst):
            return False

        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(dst.name + f".partial.{os.getpid()}")
        try:
            shutil.copy2(src, tmp)
            try:
                if src.stat().st_size != st.st_size:
                    tmp.unlink(missing_ok=True)
                    log(log_path, f"skip_grew {rel}")
                    return False
            except OSError as err:
                tmp.unlink(missing_ok=True)
                log(log_path, f"FAIL {rel} err={err}")
                return False
            os.replace(tmp, dst)
        except Exception as err:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
            log(log_path, f"FAIL {rel} err={err}")
            return False
        log(log_path, f"copied {rel} bytes={dst.stat().st_size}")
        return True

    def copyOneStable(
        src: Path,
        src_root: Path,
        dst_root: Path,
        log_path: Path,
        sizes: dict,
        stable_polls: int = STABLE_POLLS,
    ) -> bool:
        rel = str(src.relative_to(src_root))
        dst = dst_root / rel
        try:
            st = src.stat()
        except OSError:
            sizes.pop(rel, None)
            return False
        if st.st_size <= 0:
            return False
        if alreadyCopied(src, dst):
            sizes.pop(rel, None)
            return False

        prev = sizes.get(rel)
        cur = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "stable": 0}
        if prev and prev.get("size") == cur["size"] and prev.get("mtime_ns") == cur["mtime_ns"]:
            cur["stable"] = int(prev.get("stable", 0)) + 1
        sizes[rel] = cur
        if cur["stable"] < stable_polls:
            return False
        ok = copyFile(src, src_root, dst_root, log_path)
        if ok:
            sizes.pop(rel, None)
        return ok

    def runWatchCycle(
        src_root: Path,
        dst_root: Path,
        days: int,
        log_path: Path,
        state: dict,
    ) -> int:
        sizes = state.setdefault("sizes", {})
        n = 0
        seen = set()
        for src in candidateZips(src_root, days):
            rel = str(src.relative_to(src_root))
            seen.add(rel)
            if copyOneStable(src, src_root, dst_root, log_path, sizes):
                n += 1
        for key in list(sizes):
            if key not in seen:
                sizes.pop(key, None)
        return n

    def todayPathZips(src_root: Path, day=None) -> list[Path]:
        day = day or datetime.now().date()
        found: list[Path] = []
        for site in sorted(src_root.glob("*_1h_zip")):
            day_dir = site / f"{day.year:04d}" / f"{day.month:02d}" / f"{day.day:02d}"
            if not day_dir.is_dir():
                continue
            try:
                entries = list(day_dir.iterdir())
            except OSError:
                continue
            for path in entries:
                if isCompleteZip(path):
                    found.append(path)
        return found

    def mtimeTodayUnderYesterday(src_root: Path, day=None) -> list[Path]:
        day = day or datetime.now().date()
        yday = day.fromordinal(day.toordinal() - 1)
        start = datetime(day.year, day.month, day.day).timestamp()
        end = datetime(day.year, day.month, day.day, 23, 59, 59).timestamp() + 1
        found: list[Path] = []
        for site in sorted(src_root.glob("*_1h_zip")):
            day_dir = site / f"{yday.year:04d}" / f"{yday.month:02d}" / f"{yday.day:02d}"
            if not day_dir.is_dir():
                continue
            try:
                entries = list(day_dir.iterdir())
            except OSError:
                continue
            for path in entries:
                if not isCompleteZip(path):
                    continue
                try:
                    mtime = path.stat().st_mtime
                except OSError:
                    continue
                if start <= mtime < end:
                    found.append(path)
        return found

    def runCatchupToday(src_root: Path, dst_root: Path, log_path: Path, day=None) -> dict:
        day = day or datetime.now().date()
        sources = todayPathZips(src_root, day) + mtimeTodayUnderYesterday(src_root, day)
        uniq = {str(p): p for p in sources}
        sources = sorted(uniq.values(), key=lambda p: str(p))
        missing = [
            src
            for src in sources
            if not alreadyCopied(src, dst_root / src.relative_to(src_root))
        ]
        log(
            log_path,
            f"catchup_today start day={day} scanned={len(sources)} missing={len(missing)}",
        )
        copied = 0
        failed = 0
        for src in missing:
            rel = str(src.relative_to(src_root))
            try:
                size = src.stat().st_size
            except OSError:
                size = -1
            log(log_path, f"catchup_begin {rel} bytes={size}")
            if copyFile(src, src_root, dst_root, log_path):
                copied += 1
            elif alreadyCopied(src, dst_root / rel):
                pass
            else:
                failed += 1
        summary = {
            "day": str(day),
            "scanned": len(sources),
            "missing": len(missing),
            "copied": copied,
            "failed": failed,
        }
        log(
            log_path,
            f"catchup_today done scanned={summary['scanned']} missing={summary['missing']} "
            f"copied={summary['copied']} failed={summary['failed']}",
        )
        return summary

    def workerAlive(pid_path: Path) -> int | None:
        try:
            pid = int(pid_path.read_text().strip())
        except (OSError, ValueError):
            return None
        if pid <= 0:
            return None
        try:
            os.kill(pid, 0)
        except OSError:
            return None
        cmd = _cmdline(pid)
        # 仅识别在途旧进程；启动子任务一律使用 download.py。
        if not any(name in cmd for name in ("download.py", "hd_zip_land_copy.py")) or "--keepalive" in cmd:
            return None
        return pid

    def launchWorker(script: Path, worker_args: list[str], pid_path: Path, log_path: Path) -> int:
        cmd = [sys.executable, str(script), "--worker", *worker_args]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        pid_path.parent.mkdir(parents=True, exist_ok=True)
        pid_path.write_text(str(proc.pid), encoding="utf-8")
        log(log_path, f"keepalive launching worker pid={proc.pid}")
        return proc.pid

    def runKeepalive(
        script: Path,
        worker_args: list[str],
        log_path: Path,
        pid_path: Path = DEFAULT_PID,
        check_every: float = 10.0,
        restart_delay: float = 3.0,
    ) -> None:
        log(
            log_path,
            f"keepalive_start pid={os.getpid()} script={script} "
            f"check_every={check_every}s restart_delay={restart_delay}s",
        )
        stopping = {"flag": False}

        def _stop(signum, _frame):
            stopping["flag"] = True
            log(log_path, f"keepalive_signal {signum}")

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)

        while not stopping["flag"]:
            if workerAlive(pid_path) is None:
                log(log_path, "keepalive poller missing; restarting")
                try:
                    launchWorker(script, worker_args, pid_path, log_path)
                except Exception as err:
                    log(log_path, f"keepalive_launch_fail err={err}")
                time.sleep(restart_delay)
            time.sleep(check_every)
        log(log_path, "keepalive_exit")

    def runWorker(args: argparse.Namespace) -> int:
        if not args.src.is_dir():
            print(f"src missing: {args.src}", file=sys.stderr)
            return 2
        _ensureDirs(args.dst)
        args.pid.write_text(str(os.getpid()), encoding="utf-8")
        state = loadState(args.state)
        log(
            args.log,
            f"worker_start pid={os.getpid()} src={args.src} dst={args.dst} "
            f"days={args.days} interval={args.interval}",
        )
        while True:
            try:
                n = runWatchCycle(args.src, args.dst, args.days, args.log, state)
                saveState(args.state, state)
                if n:
                    log(args.log, f"cycle_copied={n}")
            except Exception as err:
                log(args.log, f"cycle_error {err}")
            time.sleep(args.interval)

    def _mountSource(path: Path) -> str:
        result = subprocess.run(
            ["findmnt", "-rn", "-T", str(path), "-o", "SOURCE"],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            return ""
        return result.stdout.strip()

    def _rsyncRunning(source: Path, target: Path) -> bool:
        source_arg = f"{source}/"
        target_arg = f"{target}/"
        for cmdline_path in Path("/proc").glob("[0-9]*/cmdline"):
            try:
                args = [
                    item.decode(errors="replace")
                    for item in cmdline_path.read_bytes().split(b"\0")
                    if item
                ]
            except OSError:
                continue
            if "rsync" not in [Path(item).name for item in args]:
                continue
            if source_arg in args and target_arg in args:
                return True
        return False

    def runSyncKeepalive(
        source: Path,
        target: Path,
        log_path: Path,
        pid_path: Path,
        expected_target_source: str,
        check_every: float = 10.0,
    ) -> None:
        stopping = {"flag": False}
        child: subprocess.Popen | None = None

        def _stop(signum, _frame):
            stopping["flag"] = True
            log(log_path, f"sync_keepalive_signal {signum}")
            if child is not None and child.poll() is None:
                child.terminate()

        signal.signal(signal.SIGTERM, _stop)
        signal.signal(signal.SIGINT, _stop)
        pid_path.parent.mkdir(parents=True, exist_ok=True)
        pid_path.write_text(str(os.getpid()), encoding="utf-8")
        log(
            log_path,
            f"sync_keepalive_start pid={os.getpid()} source={source} target={target}",
        )

        waiting_for_existing = False
        try:
            while not stopping["flag"]:
                target_source = _mountSource(target)
                if target_source != expected_target_source:
                    log(
                        log_path,
                        f"sync_target_unavailable source={target_source or 'none'}",
                    )
                    time.sleep(check_every)
                    continue

                if _mountSource(source) == target_source:
                    log(log_path, "sync_source_and_target_same migration_complete")
                    return

                if _rsyncRunning(source, target):
                    if not waiting_for_existing:
                        log(log_path, "sync_existing_rsync_detected waiting")
                        waiting_for_existing = True
                    time.sleep(check_every)
                    continue

                waiting_for_existing = False
                log(log_path, "sync_rsync_missing starting_incremental")
                log_path.parent.mkdir(parents=True, exist_ok=True)
                with log_path.open("a", encoding="utf-8") as output:
                    child = subprocess.Popen(
                        [
                            "rsync",
                            "-rlt",
                            "--partial",
                            "--info=stats2",
                            f"{source}/",
                            f"{target}/",
                        ],
                        stdin=subprocess.DEVNULL,
                        stdout=output,
                        stderr=subprocess.STDOUT,
                    )
                    status = child.wait()
                child = None
                log(log_path, f"sync_rsync_exit status={status}")
                if not stopping["flag"]:
                    time.sleep(check_every)
        finally:
            try:
                if pid_path.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    pid_path.unlink()
            except OSError:
                pass
            log(log_path, "sync_keepalive_exit")

    NAS_LIVE_PROGRAM = r'''#!/usr/bin/env python3
"""Distributed NAS landing capture. Only reads NAS; publishes complete ZIPs.
The coordinator owns disjoint work lists and a versioned receiver allowlist.
Workers and the existing FTP/NAS copy tasks are separate processes.
"""
from __future__ import annotations
import argparse
import concurrent.futures
from datetime import datetime,timedelta,timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path,PurePosixPath
import shlex
import shutil
import stat
import subprocess
import sys
import time
import zipfile
import zlib
import socket
import threading
import re

SELF=Path(__file__).resolve()
MASTER=Path('/data/zip/logs/nas_live_copy_20261109')
DEST=Path('/data/zip')
NAS=Path('/mnt/HDZipPackage')
EXPECTED_MOUNT='10.23.200.238:/volume1/LogsAndReports'
BUF=4*1024*1024
REMOTE_BASE='/home/tesla_pde/nas_live_copy_20261109'
HOSTS=['10.22.24.122','10.22.24.123','10.22.24.128']

def now():return datetime.now(timezone(timedelta(hours=8))).isoformat(timespec='seconds')
def read(p,default=None):
    try:return json.loads(Path(p).read_text())
    except (OSError,ValueError):return default

def atomic(p,value):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True)
    t=p.with_name(p.name+'.tmp.'+str(os.getpid()))
    with t.open('w') as f:json.dump(value,f,ensure_ascii=False);f.flush();os.fsync(f.fileno())
    os.replace(t,p)

def event(base,name,**data):
    with (base/'events.jsonl').open('a') as f:f.write(json.dumps({'time':now(),'event':name,**data},ensure_ascii=False)+'\n')

def digest(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(BUF),b''):h.update(b)
    return h.hexdigest()

def safeRelative(value):
    p=PurePosixPath(value)
    if p.is_absolute() or '..' in p.parts or not p.name.lower().endswith('.zip'):raise ValueError('Unsafe relative path')
    return p

def mounted(source):
    for line in Path('/proc/mounts').read_text().splitlines():
        p=line.split()
        if len(p)>2 and p[1]==str(source) and p[0]==EXPECTED_MOUNT and p[2].startswith('nfs'):return True
    return False

def readableSource(source):
    try:
        if not mounted(source):return False,'NAS not mounted'
        with os.scandir(source) as entries:next(entries,None)
        return True,None
    except OSError as e:return False,'NAS unreadable: '+str(e.errno)

def live(pidpath,role):
    try:
        pid=int(pidpath.read_text());args=Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
        # 旧 worker 保持当前读取不中断；其命令行可留旧名，但不再依赖旧文件。
        legacy_paths={SELF,SELF.with_name('hd_zip_land_copy.py')}
        if SELF.parent.name=='TestDataZIP':legacy_paths.add(SELF.parent.parent/'hd_zip_land_copy.py')
        scripts=[Path(os.fsdecode(arg)) for arg in args if arg and arg.endswith(b'.py')]
        matches=any(path in legacy_paths or path.resolve()==SELF for path in scripts)
        return pid if matches and b'--nas-live-mode' in args and role.encode() in args else None
    except (OSError,ValueError):return None

def run(cmd,**kwargs):
    p=subprocess.run(cmd,capture_output=True,**kwargs)
    if p.returncode:raise RuntimeError(p.stderr.decode(errors='replace')[-1000:] if isinstance(p.stderr,bytes) else p.stderr[-1000:])
    return p.stdout

def ssh(host,code,timeout=15,stdin=None):
    return run(['ssh','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oConnectTimeout=8','tesla_pde@'+host,'python3 -c '+shlex.quote(code)],input=stdin,timeout=timeout,start_new_session=True)

def checkpoint(base,cfg,phase='watching',current=None,**extra):
    good,error=readableSource(Path(cfg['source']))
    old=read(base/'state.json',{})
    state={**old,'pid':os.getpid(),'updated_at':now(),'host':cfg['host'],'phase':phase,'source_available':good,'source_error':error,'source':cfg['source'],'stage_root':cfg['stage_root'],'return_interface':cfg.get('return_interface'),'return_bind_address':cfg.get('return_bind_address'),'current':current,**extra}
    try:state['available_bytes']=shutil.disk_usage(cfg['stage_root']).free
    except OSError:state['available_bytes']=None
    atomic(base/'state.json',state)

def receiverCmd(cfg,item,action,checksum=None):
    words=['nas-copy',action,item['receiver_id']]
    if checksum:words.append(checksum)
    cmd=['ssh']
    if cfg.get('return_interface'):
        command=shlex.join([sys.executable,'-B',str(SELF),'--nas-live-mode','proxy','--nas-live-base',cfg['proxy_base']])
        cmd+=['-oProxyCommand='+command]
    if cfg.get('return_known_hosts'):cmd+=['-oUserKnownHostsFile='+cfg['return_known_hosts']]
    alias=cfg.get('return_host_key_alias','10.22.24.122');user=cfg.get('return_user','tesla_product')
    remote=' '.join(shlex.quote(x) for x in words)
    if cfg.get('return_script'):
        remote='NAS_COPY_REQUEST='+shlex.quote(remote)+' '+shlex.join(['python3','-B',cfg['return_script'],'--nas-live-mode','sink','--nas-live-base',cfg['return_sink_base']])
    return cmd+['-i',cfg['identity'],'-oIdentitiesOnly=yes','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oHostKeyAlias='+alias,'-oConnectTimeout=12','-oServerAliveInterval=20','-oServerAliveCountMax=3',user+'@'+cfg.get('return_address','10.22.24.110'),remote]

def receiver(cfg,item,action,checksum=None):return json.loads(run(receiverCmd(cfg,item,action,checksum),timeout=1800 if action=='install' else 60,text=True))



def activeOriginal():
    result=set()
    try:
        pid=int(Path('/data/zip/logs/hd_zip_land_copy.pid').read_text())
        for f in Path('/proc/'+str(pid)+'/fd').iterdir():
            try:
                p=Path(os.readlink(f));suffix='.partial.'+str(pid)
                if p.name.endswith(suffix):result.add(str(p.with_name(p.name[:-len(suffix)]).relative_to(DEST)))
            except (OSError,ValueError):pass
    except (OSError,ValueError):pass
    return result

def candidates():
    if not mounted(NAS):raise RuntimeError('Expected NAS mount missing')
    result=[];skip=activeOriginal();today=datetime.now().date()
    for site in NAS.glob('*_1h_zip'):
        for offset in range(3):
            folder=site/(today-timedelta(days=offset)).strftime('%Y/%m/%d')
            try:
                with os.scandir(folder) as entries:entries=list(entries)
            except FileNotFoundError:continue
            except OSError:raise
            for e in entries:
                if e.name.startswith('.') or not e.name.lower().endswith('.zip') or '.partial.' in e.name or '.part.' in e.name:continue
                try:
                    s=e.stat();relative=str(Path(e.path).relative_to(NAS))
                    if not stat.S_ISREG(s.st_mode) or s.st_size<=0:continue
                    dest=DEST/relative
                    # Published files are recorded in the durable reconciliation ledger.
                    token=hashlib.sha256((relative+'|'+str(s.st_size)+'|'+str(s.st_mtime_ns)).encode()).hexdigest()[:24]
                    target_relative=relative if not dest.exists() or dest.stat().st_size==s.st_size else str(PurePosixPath('_nas_versions')/token/relative)
                    result.append({'receiver_id':token,'source_relative':relative,'relative_path':target_relative,'target_path':str(DEST/target_relative),'expected_bytes':s.st_size,'source_mtime_ns':s.st_mtime_ns})
                except OSError:raise
    return sorted(result,key=lambda x:(x['source_mtime_ns'],x['expected_bytes'],x['source_relative']))



def ensure(base):
    cfg=read(base/'job.json')
    if cfg.get('enabled',True) is False:return
    role=cfg['role'];base.mkdir(parents=True,exist_ok=True)
    with (base/'launcher.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if live(base/'worker.pid',role):return
        with (base/'worker.log').open('ab',buffering=0) as log:
            subprocess.Popen([sys.executable,'-B',str(SELF),'--nas-live-mode',role,'--nas-live-base',str(base)],stdin=subprocess.DEVNULL,stdout=log,stderr=log,start_new_session=True)
        for _ in range(30):
            if live(base/'worker.pid',role):return
            time.sleep(.1)
        raise RuntimeError('NAS role did not start')


def boundReturnProxy(base):
    """SSH transport bound to the configured NIC, without host route changes."""
    cfg=read(Path(base)/'job.json');device=cfg['return_interface'];address=cfg['return_bind_address'];target=cfg.get('return_address','10.22.24.110')
    if cfg.get('host')!='10.22.24.128' or device!='enp3s0' or address!='10.22.24.128' or target not in ('10.22.24.110','10.22.24.122','10.22.24.123'):raise RuntimeError('Unexpected bound NAS return endpoint')
    if int((Path('/sys/class/net')/device/'speed').read_text())<1000:raise RuntimeError('NAS return NIC is below 1000 Mbps; no fallback allowed')
    connection=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    connection.settimeout(12)
    connection.setsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,device.encode()+b'\0')
    connection.bind((address,0));connection.connect((target,22));connection.settimeout(None)
    event(Path(base),'RETURN_CONNECTED',pid=os.getpid(),interface=device,local_address=connection.getsockname()[0],target_address=target,link_mbps=int((Path('/sys/class/net')/device/'speed').read_text()),socket_device=connection.getsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,32).rstrip(b'\0').decode())
    def upload():
        try:
            while True:
                chunk=os.read(0,256*1024)
                if not chunk:break
                connection.sendall(chunk)
        except OSError:pass
        finally:
            try:connection.shutdown(socket.SHUT_WR)
            except OSError:pass
    threading.Thread(target=upload,daemon=True).start()
    try:
        while True:
            chunk=connection.recv(256*1024)
            if not chunk:break
            view=memoryview(chunk)
            while view:
                n=os.write(1,view)
                if n<=0:raise RuntimeError('SSH transport output closed')
                view=view[n:]
    finally:connection.close()

def entry(role,base):
    if role=='storage123':configureStorage(Path(base));return
    if role=='proxy':boundReturnProxy(base);return
    base=Path(base);base.mkdir(parents=True,exist_ok=True)
    if role=='ensure':ensure(base);return
    with (base/'worker.lock').open('w') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return
        (base/'worker.pid').write_text(str(os.getpid()))
        if role=='coordinator':coordinator(base)
        elif role=='worker':worker(base)
        else:raise ValueError('Invalid NAS role')

# Persistent FIFO and capture/publish pipeline, revision 2026-11-10.
import threading
from collections import Counter

def stagePath(cfg,item):
    relative=str(safeRelative(item['relative_path']))
    staged_relative=str(safeRelative(item.get('staging_relative_path',relative)))
    if cfg.get('capture_local'):
        p=Path(cfg.get('original_destination','/data/zip'))/staged_relative
        return p.with_name(p.name+'.partial.nas_live.'+item['receiver_id'])
    target=Path(cfg['destination'])/relative
    if cfg['local']:
        primary=target.with_name(target.name+'.partial.nas_live.'+item['receiver_id'])
        if retainMode(cfg) and cfg.get('legacy_stage_root') and not primary.exists():
            legacy=Path(cfg['legacy_stage_root'])/staged_relative
            legacy=legacy.with_name(legacy.name+'.partial.'+item['receiver_id'])
            if legacy.is_file():return legacy
        return primary
    p=Path(cfg['stage_root'])/staged_relative
    return p.with_name(p.name+'.partial.'+item['receiver_id'])

def fifoKey(item):
    # Imported tasks have no reliable observation time. Preserve that fact and
    # order their backlog by source mtime, before newly observed arrivals.
    return (0 if not item.get('first_seen_at') else 1,item.get('first_seen_at') or str(item['source_mtime_ns']).zfill(20),item['source_mtime_ns'],item['expected_bytes'],item['receiver_id'])

def queueUpdate(tasks,observed,stamp,receipts=None):
    seen={x['receiver_id'] for x in observed}
    for item in observed:
        token=item['receiver_id']
        if token not in tasks:tasks[token]={**item,'first_seen_at':stamp,'enqueued_at':stamp,'status':'queued'}
        t=tasks[token];t['last_seen_at']=stamp;t['source_present']=True
        if t.get('status') in ('source_missing','needs_remote_recovery'):t['status']='queued';t['source_returned_at']=stamp
    for token,t in tasks.items():
        if token not in seen:
            # An out-of-window item is retained without claiming deletion.
            try:day=datetime.strptime('/'.join(PurePosixPath(t['source_relative']).parts[1:4]),'%Y/%m/%d').date()
            except ValueError:day=datetime.now().date()
            if day<(datetime.now().date()-timedelta(days=2)):
                t['source_observation']='outside_scan_window'
            else:
                if t.get('source_present') is not False:t.setdefault('source_missing_at',stamp)
                t['source_present']=False
                if t.get('status') not in ('landed_verified','landed_size_match','capturing','staged','validating','transferring','invalid_zip'):
                    t['status']='needs_remote_recovery'
            # Receipts still apply after a source leaves the NAS scan window.
        r=(receipts or {}).get(token)
        if r:
            for k in ('captured_at','validated_at','landed_at','sha256','error','staged_host','staged_bytes','storage_host','target'): 
                if k in r:t[k]=r[k]
            if r.get('status'):t['status']=r['status']
    return tasks

def publishStaged(base,cfg,item,partial,checksum,update):
    expected=item['expected_bytes'];target=Path(item['target_path'])
    if cfg['local']:
        if retainMode(cfg):
            expected_target=Path(cfg['destination'])/str(safeRelative(item['relative_path']))
            if target!=expected_target or expected_target.resolve()!=expected_target:raise RuntimeError('Unsafe retained destination')
        target.parent.mkdir(parents=True,exist_ok=True)
        try:os.link(partial,target)
        except FileExistsError:
            if not target.is_file() or target.stat().st_size!=expected or digest(target)!=checksum:raise RuntimeError('Destination conflict; both copies retained')
        fd=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)
    else:
        if receiver(cfg,item,'probe')['exists']:
            # Existing same-size files retain their original verification level.
            return 'landed_size_match',str(target)
        prepared=receiver(cfg,item,'prepare');offset=prepared['offset']
        if not 0<=offset<=expected:raise RuntimeError('Invalid receiver offset')
        update('transferring',transfer_offset=offset,sent_bytes=offset,transfer_mbps=0)
        with partial.open('rb',buffering=0) as f:
            f.seek(offset);start=time.monotonic();last=start
            proc=subprocess.Popen(receiverCmd(cfg,item,'receive'),stdin=f,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
            while proc.poll() is None:
                time.sleep(1);elapsed=time.monotonic()-start
                update('transferring',sent_bytes=f.tell(),transfer_mbps=max(0,f.tell()-offset)/max(elapsed,.001)/1e6)
                if elapsed>21600:proc.kill();proc.wait();raise RuntimeError('Return transfer timed out; stage retained')
            error=proc.stderr.read().decode(errors='replace')[-1000:];proc.stderr.close()
            if proc.returncode:raise RuntimeError(error)
        update('verifying')
        answer=json.loads(run(receiverCmd(cfg,item,'install',checksum),timeout=1800,text=True));target=Path(answer['installed'])
    return 'landed_verified',str(target)

def worker(base):
    cfg=read(base/'job.json');Path(cfg['stage_root']).mkdir(parents=True,exist_ok=True)
    records=read(base/'items.json',{});guard=threading.RLock();capture={};delivery={};cooldown={}
    def update(token,status,**extra):
        with guard:
            storage=cfg.get('storage_host') or ('10.22.24.123' if retainMode(cfg) else None)
            records[token]={**records.get(token,{}),'status':status,'updated_at':now(),'staged_host':cfg['host'],**({'storage_host':storage} if storage else {}),**extra}
            atomic(base/'items.json',records)
    def draining():
        if not cfg.get('legacy_base'):return set()
        old=read(Path(cfg['legacy_base'])/'state.json',{})
        return {old.get('receiver_id')} if live(Path(cfg['legacy_base'])/'worker.pid','worker') and old.get('phase') in ('copying','validating','transferring','verifying') else set()
    def finish():
        while True:
            if read(base/'job.json',{}).get('enabled',True) is False:time.sleep(1);continue
            items=read(base/'manifest.json',{}).get('files',[]);blocked=draining();chosen=None
            for item in sorted(items,key=fifoKey):
                token=item['receiver_id'];r=recordForStorage(records,token,cfg)
                if token in blocked or r.get('status') in ('landed_verified','landed_size_match','invalid_zip','source_changed','capturing'):continue
                if cooldown.get(('deliver',token),0)>time.monotonic():continue
                p=stagePath(cfg,item)
                try:
                    if p.is_file() and p.stat().st_size==item['expected_bytes']:chosen=(item,p);break
                except OSError:pass
            if chosen is None:delivery.clear();time.sleep(1);continue
            item,p=chosen;token=item['receiver_id'];delivery.clear();delivery.update(receiver_id=token,current=item['source_relative'],phase='validating')
            def change(phase,**kw):
                delivery.update(phase=phase,**kw);update(token,phase,**kw)
            try:
                change('validating');checksum=records.get(token,{}).get('sha256')
                if not checksum:
                    try:
                        with zipfile.ZipFile(p) as z:
                            if z.testzip() is not None:raise zipfile.BadZipFile('CRC failed')
                    except (zipfile.BadZipFile,EOFError,RuntimeError,zlib.error) as e:
                        update(token,'invalid_zip',error=str(e)[-400:],staged_bytes=p.stat().st_size);event(base,'INVALID_ZIP',receiver_id=token,relative=item['source_relative']);continue
                    checksum=digest(p);update(token,'staged',validated_at=now(),sha256=checksum,staged_bytes=p.stat().st_size)
                status,target=publishStaged(base,cfg,item,p,checksum,change)
                update(token,status,landed_at=now(),target=target,sha256=checksum,staged_bytes=0)
                p.unlink(missing_ok=True);event(base,'VERIFIED',receiver_id=token,relative=item['source_relative'],target=target,bytes=item['expected_bytes'],sha256=checksum,zip_crc_checked=True,verification=status)
            except Exception as e:
                update(token,'staged',error=str(e)[-500:]);cooldown['deliver',token]=time.monotonic()+30;event(base,'RETURN_DEFERRED',receiver_id=token,error=str(e)[-500:])
            finally:delivery.clear()
    threading.Thread(target=finish,daemon=True).start()
    while True:
        cfg=read(base/'job.json')
        if cfg.get('enabled',True) is False:
            checkpoint(base,cfg,'paused',pipeline=True);return
        good,error=readableSource(Path(cfg['source']))
        items=read(base/'manifest.json',{}).get('files',[]);blocked=draining();chosen=None
        if good and cfg.get('captureEnabled',True):
            for item in sorted(items,key=fifoKey):
                if retainMode(cfg) and not inStorageScope(item,cfg):continue
                token=item['receiver_id'];r=recordForStorage(records,token,cfg)
                if token in blocked or not item.get('source_present',True) or r.get('status') in ('landed_verified','landed_size_match','invalid_zip','source_changed','staged','validating','transferring','verifying'):continue
                if cooldown.get(('capture',token),0)>time.monotonic():continue
                p=stagePath(cfg,item)
                try:
                    size=p.stat().st_size if p.is_file() else 0
                    if size==item['expected_bytes']:continue
                    if shutil.disk_usage(cfg['stage_root']).free<int(cfg['reserve_bytes'])+max(0,item['expected_bytes']-size):continue
                    chosen=(item,p,size);break
                except OSError:pass
        if chosen:
            item,p,offset=chosen;token=item['receiver_id'];expected=item['expected_bytes'];source=Path(cfg['source'])/str(safeRelative(item['source_relative']))
            capture.clear();capture.update(phase='copying',current=item['source_relative'],receiver_id=token,bytes=offset,expected_bytes=expected,copy_mbps=0)
            try:
                update(token,'capturing',capture_started_at=now());p.parent.mkdir(parents=True,exist_ok=True)
                with source.open('rb',buffering=0) as incoming:
                    first=os.fstat(incoming.fileno());signature=(first.st_ino,first.st_size,first.st_mtime_ns)
                    if first.st_size!=expected or first.st_mtime_ns!=item['source_mtime_ns']:raise RuntimeError('Source generation changed')
                    incoming.seek(offset);start=time.monotonic();last=start;initial=offset
                    event(base,'BEGIN',receiver_id=token,relative=item['source_relative'],expected_bytes=expected,resumed_bytes=offset)
                    with p.open('ab',buffering=0) as output:
                        while offset<expected:
                            chunk=incoming.read(min(BUF,expected-offset))
                            if not chunk:raise RuntimeError('Source ended early')
                            view=memoryview(chunk)
                            while view:
                                n=output.write(view)
                                if not n:raise RuntimeError('Short local write')
                                view=view[n:]
                            offset+=len(chunk)
                            if time.monotonic()-last>=1:
                                last=time.monotonic()
                                if token not in {x['receiver_id'] for x in read(base/'manifest.json',{}).get('files',[])}:raise RuntimeError('Assignment withdrawn; partial retained')
                                capture.update(bytes=offset,copy_mbps=(offset-initial)/max(.001,last-start))
                                capture['copy_mbps']/=1e6
                                checkpoint(base,cfg,**capture,delivery=dict(delivery),pipeline=True)
                        os.fsync(output.fileno())
                    try:
                        after=os.fstat(incoming.fileno())
                        if (after.st_ino,after.st_size,after.st_mtime_ns)!=signature:raise RuntimeError('Source generation changed after reading')
                    except OSError as e:
                        # Captured bytes survive path removal. CRC and SHA still
                        # gate publishing; do not require NAS to exist during CRC.
                        event(base,'SOURCE_RECHECK_UNAVAILABLE',receiver_id=token,error=str(e))
                update(token,'staged',captured_at=now(),staged_bytes=expected,error=None);event(base,'CAPTURED',receiver_id=token,relative=item['source_relative'],bytes=expected)
            except Exception as e:
                size=p.stat().st_size if p.exists() else 0
                update(token,'source_changed' if 'generation changed' in str(e) else 'capture_retry',staged_bytes=size,error=str(e)[-500:]);cooldown['capture',token]=time.monotonic()+15;event(base,'CAPTURE_DEFERRED',receiver_id=token,relative=item['source_relative'],bytes=size,error=str(e)[-500:])
            finally:capture.clear()
        with guard:counts=dict(Counter(x.get('status','queued') for x in records.values()))
        checkpoint(base,cfg,'watching' if good else 'waiting_nas_access',delivery=dict(delivery),pipeline=True,copy_mbps=0,manifest_files=len(items),item_counts=counts,completed_this_run=sum(counts.get(k,0) for k in ('landed_verified','landed_size_match')))
        time.sleep(.3 if chosen else 1)

def remoteSync(host,manifest,ensure=False):
    code="from pathlib import Path;import json,sys,os,subprocess;p=Path("+repr(REMOTE_BASE)+");v=p/'pipeline_worker';v.mkdir(exist_ok=True);d=json.load(sys.stdin);t=v/'manifest.tmp';t.write_text(json.dumps(d));os.replace(t,v/'manifest.json');"
    if ensure:code+="subprocess.run(['python3','-B',str(p/'download.py'),'--nas-live-mode','ensure','--nas-live-base',str(v)],check=True);"
    code+="read=lambda f:json.loads(f.read_text()) if f.exists() else {};old=read(p/'state.json');old['alive']=(Path('/proc')/str(old.get('pid',0))).exists();print(json.dumps({'state':read(v/'state.json'),'receipts':read(v/'items.json'),'legacy':old}))"
    sink=manifest.pop('sinkManifest',None)
    if sink is not None:
        code=code.replace("t=v/'manifest.tmp';","sink=d.pop('sinkManifest',None);r=p/'retained_receiver';r.mkdir(exist_ok=True);u=r/'receiver_manifest.tmp';u.write_text(json.dumps(sink));os.replace(u,r/'receiver_manifest.json');t=v/'manifest.tmp';")
        manifest={**manifest,'sinkManifest':sink}
    return json.loads(ssh(host,code,timeout=30,stdin=json.dumps(manifest).encode()))

def dailyProgress(tasks):
    latest={}
    for t in tasks.values():
        old=latest.get(t['source_relative'])
        if old is None or t['source_mtime_ns']>old['source_mtime_ns']:latest[t['source_relative']]=t
    result={}
    for t in latest.values():
        day='-'.join(PurePosixPath(t['source_relative']).parts[1:4]);d=result.setdefault(day,{'observed_files':0,'observed_bytes':0,'landed_files':0,'landed_bytes':0,'source_present_pending':0,'source_missing_pending':0,'invalid_zip':0,'full_staged_pending':0})
        d['observed_files']+=1;d['observed_bytes']+=t['expected_bytes']
        if t['status'] in ('landed_verified','landed_size_match'):d['landed_files']+=1;d['landed_bytes']+=t['expected_bytes']
        else:
            d['source_present_pending' if t.get('source_present') else 'source_missing_pending']+=1
            if t['status']=='invalid_zip':d['invalid_zip']+=1
            if t.get('staged_bytes',0)>=t['expected_bytes'] and t['status'] not in ('invalid_zip','source_changed'):d['full_staged_pending']+=1
    return result

def coordinator(base):
    if retainMode(read(base/'job.json',{})):return retentionCoordinator(base)
    allowed=read(base/'receiver_manifest.json',{'files':{}});owners=read(base/'owners.json',{});tasks=read(base/'tasks.json',{})
    for token,item in allowed['files'].items():tasks.setdefault(token,{**item,'first_seen_at':None,'imported_at':now(),'status':'queued'})
    states={};receipts={};legacy={};last_ensure=0;local=base/'pipeline_worker';scan_before={};last_observed={}
    while True:
        if read(base/'job.json',{}).get('enabled',True) is False:
            atomic(base/'state.json',{**read(base/'state.json',{}),'updated_at':now(),'phase':'paused','pid':os.getpid(),'pause_reason':'Copy storage relocation; preserve all queues and partials'})
            return
        try:
            stamp=now();items=candidates();observed={x['receiver_id']:x for x in items}
            old_status={k:v.get('status') for k,v in tasks.items()};queueUpdate(tasks,items,stamp,receipts)
            maintenance=set(read(base/'job.json',{}).get('maintenanceHosts',[]))
            original=activeOriginal();loads={h:0 for h in HOSTS};assigned={h:[] for h in HOSTS};protected={}
            for h,st in states.items():
                for active in [st,st.get('delivery',{})]:
                    if active.get('receiver_id') and active.get('phase') in ('copying','validating','transferring','verifying'):protected[active['receiver_id']]=h
            legacy_active={st.get('receiver_id') for st in legacy.values() if st.get('alive',True) and st.get('current') and st.get('phase') in ('copying','validating','transferring','verifying')}
            for token,t in sorted(tasks.items(),key=lambda kv:fifoKey(kv[1])):
                # Preserve the first authorized destination of a version ID.
                frozen=allowed['files'].setdefault(token,{k:t[k] for k in ('receiver_id','source_relative','relative_path','target_path','expected_bytes','source_mtime_ns')})
                for k in ('relative_path','target_path'):t[k]=frozen[k]
                target=Path(t['target_path'])
                if target.is_file() and target.stat().st_size==t['expected_bytes']:
                    if t.get('status')!='landed_verified':t['status']='landed_size_match'
                    t.setdefault('landed_at',stamp);continue
                if token in legacy_active: t['status']='legacy_inflight';continue
                if t['source_relative'] in original and t.get('source_present'):t['status']='original_copying';continue
                if t.get('status') in ('invalid_zip','source_changed'):continue
                staged=t.get('staged_host') if t.get('staged_bytes',0)>0 else None
                if not t.get('source_present') and (not staged or t.get('staged_bytes',0)<t['expected_bytes']):
                    t['status']='needs_remote_recovery';continue
                # Rebalance only work that has no captured bytes and is not active.
                # A worker keeps ownership throughout capture, validation and return.
                waiting=t.get('status') in ('queued','capture_retry','needs_remote_recovery')
                host=protected.get(token) or staged
                if not host and not waiting:host=t.get('pipeline_owner')
                if host in maintenance and token not in protected:continue
                if not host:
                    eligible=[HOSTS[0]]
                    for h in HOSTS[1:]:
                        st=states.get(h,{})
                        # Reserve capacity for this cycle's assignments before admitting more.
                        if h not in maintenance and st.get('source_available') and (st.get('available_bytes') or 0)>10_000_000_000+t['expected_bytes']+loads[h]:eligible.append(h)
                    # Use available workers in FIFO order; a large data disk remains
                    # the fallback when smaller staging filesystems cannot admit a file.
                    host=min(eligible,key=lambda h:(loads[h],h))
                if host not in HOSTS:continue
                owners[token]=host;t['pipeline_owner']=host;t['assigned_host']=host;t.setdefault('assigned_at',stamp);assigned[host].append(dict(t));loads[host]+=t['expected_bytes']
            for token,t in tasks.items():
                if old_status.get(token)!=t['status']:event(base,'TASK_STATE',receiver_id=token,relative=t['source_relative'],previous=old_status.get(token),status=t['status'])
            appeared=set(observed)-set(last_observed);gone=set(last_observed)-set(observed)
            if last_observed and (appeared or gone):event(base,'NAS_SCAN_DELTA',appeared=len(appeared),appeared_bytes=sum(observed[k]['expected_bytes'] for k in appeared),disappeared=len(gone),disappeared_bytes=sum(last_observed[k]['expected_bytes'] for k in gone))
            last_observed=observed
            atomic(base/'receiver_manifest.json',allowed);atomic(base/'owners.json',owners);atomic(base/'tasks.json',tasks)
            atomic(local/'manifest.json',{'updated_at':stamp,'files':assigned[HOSTS[0]]})
            do_ensure=time.monotonic()-last_ensure>=15
            if do_ensure:ensure(local)
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                futures={pool.submit(remoteSync,h,{'updated_at':stamp,'files':assigned[h]},do_ensure and h not in maintenance):h for h in HOSTS[1:]}
                for future,h in futures.items():
                    try:
                        result=future.result();states[h]=result['state'];legacy[h]=result['legacy'];receipts.update(result['receipts'])
                    except Exception as e:states[h]={'phase':'unreachable','error':str(e)[-200:]}
            states[HOSTS[0]]=read(local/'state.json',{});legacy[HOSTS[0]]=read(base/'local_worker/state.json',{});legacy[HOSTS[0]]['alive']=bool(live(base/'local_worker/worker.pid','worker'));receipts.update(read(local/'items.json',{}))
            if do_ensure:last_ensure=time.monotonic()
            counts=dict(Counter(t['status'] for t in tasks.values()))
            atomic(base/'state.json',{'updated_at':now(),'pid':os.getpid(),'phase':'watching','revision':'fifo-pipeline-v2','poll_seconds':1,'actual_scan_finished_at':stamp,'source':str(NAS),'destination':str(DEST),'pending_count':sum(len(v) for v in assigned.values()),'queue_counts':counts,'retained_tasks':len(tasks),'daily_queue':dailyProgress(tasks),'legacy_draining':legacy,'hosts':{h:{**states.get(h,{}),'assigned_files':len(assigned[h]),'assigned_bytes':loads[h]} for h in HOSTS},'error':None})
        except Exception as e:
            event(base,'COORDINATOR_RETRY',error=str(e)[-500:]);atomic(base/'state.json',{'updated_at':now(),'pid':os.getpid(),'phase':'retrying','hosts':states,'error':str(e)[-500:]})
        time.sleep(1)


def retainMode(cfg):return cfg.get('storageMode')=='retainOn123'

def inStorageScope(item,cfg):
    match=re.search(r'_(20\d{8})_(20\d{8})\.zip$',str(item.get('source_relative',item.get('relative_path',''))))
    return bool(match and match.group(1)>=cfg.get('copyStartTimestamp','9999999999'))

def recordForStorage(records,token,cfg):
    record=records.get(token,{})
    if retainMode(cfg) and record.get('status') in ('landed_verified','landed_size_match') and record.get('storage_host')!='10.22.24.123':
        return {**record,'status':'queued'}
    return record


def retentionCoordinator(base):
    allowed=read(base/'receiver_manifest.json',{'files':{}});tasks=read(base/'tasks.json',{});owners=read(base/'owners.json',{})
    target_owners=read(base/'retainedTargetOwners.json',{});states=read(base/'state.json',{}).get('hosts',{});last_ensure=0;local=base/'pipeline_worker'
    receipts=read(local/'items.json',{})
    while True:
        policy=read(base/'job.json',{})
        if policy.get('enabled',True) is False:
            atomic(base/'state.json',{**read(base/'state.json',{}),'updated_at':now(),'phase':'paused'});return
        try:
            stamp=now();observed=candidates();queueUpdate(tasks,observed,stamp,receipts)
            assigned={h:[] for h in HOSTS};loads={h:0 for h in HOSTS};sink_files={};drain=policy.get('drainTokens',{})
            preferLocal=policy.get('preferLocalStorage',False)
            localCfg=read(local/'job.json',{})
            localReady=localCfg.get('local') and localCfg.get('storage_host')==HOSTS[0]
            remoteActive={st['receiver_id']:h for h in HOSTS[1:] for host in (states.get(h,{}),)
                          for st in (host,host.get('delivery',{})) if st.get('receiver_id')
                          and st.get('phase') in ('copying','validating','transferring','verifying')}
            for token,t in sorted(tasks.items(),key=lambda kv:fifoKey(kv[1])):
                if not inStorageScope(t,policy) and token not in drain:
                    t['dispatch_hold']='before_2026111913';continue
                t.pop('dispatch_hold',None)
                source=t['source_relative'];first=target_owners.setdefault(source,token)
                landed=t.get('status') in ('landed_verified','landed_size_match')
                if preferLocal and t.get('storage_host')==HOSTS[0] and landed:
                    continue
                if t.get('storage_host')=='10.22.24.123' and landed:
                    continue
                if t.get('status') in ('invalid_zip','source_changed'):
                    continue
                stagedHost=t.get('staged_host')
                remoteOwner=remoteActive.get(token)
                if (not remoteOwner and stagedHost in HOSTS[1:] and t.get('staged_bytes',0)>=t['expected_bytes']
                        and t.get('status') in ('staged','validating','transferring','verifying')):
                    remoteOwner=stagedHost
                t.setdefault('staging_relative_path',t['relative_path'])
                if preferLocal and not remoteOwner:
                    # An already-authorized .122 return can finish at the old sink.
                    if not localReady:
                        if token in drain and t.get('target_path','').startswith(policy['storageRoot']+'/'):
                            sink_files[token]={k:t[k] for k in ('receiver_id','source_relative','relative_path','target_path','expected_bytes','source_mtime_ns')}
                        continue
                    relative=source
                    target=DEST/relative
                    if target.is_file() and target.stat().st_size!=t['expected_bytes']:
                        relative=str(PurePosixPath('_nas_versions')/token/source)
                        target=DEST/relative
                    t.update(relative_path=relative,target_path=str(target),intended_storage_host=HOSTS[0])
                    if target.is_file() and target.stat().st_size==t['expected_bytes']:
                        t.update(status='landed_size_match',storage_host=HOSTS[0],target=str(target),landed_at=stamp)
                        continue
                    if not t.get('source_present') and not stagePath(localCfg,t).is_file():
                        t['status']='needs_remote_recovery'
                        continue
                    owners[token]=HOSTS[0];t['pipeline_owner']=HOSTS[0];t['assigned_host']=HOSTS[0]
                    assigned[HOSTS[0]].append(dict(t));loads[HOSTS[0]]+=t['expected_bytes']
                    continue
                relative=source if first==token else str(PurePosixPath('_nas_versions')/token/source)
                t['relative_path']=relative
                t['target_path']=str(Path(policy['storageRoot'])/relative);t['intended_storage_host']='10.22.24.123'
                frozen={k:t[k] for k in ('receiver_id','source_relative','relative_path','target_path','expected_bytes','source_mtime_ns')}
                allowed['files'][token]=frozen;sink_files[token]=frozen
                host=remoteOwner if preferLocal else drain.get(token)
                if not host:
                    existing=t.get('pipeline_owner') or t.get('staged_host')
                    if existing in ('10.22.24.123','10.22.24.128'):host=existing
                if not t.get('source_present') and not host:
                    t['status']='needs_remote_recovery';continue
                if not host:
                    eligible=[h for h in HOSTS[1:] if states.get(h,{}).get('source_available') and (states[h].get('available_bytes') or 0)>100*1024**3+t['expected_bytes']+loads[h]]
                    if not eligible:continue
                    host=min(eligible,key=lambda h:(loads[h],h))
                if host not in HOSTS:continue
                owners[token]=host;t['pipeline_owner']=host;t['assigned_host']=host
                assigned[host].append(dict(t));loads[host]+=t['expected_bytes']
            atomic(base/'receiver_manifest.json',allowed);atomic(base/'owners.json',owners);atomic(base/'tasks.json',tasks);atomic(base/'retainedTargetOwners.json',target_owners)
            atomic(local/'manifest.json',{'updated_at':stamp,'files':assigned[HOSTS[0]]})
            do_ensure=time.monotonic()-last_ensure>=15
            if do_ensure and assigned[HOSTS[0]]:ensure(local)
            # Prepare the .123 sink before enabling any return sender.
            result=remoteSync('10.22.24.123',{'updated_at':stamp,'files':assigned['10.22.24.123'],'sinkManifest':{'updated_at':stamp,'files':sink_files}},do_ensure)
            states['10.22.24.123']=result['state'];receipts.update(result['receipts'])
            result=remoteSync('10.22.24.128',{'updated_at':stamp,'files':assigned['10.22.24.128']},do_ensure)
            states['10.22.24.128']=result['state'];receipts.update(result['receipts'])
            states[HOSTS[0]]=read(local/'state.json',{})
            states[HOSTS[0]]['captureEnabled']=bool(localReady)
            if not localReady:
                states[HOSTS[0]]['phase']='draining_staged_only' if assigned[HOSTS[0]] or states[HOSTS[0]].get('delivery') else 'paused'
            receipts.update(read(local/'items.json',{}))
            if do_ensure:last_ensure=time.monotonic()
            destination=HOSTS[0]+':'+str(DEST) if localReady else '10.22.24.123:'+policy['storageRoot']
            atomic(base/'state.json',{'updated_at':now(),'pid':os.getpid(),'phase':'watching','revision':'retain-on-123-v1','source':str(NAS),'destination':destination,'copyStartTimestamp':policy['copyStartTimestamp'],'pause122Writes':not localReady,'pending_count':sum(map(len,assigned.values())),'queue_counts':dict(Counter(t.get('status') for t in tasks.values())),'retained_tasks':len(tasks),'daily_queue':dailyProgress(tasks),'hosts':{h:{**states.get(h,{}),'assigned_files':len(assigned[h]),'assigned_bytes':loads[h]} for h in HOSTS},'error':None})
        except Exception as e:
            event(base,'RETENTION_RETRY',error=str(e)[-1000:]);atomic(base/'state.json',{**read(base/'state.json',{}),'updated_at':now(),'phase':'retrying','error':str(e)[-1000:]})
        time.sleep(2)


def configureStorage(base):
    policy=read(base/'job.json',{})
    if policy.get('storageHost')!='10.22.24.123' or policy.get('storageRoot')!='/data/zipTaskStaging/nasCopyRetained':raise RuntimeError('Unexpected storage policy')
    cutoff=policy.get('copyStartTimestamp','');datetime.strptime(cutoff,'%Y%m%d%H')
    policy.update(enabled=False,pause122Writes=True);atomic(base/'job.json',policy)
    stamp=datetime.now().strftime('%Y%m%d_%H%M%S');items=list(read(base/'receiver_manifest.json',{'files':{}})['files'].values())
    trusted=run(['ssh-keygen','-F','10.22.24.123','-f',str(Path.home()/'.ssh/known_hosts')],text=True)
    known=[]
    for line in trusted.splitlines():
        if line and not line.startswith('#'):
            parts=line.split()
            if len(parts)>=3:known.append('10.22.24.123 '+parts[1]+' '+parts[2])
    if not known:raise RuntimeError('No trusted host key for .123; no fallback to unverified host')
    payload={'phase':'prepare','stamp':stamp,'script':SELF.read_text(),'destination':policy['storageRoot'],'cutoff':cutoff,'items':items,'knownHosts':'\n'.join(known)+'\n'}
    remote='import os,sys,json,subprocess,signal,time,shutil,runpy\nfrom pathlib import Path\nq=json.load(sys.stdin);base=Path(\'/home/tesla_pde/nas_live_copy_20261109\');worker=base/\'pipeline_worker\';worker.mkdir(parents=True,exist_ok=True)\ndef read(p):\n try:return json.loads(p.read_text())\n except (OSError,ValueError):return {}\ndef write(p,v):\n t=p.with_name(p.name+\'.storage.tmp\');t.write_text(json.dumps(v));os.replace(t,p)\nif q[\'phase\']==\'enable\':\n cfg=read(worker/\'job.json\');cfg[\'enabled\']=True;write(worker/\'job.json\',cfg);print(json.dumps({\'enabled\':True,\'host\':q[\'host\']}));sys.exit(0)\nif q[\'host\']==\'10.22.24.123\' and not Path(\'/data\').is_mount():raise RuntimeError(\'/data is not an independent mounted data disk\')\nold=read(worker/\'job.json\');disabled={**old,\'enabled\':False};write(worker/\'job.json\',disabled)\nprocesses={}\nfor p in Path(\'/proc\').iterdir():\n if not p.name.isdigit():continue\n try:\n  a=[os.fsdecode(v) for v in (p/\'cmdline\').read_bytes().split(b\'\\0\') if v];s=(p/\'stat\').read_text();v=s[s.rfind(\')\')+2:].split();processes[int(p.name)]=(int(v[1]),a)\n except OSError:pass\nvictims={pid for pid,(ppid,a) in processes.items() if \'--nas-live-mode\' in a and any(x in a for x in [str(worker),str(base)]) and any(Path(x).parent==base and x.endswith(\'.py\') for x in a if x.startswith(\'/\'))}\nwhile True:\n extra={pid for pid,(ppid,a) in processes.items() if ppid in victims};new=victims|extra\n if new==victims:break\n victims=new\nfor pid in sorted(victims,reverse=True):\n try:os.kill(pid,signal.SIGTERM)\n except ProcessLookupError:pass\nrecords=read(worker/\'items.json\');drain=[]\nfor item in q[\'items\']:\n token=item[\'receiver_id\'];p=Path(old.get(\'stage_root\',\'/nonexistent\'))/item[\'relative_path\'];p=p.with_name(p.name+\'.partial.\'+token)\n if p.is_file() and p.stat().st_size==item[\'expected_bytes\']:drain.append(token)\nsource=base/\'download.py\'\nif source.exists():shutil.copy2(source,base/(\'download.beforeStorage123.\'+q[\'stamp\']+\'.py\'))\nt=base/\'download.storage.tmp\';t.write_text(q[\'script\']);os.chmod(t,0o750);os.replace(t,source)\ncfg={**old,\'role\':\'worker\',\'host\':q[\'host\'],\'source\':\'/mnt/HDZipPackage\',\'destination\':q[\'destination\'],\'enabled\':False,\'storageMode\':\'retainOn123\',\'copyStartTimestamp\':q[\'cutoff\'],\'storage_host\':\'10.22.24.123\',\'reserve_bytes\':100*1024**3,\'captureEnabled\':True,\'return_address\':\'10.22.24.123\',\'return_user\':\'tesla_pde\',\'return_host_key_alias\':\'10.22.24.123\'}\nspaceRoot=\'/data\' if q[\'host\']==\'10.22.24.123\' else old.get(\'stage_root\',str(worker))\nresult={\'host\':q[\'host\'],\'stoppedPids\':sorted(victims),\'drainTokens\':drain,\'freeBytes\':shutil.disk_usage(spaceRoot).free}\nif q[\'host\']==\'10.22.24.123\':\n dest=Path(q[\'destination\'])\n if Path(\'/data\') not in dest.parents or dest.resolve()!=dest:raise RuntimeError(\'Unsafe retention root\')\n dest.mkdir(parents=True,exist_ok=True)\n if not os.access(dest,os.W_OK):raise RuntimeError(\'Retention root not writable\')\n cfg.update(local=True,stage_root=str(dest),legacy_stage_root=old.get(\'stage_root\',\'/data/zipTaskStaging/nasCopy\'))\n sink=base/\'retained_receiver\';sink.mkdir(exist_ok=True);write(sink/\'job.json\',{\'role\':\'sink\',\'destination\':str(dest),\'pause122Writes\':False})\n write(sink/\'receiver_manifest.json\',{\'files\':{}})\n auth=Path.home()/\'.ssh/authorized_keys\';auth.parent.mkdir(mode=0o700,exist_ok=True)\n force=\'python3 -B \'+str(source)+\' --nas-live-mode sink --nas-live-base \'+str(sink)\n public=q[\'senderPublicKey\'].strip();parts=public.split()\n if len(parts)<2 or parts[0]!=\'ssh-ed25519\':raise RuntimeError(\'Unexpected sender public key\')\n key=parts[0]+\' \'+parts[1];existing=auth.read_text() if auth.exists() else \'\'\n if key not in existing:\n  line=\'from="10.22.24.128",restrict,command="\'+force+\'" \'+key+\' nas-copy-to-123\\n\'\n  auth.write_text(existing+(\'\' if not existing or existing.endswith(\'\\n\') else \'\\n\')+line);auth.chmod(0o600)\n result[\'destination\']=str(dest)\nelse:\n key=worker/\'id_ed25519_to_123\'\n if not key.exists():subprocess.run([\'ssh-keygen\',\'-q\',\'-t\',\'ed25519\',\'-N\',\'\',\'-C\',\'nas-copy-to-123\',\'-f\',str(key)],check=True)\n known=worker/\'known_hosts_to_123\';known.write_text(q[\'knownHosts\']);known.chmod(0o600)\n cfg.update(local=False,identity=str(key),return_known_hosts=str(known),return_interface=\'enp3s0\',return_bind_address=\'10.22.24.128\',proxy_base=str(worker))\n result[\'publicKey\']=Path(str(key)+\'.pub\').read_text().strip()\nwrite(worker/\'job.json\',cfg)\nnamespace=runpy.run_path(str(source))[\'nasNamespace\']();good,error=namespace[\'readableSource\'](Path(\'/mnt/HDZipPackage\'))\nresult[\'nasReadable\']=good;result[\'nasError\']=error\nif not good:raise RuntimeError(str(error))\nprint(json.dumps(result))\n'
    a=json.loads(ssh('10.22.24.128',remote,timeout=120,stdin=json.dumps({**payload,'host':'10.22.24.128'}).encode()))
    b=json.loads(ssh('10.22.24.123',remote,timeout=120,stdin=json.dumps({**payload,'host':'10.22.24.123','senderPublicKey':a['publicKey']}).encode()))
    drain={t:'10.22.24.128' for t in a['drainTokens']};drain.update({t:'10.22.24.123' for t in b['drainTokens']})
    local=base/'pipeline_worker';cfg=read(local/'job.json')
    for item in items:
        p=stagePath(cfg,item)
        if p.is_file() and p.stat().st_size==item['expected_bytes']:drain[item['receiver_id']]='10.22.24.122'
    cfg.update(enabled=True,local=False,capture_local=True,captureEnabled=False,original_destination='/data/zip',stage_root='/data/zip',destination=policy['storageRoot'],storageMode='retainOn123',copyStartTimestamp=cutoff,storage_host='10.22.24.123',identity=str(Path.home()/'.ssh/id_ed25519'),return_address='10.22.24.123',return_user='tesla_pde',return_host_key_alias='10.22.24.123',return_script=REMOTE_BASE+'/download.py',return_sink_base=REMOTE_BASE+'/retained_receiver')
    atomic(local/'job.json',cfg)
    for host in ['10.22.24.123','10.22.24.128']:ssh(host,remote,timeout=30,stdin=json.dumps({'phase':'enable','host':host}).encode())
    policy.update(enabled=True,drainTokens=drain,configuredAt=now(),maintenanceHosts=[]);atomic(base/'job.json',policy)
    event(base,'STORAGE_123_CONFIGURED',cutoff=cutoff,destination=policy['storageRoot'],stagedFilesToDrain=len(drain))
    audit={'configuredAt':now(),'phase':'configured','destination':'10.22.24.123:'+policy['storageRoot'],'copyStartTimestamp':cutoff,'pause122Writes':True,'drainFiles':len(drain),'hosts':[{'host':v['host'],'freeBytes':v['freeBytes'],'nasReadable':v['nasReadable']} for v in [a,b]]}
    atomic(base/'storageDeployment.json',audit);ensure(base);print(json.dumps(audit,ensure_ascii=False))
'''

    NAS_COPY_RECEIVER_PROGRAM = r'''#!/usr/bin/env python3
"""Versioned NAS-copy extension to the existing restricted SSH receiver."""
import fcntl
import hashlib
import json
import os
from pathlib import Path,PurePosixPath
import re
import sys
ROOT=Path('/data/zip')
MANIFEST=Path('/data/zip/logs/nas_live_copy_20261109/receiver_manifest.json')

def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(4*1024*1024),b''):h.update(b)
    return h.hexdigest()

def dispatch(words):
    if len(words) not in (3,4) or words[0]!='nas-copy':raise RuntimeError('Invalid NAS copy protocol')
    action,token=words[1:3]
    policy=json.loads((MANIFEST.parent/'job.json').read_text())
    if policy.get('pause122Writes') and action in ('prepare','receive','install'):
        raise RuntimeError('NAS copy writes to .122 are paused; sender must retain its staged file')
    if not re.fullmatch('[0-9a-f]{24}',token):raise RuntimeError('Invalid version ID')
    if (action=='install')!=(len(words)==4):raise RuntimeError('Invalid NAS arguments')
    item=json.loads(MANIFEST.read_text())['files'].get(token)
    if not item or item['receiver_id']!=token:raise RuntimeError('NAS version not authorized')
    rel=PurePosixPath(item['relative_path']);parts=rel.parts
    actual=parts[1:] if parts and parts[0]=='_nas_versions' else parts
    if len(actual)==6 and parts[0]=='_nas_versions' and actual[0]==token:actual=actual[1:]
    if len(actual)!=5 or rel.is_absolute() or '..' in parts or not actual[0].endswith('_1h_zip') or not actual[-1].lower().endswith('.zip'):raise RuntimeError('Unsafe NAS destination')
    dest=ROOT/str(rel)
    if str(dest)!=item['target_path'] or dest.resolve()!=dest or ROOT not in dest.parents:raise RuntimeError('NAS destination escapes root')
    expected=int(item['expected_bytes'])
    if expected<=0:raise RuntimeError('Invalid NAS expected size')
    partial=dest.with_name(dest.name+'.partial.nasrelay.'+token)
    if partial.is_symlink():raise RuntimeError('Unsafe NAS temporary path')
    if action=='probe':
        if dest.exists() and (not dest.is_file() or dest.stat().st_size!=expected):raise RuntimeError('Existing NAS destination conflicts; retained')
        return {'exists':dest.is_file() and dest.stat().st_size==expected}
    if action=='prepare':
        dest.parent.mkdir(parents=True,exist_ok=True)
        if partial.exists() and (not partial.is_file() or partial.stat().st_size>expected):raise RuntimeError('Unexpected partial; retained')
        if not partial.exists():partial.touch(exist_ok=False)
        return {'offset':partial.stat().st_size}
    if action=='receive':
        if not partial.is_file():raise RuntimeError('NAS destination not prepared')
        with partial.open('ab') as f:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            remaining=expected-f.tell()
            if remaining<0:raise RuntimeError('NAS partial too large')
            while remaining:
                b=sys.stdin.buffer.read(min(4*1024*1024,remaining))
                if not b:raise RuntimeError('NAS transfer interrupted; partial retained')
                f.write(b);remaining-=len(b)
            f.flush();os.fsync(f.fileno())
        return {'received_bytes':expected}
    if action=='install':
        checksum=words[3]
        if not re.fullmatch('[0-9a-f]{64}',checksum):raise RuntimeError('Invalid checksum')
        if not partial.is_file() or partial.stat().st_size!=expected:raise RuntimeError('NAS received size mismatch')
        if digest(partial)!=checksum:
            partial.unlink();raise RuntimeError('NAS SHA256 mismatch; sender retained')
        try:os.link(partial,dest)
        except FileExistsError:
            if not dest.is_file() or dest.stat().st_size!=expected or digest(dest)!=checksum:raise RuntimeError('Concurrent NAS destination conflicts; retained')
        partial.unlink();fd=os.open(dest.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)
        return {'installed':str(dest),'bytes':expected,'sha256':checksum}
    raise RuntimeError('Unsupported NAS action')
'''

    def nasNamespace():
        scope={'__file__':str(Path(__file__).resolve()),'__name__':'nas_live_embedded'}
        exec(compile(NAS_LIVE_PROGRAM,str(Path(__file__).resolve())+':nas_live','exec'),scope)
        return scope

    def dispatchNasReceiver(words,sinkBase=None):
        scope={'__file__':str(Path(__file__).resolve()),'__name__':'nas_receiver_embedded'}
        exec(compile(NAS_COPY_RECEIVER_PROGRAM,str(Path(__file__).resolve())+':nas_receiver','exec'),scope)
        if sinkBase is not None:
            cfg=json.loads((Path(sinkBase)/'job.json').read_text())
            root=Path(cfg['destination'])
            if cfg.get('role')!='sink' or Path('/data') not in root.parents or root.resolve()!=root:raise RuntimeError('Unsafe NAS retention sink')
            scope['ROOT']=root;scope['MANIFEST']=Path(sinkBase)/'receiver_manifest.json'
        return scope['dispatch'](words)

    _module = ModuleType('download.copy')
    _namespace = dict(locals())
    _module.__dict__.update({k: _namespace[k] for k in ['recentDayDirs', 'isCompleteZip', 'candidateZips', 'alreadyCopied', 'copyFile', 'copyOneStable', 'runWatchCycle', 'todayPathZips', 'mtimeTodayUnderYesterday', 'runCatchupToday', 'workerAlive', 'launchWorker', 'runKeepalive', 'runWorker', '_mountSource', '_rsyncRunning', 'runSyncKeepalive', 'nasNamespace', 'dispatchNasReceiver', 'NAS_LIVE_PROGRAM', 'NAS_COPY_RECEIVER_PROGRAM']})
    return _module

# ==================== 模块二：远端直接下载 ====================
def _buildDirectDownloadModule():
    """模块二：从远端 FTP 直接下载到本机。

保留十月清单生成、分段续传、失败日志及状态保存，完全不读取 NAS。
11 月补下载由现有 runtime worker 执行，看板继续汇总其状态。
"""
    def _loadSyncConfig(extra_dirs: list[Path] | None = None):
        import importlib

        tried = []
        candidates: list[Path] = []
        if extra_dirs:
            candidates.extend(extra_dirs)
        candidates.extend(SYNC_CONFIG_CANDIDATES)
        # also allow a copy next to this script
        candidates.append(Path(__file__).resolve().parent / "SyncFTPLogs")
        candidates.append(Path(__file__).resolve().parent)

        for candidate in candidates:
            tried.append(str(candidate))
            cfg = candidate / "sync_config.py"
            try:
                if not cfg.is_file():
                    continue
                # ensure readable before import
                with cfg.open("r", encoding="utf-8") as fh:
                    fh.read(1)
            except OSError as err:
                tried[-1] = f"{candidate} ({err})"
                continue
            path = str(candidate)
            if path in sys.path:
                sys.path.remove(path)
            sys.path.insert(0, path)
            if "sync_config" in sys.modules:
                del sys.modules["sync_config"]
            return importlib.import_module("sync_config")
        raise FileNotFoundError(
            "sync_config.py not found/readable; tried: " + " | ".join(tried)
        )

    def _octoberTargets(sync_config):
        """(cm, remote_folder, local_site_folder) including FXHC NoArchive."""
        out = []
        for t in sync_config.SYNC_TARGETS:
            if t.get("kind") != "TestData":
                continue
            local = Path(t["local"]).name  # e.g. fxlh_1h_zip
            out.append((t["cm"], t["folder"], local))
        out.append(("FXHC", "NoArchive_ALL/FXHC_TestData", "fxhc_1h_zip"))
        return out

    def _lftpClsNames(sync_config, remote_dir: str, timeout: int = 600) -> list[str]:
        cmd = f"{sync_config.LFTP_SETTINGS} cls -1 {remote_dir}/; bye"
        try:
            r = subprocess.run(
                [
                    "lftp",
                    "-u",
                    f"{sync_config.LFTP_USERNAME},{sync_config.LFTP_PASSWORD}",
                    "-e",
                    cmd,
                    sync_config.LFTP_HOST,
                ],
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except (subprocess.TimeoutExpired, OSError):
            return []
        names = []
        for line in (r.stdout or "").splitlines():
            name = line.strip().rstrip("/").split("/")[-1]
            if name.lower().endswith(".zip") and "_202610" in name:
                names.append(name)
        return names

    def _localRelForOctober(site_folder: str, filename: str) -> str | None:
        m = OCT_NAME_RE.search(filename)
        if not m:
            return None
        day = m.group(1)
        return f"{site_folder}/2026/10/{day}/{filename}"

    def _octoberQueueSortKey(item: tuple[str, str, str]) -> tuple[str, str]:
        _remote, rel, _site = item
        match = OCT_TIMESTAMP_RE.search(Path(rel).name)
        timestamp = match.group(1) if match else "9999999999"
        return timestamp, rel

    def _octoberDataDay(rel: str) -> str:
        match = OCT_TIMESTAMP_RE.search(Path(rel).name)
        if not match:
            return "unknown"
        return match.group(1)[6:8]

    def _isNonemptyFile(path: Path) -> bool:
        try:
            return path.is_file() and path.stat().st_size > 0
        except OSError:
            return False

    def _octoberPartialPath(local_path: Path) -> Path:
        default = local_path.with_name(local_path.name + f".part.oct.{os.getpid()}")
        try:
            candidates = [
                path
                for path in local_path.parent.glob(local_path.name + ".part.oct.*")
                if not path.name.endswith(".lftp-pget-status")
            ]
        except OSError:
            return default
        if not candidates:
            return default
        return max(candidates, key=lambda path: path.stat().st_mtime_ns)

    def _lftpPget(
        sync_config,
        remote_path: str,
        local_path: Path,
        segments: int = 4,
        timeout: int = 6 * 60 * 60,
    ) -> int:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        partial = _octoberPartialPath(local_path)
        # quote paths for lftp
        remote_q = remote_path.replace('"', r"\"")
        local_q = str(partial).replace('"', r"\"")
        cmd = (
            f"{sync_config.LFTP_SETTINGS}"
            f'pget -c -n {segments} "{remote_q}" -o "{local_q}"; bye'
        )
        try:
            r = subprocess.run(
                [
                    "lftp",
                    "-u",
                    f"{sync_config.LFTP_USERNAME},{sync_config.LFTP_PASSWORD}",
                    "-e",
                    cmd,
                    sync_config.LFTP_HOST,
                ],
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return 124
        except OSError:
            return 1
        if r.returncode == 0 and partial.is_file() and partial.stat().st_size > 0:
            os.replace(partial, local_path)
            return 0
        try:
            if partial.exists():
                # keep partial for resume next run
                pass
        except OSError:
            pass
        return r.returncode or 1

    def runDownloadOctober(
        dst_root: Path,
        log_path: Path,
        state_path: Path,
        workers_segments: int = 4,
        sync_config_dir: Path | None = None,
    ) -> dict:
        """Download only October (*_202610*) TestData zips into dst_root."""
        extra = [sync_config_dir] if sync_config_dir else None
        sync_config = _loadSyncConfig(extra)
        state = loadState(state_path)
        done = set(state.get("done", []))
        targets = _octoberTargets(sync_config)

        log(log_path, f"download_october start dst={dst_root}")
        # discover
        queue: list[tuple[str, str, str]] = []  # remote, rel, site
        seen_rel = set()
        requeued_missing = 0
        for root in LFTP_ROOTS:
            for cm, folder, site in targets:
                if folder.startswith("NoArchive") and "rno2" in root:
                    continue
                remote_dir = f"{root}/{folder}"
                names = _lftpClsNames(sync_config, remote_dir)
                log(log_path, f"list {cm} root={root.split('/')[1]} n={len(names)}")
                for name in names:
                    rel = _localRelForOctober(site, name)
                    if not rel or rel in seen_rel:
                        continue
                    seen_rel.add(rel)
                    local = dst_root / rel
                    if _isNonemptyFile(local):
                        done.add(rel)
                        continue
                    if rel in done:
                        done.remove(rel)
                        requeued_missing += 1
                    queue.append((f"{remote_dir}/{name}", rel, site))

        queue.sort(key=_octoberQueueSortKey)
        queue_by_day: dict[str, int] = {}
        for _remote, rel, _site in queue:
            day = _octoberDataDay(rel)
            queue_by_day[day] = queue_by_day.get(day, 0) + 1

        state["done"] = sorted(done)
        saveState(state_path, state)
        by_day = ",".join(f"{day}:{queue_by_day[day]}" for day in sorted(queue_by_day))
        log(
            log_path,
            f"download_october reconcile remote={len(seen_rel)} "
            f"target_present={len(seen_rel) - len(queue)} missing={len(queue)} "
            f"requeued_missing={requeued_missing} by_day={by_day}",
        )
        log(log_path, f"download_october queue={len(queue)} already_done={len(done)}")

        ok = fail = skipped_existing = 0
        active_day = None
        for idx, (remote, rel, _site) in enumerate(queue, 1):
            day = _octoberDataDay(rel)
            if day != active_day:
                active_day = day
                log(log_path, f"download_october day_start day={day} index={idx}/{len(queue)}")
            local = dst_root / rel
            if _isNonemptyFile(local):
                done.add(rel)
                skipped_existing += 1
                continue
            log(log_path, f"get [{idx}/{len(queue)}] {rel}")
            rc = _lftpPget(sync_config, remote, local, segments=workers_segments)
            if rc == 0 and _isNonemptyFile(local):
                done.add(rel)
                ok += 1
                log(log_path, f"ok {rel} bytes={local.stat().st_size}")
            else:
                fail += 1
                log(log_path, f"FAIL rc={rc} {rel}")
            if idx % 5 == 0:
                state["done"] = sorted(done)
                saveState(state_path, state)

        state["done"] = sorted(done)
        saveState(state_path, state)
        summary = {
            "queued": len(queue),
            "ok": ok,
            "fail": fail,
            "skipped_existing": skipped_existing,
            "requeued_missing": requeued_missing,
            "done_total": len(done),
        }
        log(
            log_path,
            f"download_october done queued={summary['queued']} ok={summary['ok']} "
            f"fail={summary['fail']} skipped_existing={summary['skipped_existing']} "
            f"requeued_missing={summary['requeued_missing']} "
            f"done_total={summary['done_total']}",
        )
        return summary

    _module = ModuleType('download.directDownload')
    _namespace = dict(locals())
    _module.__dict__.update({k: _namespace[k] for k in ['_loadSyncConfig', '_octoberTargets', '_lftpClsNames', '_localRelForOctober', '_octoberQueueSortKey', '_octoberDataDay', '_isNonemptyFile', '_octoberPartialPath', '_lftpPget', 'runDownloadOctober']})
    return _module

# ==================== 看板：结构化数据只读查询 ====================
def dashboardQueryMain(argv):
    """Bounded read-only published-data queries; never load or change parser state."""
    import mleParser
    parser=argparse.ArgumentParser()
    parser.add_argument('--kind',choices=['files','tests','review'],required=True)
    parser.add_argument('--page',type=int,default=1)
    parser.add_argument('--file-uid',default='')
    args=parser.parse_args(argv)
    if not 1<=args.page<=1000000:raise ValueError('Invalid page')
    config=mleParser.readJson('/data/Database/.mleEtl/clickhouse.json')
    store=mleParser.ClickHouseStore({**config,'requestTimeoutSeconds':8})
    if args.kind in ['tests','review'] and not re.fullmatch(r'[a-f0-9]{64}',args.file_uid):raise ValueError('Invalid MLE identifier')
    if args.kind=='tests':
        import contextlib,io
        output=io.StringIO()
        with contextlib.redirect_stdout(output):
            mleParser.verifiedQuery({**config,'requestTimeoutSeconds':8},args.kind,args.page,args.file_uid)
        result=json.loads(output.getvalue())
        activeVersion=(
            'SELECT argMax(tuple(loadAttemptUid,status),recordSeq) AS p FROM '
            +store.fullName('operationRecord')
            +" WHERE recordType='publication' AND sourceContentUid={uid:String}"
        )
        contexts=store.query(
            'SELECT documentIndex,runIndex,sourcePathInfo,sourceData.^value.ModsRun.FinalRcData AS finalRcData FROM '
            +store.fullName('boardChipInfo')+' WHERE sourceContentUid={uid:String} '
            +'AND loadAttemptUid IN (SELECT tupleElement(p,1) FROM ('+activeVersion+") WHERE tupleElement(p,2)='published')",
            {'param_uid':args.file_uid},
        )
        byRun={(r['documentIndex'],r['runIndex']):r for r in contexts}
        for run in result['runs']:
            run['FinalRcData']=byRun.get((run['documentIndex'],run['runIndex']),{}).get('finalRcData')
        result['source']['sourcePathInfo']=[r['sourcePathInfo'] for r in contexts if r.get('sourcePathInfo')]
        print(json.dumps(result,ensure_ascii=False));return 0
    if args.kind=='review':
        parameters={'param_uid':args.file_uid}
        rows=store.query("SELECT status,loadAttemptUid,details.^sourceContext AS sourceContext,details.^sourcePathInfo AS sourcePathInfo,details.productBindings AS productBindings,details.issues AS issues FROM "+store.fullName('validationRecord')+" WHERE sourceContentUid={uid:String} AND recordType='validation' ORDER BY recordSeq DESC LIMIT 1",parameters)
        result={'fileUid':args.file_uid,'validation':rows[0] if rows else {}}
        sources=store.query("SELECT DISTINCT toString(details.sourcePath) AS sourcePath,toString(details.memberChain) AS memberChain FROM "+store.fullName('operationRecord')+" WHERE recordType='sourceOccurrence' AND sourceContentUid={uid:String} LIMIT 10",parameters)
        plan=mleParser.readJson('/data/Database/.mleEtl/plan.json')
        planned={p['sourcePath'] for p in plan.get('packages',[])}
        context=result['validation'].get('sourceContext') or {}
        if context.get('sourcePath') and not any(r['sourcePath']==context['sourcePath'] for r in sources):sources.insert(0,{'sourcePath':context['sourcePath'],'memberChain':context.get('memberChain',[])})
        for row in sources:
            if isinstance(row.get('memberChain'),str):
                try:row['memberChain']=json.loads(row['memberChain'])
                except ValueError:pass
            if row['sourcePath'] in planned:
                try:row['sourceBytes']=Path(row['sourcePath']).stat().st_size;row['exists']=True
                except FileNotFoundError:row['exists']=False
        result['sources']=sources
        result['queriedAt']=mleParser.nowIso()
        print(json.dumps(result,ensure_ascii=False));return 0
    table=store.fullName('operationRecord')
    latest="SELECT sourceContentUid,argMax(tuple(loadAttemptUid,status),recordSeq) AS p FROM "+table+" WHERE recordType='publication' GROUP BY sourceContentUid"
    active="SELECT sourceContentUid FROM ("+latest+") WHERE tupleElement(p,2)='published'"
    total=store.query('SELECT count() AS n FROM ('+active+')')[0]['n']
    # Paginate identifiers before reading JSON manifests. Avoid aggregating every
    # full JSON payload for a ten-row page.
    selected=active+' ORDER BY sourceContentUid LIMIT '+str((args.page-1)*10)+',10'
    sql="SELECT sourceContentUid,tupleElement(p,1) AS loadAttemptUid,tupleElement(p,3) AS details FROM (SELECT sourceContentUid,argMax(tuple(loadAttemptUid,status,details),recordSeq) AS p FROM "+table+" WHERE recordType='publication' AND sourceContentUid IN ("+selected+") GROUP BY sourceContentUid) WHERE tupleElement(p,2)='published' ORDER BY sourceContentUid"
    result=[]
    for row in store.query(sql):
        details=row['details'];manifest=details['manifest'];routes=details.get('routes',[])
        chain=manifest.get('sourceMemberChain',[])
        result.append({'fileUid':row['sourceContentUid'],'sha256':row['sourceContentUid'],
            'packageUid':manifest.get('sourcePackageUid',''),'packageName':'Published',
            'mleName':chain[-1]['name'].split('/')[-1] if chain else 'MLE',
            'name':chain[-1]['name'] if chain else 'MLE','sourcePath':manifest.get('sourcePath',''),
            'memberChain':json.dumps(chain,ensure_ascii=False),'runs':manifest.get('runCount',len({(r['documentIndex'],r['runIndex']) for r in routes})),
            'tests':len(routes),'outputBytes':0})
    print(json.dumps({'kind':'files','page':args.page,'pageSize':10,'total':total,
        'rows':result,'queriedAt':mleParser.nowIso(),'engine':'ClickHouse · published only'},ensure_ascii=False))
    return 0

def structuredQueryMain(argv):
    import sqlite3
    import uuid
    import datetime as dt
    ap=argparse.ArgumentParser(description='Read-only structured data queries; SQL text is not accepted')
    ap.add_argument('kind',choices=['files','tests','catalog'])
    ap.add_argument('--page',type=int,default=1)
    ap.add_argument('--file-uid',default='')
    args=ap.parse_args(argv)
    if not 1<=args.page<=1000000:raise ValueError('Invalid page')
    runtime=Path('/data/zip/logs/mle_etl_20261101')
    output=Path(json.loads((runtime/'plan.json').read_bytes())['outputRoot'])
    db=sqlite3.connect((runtime/'queue.sqlite').as_uri()+'?mode=ro',uri=True,timeout=5)
    db.row_factory=sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    pageSize=10;offset=(args.page-1)*pageSize
    now=dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')
    def emit(value):print(json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False))
    if args.kind=='files':
        db.execute('BEGIN')
        total=db.execute("SELECT COUNT(*) FROM sourceFile s JOIN mleContent m ON s.sha256=m.sha256 WHERE s.isMle=1 AND m.status='complete'").fetchone()[0]
        rows=db.execute('''SELECT s.fileUid,s.packageUid,s.sha256,s.name,s.memberChain,p.sourcePath,m.stats
            FROM sourceFile s JOIN mleContent m ON s.sha256=m.sha256 JOIN packageJob p ON p.packageUid=s.packageUid
            WHERE s.isMle=1 AND m.status='complete' ORDER BY s.rowid LIMIT ? OFFSET ?''',(pageSize,offset)).fetchall()
        items=[]
        for row in rows:
            item=dict(row);stats=json.loads(item.pop('stats') or '{}')
            item.update(packageName=Path(item['sourcePath']).name,mleName=item['name'].replace('\\','/').split('/')[-1],
                runs=stats.get('runs',0),tests=stats.get('tests',0),outputBytes=stats.get('outputBytes',0))
            items.append(item)
        db.rollback();db.close()
        emit({'kind':'files','page':args.page,'pageSize':pageSize,'total':total,'rows':items,'queriedAt':now})
        return 0
    import duckdb
    if args.kind=='catalog':
        import fcntl
        import pyarrow as pa
        import pyarrow.parquet as pq
        with (runtime/'catalog.lock').open('a') as lock:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:emit({'status':'alreadyRefreshing'});return 0
            snapshot=output/'queryCatalog'/uuid.uuid4().hex;snapshot.mkdir(parents=True)
            schemas={
              'sourceFile':pa.schema([('fileUid',pa.string()),('packageUid',pa.string()),('memberChain',pa.string()),('name',pa.string()),('category',pa.string()),('sourceBytes',pa.int64()),('compressedBytes',pa.int64()),('sha256',pa.string()),('isMle',pa.int64()),('isArchive',pa.int64())]),
              'packageJob':pa.schema([('sourcePath',pa.string()),('packageUid',pa.string()),('sourceSha256',pa.string()),('status',pa.string()),('inventoryComplete',pa.int64()),('stats',pa.string()),('error',pa.string()),('updatedAt',pa.string())])}
            db.execute('BEGIN')
            for table,schema in schemas.items():
                cursor=db.execute('SELECT * FROM '+table)
                with pq.ParquetWriter(snapshot/(table+'.parquet'),schema,compression='zstd') as writer:
                    while batch:=cursor.fetchmany(5000):writer.write_table(pa.Table.from_pylist([dict(row) for row in batch],schema=schema))
            db.rollback();db.close()
            tmp=output/('catalog-'+uuid.uuid4().hex+'.duckdb')
            tables=['nodeFact','fieldDictionary','runFact','testItemFact']+[p+k+'Fact' for p in ['scalar','series'] for k in ['Int','Float','Bool','Text','BigInt']]
            with duckdb.connect(str(tmp)) as conn:
                conn.execute('SET threads=1')
                for table in tables+list(schemas):
                    path=(snapshot/(table+'.parquet')) if table in schemas else (output/'content'/'*'/(table+'.parquet'))
                    conn.execute('CREATE VIEW "'+table+'" AS SELECT * FROM read_parquet(\''+str(path).replace("'","''")+'\',hive_partitioning=false)')
                conn.execute("CREATE VIEW occurrenceRun AS SELECT sha256(s.fileUid || ':' || r.runKey) AS runUid,s.fileUid,s.packageUid,r.* FROM runFact r JOIN sourceFile s ON s.sha256=r.mleSha256 AND s.isMle=1")
                conn.execute("CREATE VIEW occurrenceTest AS SELECT sha256(s.fileUid || ':' || t.testKey) AS testUid,s.fileUid,s.packageUid,t.* FROM testItemFact t JOIN sourceFile s ON s.sha256=t.mleSha256 AND s.isMle=1")
                counts={t:conn.execute('SELECT COUNT(*) FROM "'+t+'"').fetchone()[0] for t in ['runFact','testItemFact','occurrenceTest']}
            os.replace(tmp,output/'catalog.duckdb')
            info={'updatedAt':now,'catalog':str(output/'catalog.duckdb'),'snapshotRoot':str(snapshot),'counts':counts,'type':'DuckDB file catalog over Parquet','networkPort':None}
            temp=output/('catalogManifest.'+uuid.uuid4().hex+'.tmp');temp.write_text(json.dumps(info,ensure_ascii=False));os.replace(temp,output/'catalogManifest.json');emit(info)
            return 0
    if not re.fullmatch(r'[0-9a-f]{64}',args.file_uid):raise ValueError('Invalid fileUid')
    row=db.execute('''SELECT s.*,p.sourcePath,m.status FROM sourceFile s JOIN packageJob p ON p.packageUid=s.packageUid
        JOIN mleContent m ON s.sha256=m.sha256 WHERE s.fileUid=? AND s.isMle=1''',(args.file_uid,)).fetchone()
    if row is None or row['status']!='complete':raise ValueError('Validated MLE source not found')
    source=dict(row);db.close()
    if not re.fullmatch(r'[0-9a-f]{64}',source['sha256']):raise ValueError('Invalid content identity')
    folder=output/'content'/source['sha256'];manifest=json.loads((folder/'manifest.json').read_bytes())
    if not manifest.get('validated'):raise ValueError('MLE still awaiting validation')
    conn=duckdb.connect(':memory:',config={'threads':'1','memory_limit':'1GB'})
    for table in ['nodeFact','runFact','testItemFact','scalarIntFact','scalarTextFact']:
        conn.execute('CREATE VIEW "'+table+'" AS SELECT * FROM read_parquet(\''+str(folder/(table+'.parquet')).replace("'","''")+'\')')
    total=conn.execute('SELECT COUNT(*) FROM testItemFact').fetchone()[0]
    sql='''WITH tp AS (SELECT * FROM testItemFact ORDER BY documentIndex,runIndex,testIndex LIMIT ? OFFSET ?),
      n AS MATERIALIZED(SELECT nodeId,parentId,memberName FROM nodeFact),
      vi AS MATERIALIZED(SELECT nodeId,value FROM scalarIntFact),vt AS MATERIALIZED(SELECT nodeId,value FROM scalarTextFact)
      SELECT t.documentIndex,t.runIndex,t.testIndex,t.testKey,nv.value testName,sv.value testSeq,gv.value gpuIndex,
        rv.value rc,tv.value rcText,dv.value durationUs FROM tp t
      LEFT JOIN n inf ON inf.parentId=t.nodeId AND inf.memberName='Info'
      LEFT JOIN n res ON res.parentId=t.nodeId AND res.memberName='Results'
      LEFT JOIN n nam ON nam.parentId=inf.nodeId AND nam.memberName='Name' LEFT JOIN vt nv ON nv.nodeId=nam.nodeId
      LEFT JOIN n seq ON seq.parentId=inf.nodeId AND seq.memberName='TestSeq' LEFT JOIN vi sv ON sv.nodeId=seq.nodeId
      LEFT JOIN n gpu ON gpu.parentId=inf.nodeId AND gpu.memberName='Gpu' LEFT JOIN vi gv ON gv.nodeId=gpu.nodeId
      LEFT JOIN n rc ON rc.parentId=res.nodeId AND rc.memberName='Rc' LEFT JOIN vi rv ON rv.nodeId=rc.nodeId
      LEFT JOIN n rct ON rct.parentId=res.nodeId AND rct.memberName='RcText' LEFT JOIN vt tv ON tv.nodeId=rct.nodeId
      LEFT JOIN n dur ON dur.parentId=res.nodeId AND dur.memberName='DurationUs' LEFT JOIN vi dv ON dv.nodeId=dur.nodeId
      ORDER BY t.documentIndex,t.runIndex,t.testIndex'''
    cur=conn.execute(sql,[pageSize,offset]);cols=[x[0] for x in cur.description];tests=[dict(zip(cols,r)) for r in cur.fetchall()]
    import hashlib
    for test in tests:test['testUid']=hashlib.sha256((args.file_uid+':'+test['testKey']).encode()).hexdigest()
    runSql='''SELECT r.documentIndex,r.runIndex,r.runKey,r.hasTests,r.testCount,v.value rawRunId,rv.value finalRc,tv.value finalRcText FROM runFact r
      LEFT JOIN nodeFact id ON id.parentId=r.nodeId AND id.memberName='RunId' LEFT JOIN scalarIntFact v ON v.nodeId=id.nodeId
      LEFT JOIN nodeFact fr ON fr.parentId=r.nodeId AND fr.memberName='FinalRcData'
      LEFT JOIN nodeFact rc ON rc.parentId=fr.nodeId AND rc.memberName='RcNumber' LEFT JOIN scalarIntFact rv ON rv.nodeId=rc.nodeId
      LEFT JOIN nodeFact tx ON tx.parentId=fr.nodeId AND tx.memberName='RcText' LEFT JOIN scalarTextFact tv ON tv.nodeId=tx.nodeId
      ORDER BY r.documentIndex,r.runIndex LIMIT 100'''
    cur=conn.execute(runSql);cols=[x[0] for x in cur.description];runs=[dict(zip(cols,r)) for r in cur.fetchall()];conn.close()
    emit({'kind':'tests','page':args.page,'pageSize':pageSize,'total':total,'rows':tests,'runs':runs,'source':source,
      'validated':True,'queriedAt':now,'engine':'DuckDB read-only Parquet queries','versions':manifest.get('stats',{}).get('versions',[])})
    return 0


# ==================== 模块三：只读看板 ====================
def _buildDashboardModule():
    """模块三：只读对账和可视化界面。

保留 HTML 模板、文件历史、API、轮询刷新及原有地址和输出位置。
HTTP 页面只读；--ensure-serving 沿用现有 copy 保活入口。
"""
    import argparse

    import collections

    import concurrent.futures

    import datetime as dt

    import fcntl

    import gzip

    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import json

    import os

    from pathlib import Path

    import re

    import runpy

    import socket

    import stat

    import shlex

    import subprocess

    import sys

    import threading

    import time

    import urllib.error

    import urllib.parse

    import urllib.request

    sys.dont_write_bytecode = True

    HERE = Path(__file__).resolve().parent

    OUTPUT = HERE / 'zipDownloadDashboard.html'

    TEMPLATE = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="light">
<title>ZIP Downloads · TeslaProduct</title>
<style>
:root{--bg:#f4f6f9;--ink:#1c293d;--muted:#728098;--line:#e6ebf2;--blue:#4564e8;--purple:#a7b5fb;--green:#16a38e;--amber:#d99322;--red:#dc6363;--radius:16px}*{box-sizing:border-box}body{margin:0;background:var(--bg);font:14px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;color:var(--ink)}button,input,select{font:inherit}button,a{ -webkit-tap-highlight-color:transparent}button{cursor:pointer}button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible{outline:3px solid #8b9ff9;outline-offset:3px}a{text-decoration:none;color:inherit}.sidebar{position:fixed;inset:0 auto 0 0;width:222px;background:#111e35;color:#94a5bf;display:flex;flex-direction:column;padding:29px 19px;z-index:20}.brand{display:flex;align-items:center;gap:11px;color:white;font-size:17px;font-weight:700;padding:0 10px 32px}.mark{height:34px;width:34px;border-radius:10px;background:var(--blue);display:grid;place-items:center;font-size:21px;box-shadow:0 5px 16px #0003}.brand small{display:block;font-size:10px;letter-spacing:2px;color:#97a9ca;font-weight:500}.nav-label{font-size:10px;letter-spacing:2px;padding:10px 14px;color:#657b9b}.nav{display:flex;gap:12px;align-items:center;border:0;color:inherit;background:none;text-align:left;width:100%;padding:12px 15px;border-radius:9px;margin:3px 0;font-size:13px}.nav:hover{background:#ffffff0a}.nav.active{background:#4564e829;color:#c9d2ff}.nav svg{width:18px;height:18px;stroke:currentColor;fill:none;stroke-width:1.6}.nav .soon{margin-left:auto;font-size:9px;background:#ffffff0d;padding:1px 5px;border-radius:4px;color:#8ea1bf}.side-bottom{margin-top:auto;border-top:1px solid #ffffff12;padding:21px 11px 0;font-size:11px}.side-bottom strong{display:block;color:#d3e0f6;font-weight:500}.dot{width:7px;height:7px;background:var(--green);border-radius:100%;display:inline-block;margin-right:7px}.side-tag{display:flex;align-items:center;margin-top:10px;color:#96a7c2}main{margin-left:222px;padding:27px 35px 45px;max-width:1880px}.topbar{display:flex;justify-content:space-between;align-items:center;margin-bottom:27px;color:var(--muted);font-size:12px}.crumb{display:flex;gap:10px;align-items:center}.crumb b{color:#46566f;font-weight:500}.snapshot{display:flex;align-items:center;gap:8px;font-variant-numeric:tabular-nums}.snapshot span{background:#e8eef9;color:#64748f;padding:3px 8px;border-radius:5px;font-size:10px}.heading{display:flex;align-items:center;justify-content:space-between;gap:20px;margin-bottom:21px}h1{font-size:27px;letter-spacing:-.7px;line-height:1.3;margin:0 0 8px;font-weight:680}.subtitle{color:var(--muted);font-size:12px;margin:0}.actions{display:flex;gap:9px}.btn{background:white;color:#526079;border:1px solid #dce3ee;padding:8px 14px;border-radius:8px;font-size:12px;white-space:nowrap;display:inline-flex;align-items:center;justify-content:center;gap:7px}.btn:hover{background:#f7f9ff}.btn.primary{color:white;background:var(--blue);border-color:var(--blue)}.btn.primary:hover{background:#3654d5}.priority{display:flex;align-items:center;justify-content:space-between;gap:15px;background:#eaf0ff;border:1px solid #dbe4fd;border-radius:11px;padding:12px 16px;margin-bottom:22px;font-size:12px;color:#4e6290}.priority strong{color:#3e57b4}.priority b{display:inline-block;font-size:10px;letter-spacing:.6px;color:white;background:var(--blue);padding:2px 7px;border-radius:4px;margin-right:9px}.priority span:last-child{white-space:nowrap}.toolbar{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:18px}.segmented{display:flex;background:#e9edf4;padding:4px;border-radius:9px;gap:3px}.segmented button{background:none;border:0;color:#718098;padding:7px 16px;border-radius:6px;font-size:12px}.segmented button.active{background:white;color:#31466c;box-shadow:0 1px 5px #1c293d12;font-weight:600}.scope{font-size:11px;color:var(--muted)}.metrics{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:16px;margin-bottom:22px}.metric{background:white;border:1px solid var(--line);border-radius:var(--radius);padding:19px 21px 17px;position:relative;overflow:hidden}.metric-top{font-size:12px;color:#79879c;display:flex;justify-content:space-between;align-items:center}.metric-icon{display:grid;place-items:center;width:29px;height:29px;background:#eef1ff;color:var(--blue);border-radius:8px;font-size:15px}.metric:nth-child(2) .metric-icon{background:#e8f7f3;color:var(--green)}.metric:nth-child(3) .metric-icon{background:#fff6e7;color:var(--amber)}.metric:nth-child(4) .metric-icon{background:#fdf0f0;color:var(--red)}.metric-value{font-size:32px;line-height:1.3;font-weight:650;letter-spacing:-1px;margin:10px 0 7px;font-variant-numeric:tabular-nums}.metric-value small{font-size:12px;margin-left:7px;color:#8d99ab;font-weight:400;letter-spacing:0}.metric-foot{font-size:11px;color:#8c98aa}.metric-foot strong{color:#536782;font-weight:500}.card{background:white;border:1px solid var(--line);border-radius:var(--radius);margin-bottom:22px;overflow:hidden}.card-head{display:flex;justify-content:space-between;align-items:center;gap:15px;padding:20px 23px 15px}.card-head h2{font-size:15px;margin:0 0 3px;font-weight:650;letter-spacing:.1px}.card-head p{font-size:11px;color:var(--muted);margin:0}.head-tools{display:flex;align-items:center;gap:16px}.legend{display:flex;gap:15px;font-size:10px;color:#748098}.legend i{height:7px;width:7px;display:inline-block;border-radius:2px;margin-right:5px}.mini-toggle{display:flex;background:#f1f4f8;border-radius:6px;padding:3px}.mini-toggle button{border:0;background:none;color:#7a879d;font-size:11px;border-radius:4px;padding:4px 10px}.mini-toggle .active{background:white;box-shadow:0 1px 4px #0001;color:#314b85}.chart-wrap{padding:0 20px 12px;position:relative;overflow-x:auto}.chart-wrap svg{width:100%;min-width:550px;display:block;overflow:visible}.chart-wrap text{font-family:inherit}.chart-day{cursor:pointer;outline:none}.chart-day:focus-visible rect:not(.hit){stroke:#223d76;stroke-width:1.5}.chart-bottom{border-top:1px solid #edf0f5;display:flex;justify-content:space-between;padding:12px 23px;color:#8995a8;font-size:10px}.progress-pill{color:#218c7b;background:#ebf8f4;border-radius:4px;padding:1px 6px}.section-title{display:flex;align-items:center;justify-content:space-between;margin:26px 0 13px}.section-title h2{font-size:15px;margin:0}.section-title span{font-size:11px;color:var(--muted)}.tasks{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px;margin-bottom:14px}.task{background:white;border:1px solid var(--line);border-radius:13px;padding:17px 20px;min-width:0}.task-header{display:flex;align-items:center;justify-content:space-between;margin-bottom:13px}.host{font-size:13px;font-weight:600}.host small{font-weight:400;font-size:10px;color:#8e9aab;margin-left:7px}.tag{color:#188c79;background:#e9f7f2;font-size:10px;padding:2px 7px;border-radius:4px;white-space:nowrap}.tag.warn{color:#ad7923;background:#fff5df}.task-rate{font-size:24px;letter-spacing:-.5px;font-weight:600;margin-bottom:10px}.task-rate small{font-size:11px;color:#8b98aa;font-weight:400;letter-spacing:0}.task-name{font-size:10px;color:#7d8aa0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;margin-bottom:10px}.task-grid{display:grid;grid-template-columns:1fr 1fr;gap:9px;font-size:10px;color:#8b97a9}.task-grid strong{display:block;color:#54657d;font-weight:500;font-size:12px;margin-bottom:2px}.copy-strip{display:flex;align-items:center;justify-content:space-between;gap:14px;padding:12px 17px;background:#edf6f3;border:1px solid #d9eae4;border-radius:9px;color:#54786d;font-size:11px;margin-bottom:25px}.copy-strip strong{color:#2b6d59}.copy-strip small{font-size:10px}.table-scroll{overflow-x:auto}table{border-collapse:collapse;width:100%;text-align:left;font-size:11px;white-space:nowrap}th{background:#f8fafd;color:#7d8a9d;font-size:10px;letter-spacing:.2px;font-weight:500;padding:12px 15px;border-top:1px solid #edf0f5;border-bottom:1px solid #edf0f5}td{padding:12px 15px;border-bottom:1px solid #f0f3f7;font-variant-numeric:tabular-nums;color:#53647e}tbody tr:hover{background:#fafbfe}td:first-child,th:first-child{padding-left:23px}.num{text-align:right}.cell-sub{display:block;font-size:9px;color:#9aa5b5;margin-top:1px}.date-link{background:none;padding:0;border:0;color:#3f5275;font-size:11px}.date-link:hover{color:var(--blue)}.p1{font-size:8px;background:#edf0ff;color:#6175d5;margin-left:7px;padding:1px 4px;border-radius:3px}.bar-track{height:4px;width:68px;background:#edf1f6;border-radius:3px;display:inline-block;margin-right:8px;vertical-align:middle;overflow:hidden}.bar-track i{display:block;height:100%;background:var(--green)}.total-row td{background:#f8fafd;font-weight:600}.table-note{font-size:10px;color:#8a98aa;padding:12px 23px;display:flex;justify-content:space-between;gap:10px}.filter-row{display:flex;gap:10px;align-items:center;padding:0 23px 17px;flex-wrap:wrap}.search{position:relative;flex:1;min-width:180px}.search input{padding:8px 12px 8px 31px;border:1px solid #e1e7f0;border-radius:7px;font-size:11px;width:100%;color:#52657f;background:#fbfcfe}.search:before{content:'⌕';position:absolute;left:11px;top:3px;font-size:21px;color:#9ba8ba}.filter-row select{border:1px solid #e1e7f0;border-radius:7px;padding:7px 10px;font-size:11px;color:#667891;background:white;max-width:180px}.filter-row .clear{border:0;background:none;color:var(--blue);font-size:11px}.file-name{font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-size:10px;max-width:440px;overflow:hidden;text-overflow:ellipsis;display:block;color:#445876}.status{font-size:9px;padding:3px 7px;border-radius:4px;display:inline-block}.status.matched{color:#168975;background:#e9f7f1}.status.missing{color:#b88122;background:#fff5e3}.status.mismatch,.status.conflict{color:#c25c60;background:#fdf0f0}.status.local_only,.status.inactive{color:#7e8aa0;background:#edf1f6}.detail-btn{border:0;background:none;color:#647bcb;font-size:10px}.pagination{display:flex;align-items:center;gap:11px}.pagination .btn{padding:3px 10px;font-size:10px}.pagination .btn:disabled{opacity:.4;cursor:default}.parse-card{padding:25px}.parse-card h2{font-size:17px;margin:0 0 6px}.parse-card p{color:#8290a4;font-size:12px}.pipeline{display:grid;grid-template-columns:repeat(4,1fr);gap:20px;margin:25px 0}.pipeline>div{padding:20px;border:1px dashed #d7e0ed;border-radius:12px;position:relative}.pipeline>div:not(:last-child):after{content:'→';position:absolute;right:-17px;top:34px;color:#adbacf}.pipeline b{font-size:12px;font-weight:500;display:block}.pipeline strong{font-size:26px;display:block;color:#9aa9bd;margin:8px 0}.pipeline small{font-size:10px;color:#95a2b5}.parse-empty{padding:50px 20px;text-align:center;background:#fafbfd;border-radius:10px;color:#a4afbe}.parse-empty b{display:block;color:#6c7d97;font-size:13px;font-weight:500;margin:10px}.parse-empty p{font-size:11px}.foot{font-size:10px;line-height:1.9;color:#8b98aa;padding:4px 3px;display:flex;justify-content:space-between;gap:25px}.foot details{max-width:900px}.foot summary{cursor:pointer;color:#6b7d97}.foot .version{white-space:nowrap;color:#a1adbd}.hidden{display:none!important}dialog{border:1px solid #dce4ef;border-radius:15px;padding:0;max-width:820px;width:90%;color:var(--ink);box-shadow:0 20px 80px #172b4540}dialog::backdrop{background:#12213b66;backdrop-filter:blur(3px)}.dialog-head{padding:21px 23px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;align-items:center}.dialog-head h3{font-size:15px;margin:0}.dialog-body{padding:20px 24px;font-size:12px;overflow-wrap:anywhere}.dialog-body dt{color:#8c9aac;margin-top:15px;font-size:10px}.dialog-body dd{margin:5px 0;font-family:ui-monospace,Consolas,monospace;font-size:11px}.dialog-body ul{padding-left:17px;margin:6px 0}.tooltip{position:fixed;z-index:50;background:#16243b;color:#eaf1ff;border-radius:8px;padding:10px 13px;font-size:11px;box-shadow:0 5px 20px #172c4326;pointer-events:none;white-space:pre-line;line-height:1.8}.toast{position:fixed;bottom:22px;left:50%;transform:translateX(-50%);background:#1e304a;color:white;font-size:12px;padding:11px 20px;border-radius:9px;z-index:60;box-shadow:0 5px 25px #0002}.empty-row{text-align:center;padding:35px;color:#97a5b8}.warning-banner{padding:10px 14px;margin-bottom:15px;border:1px solid #f3dfa7;background:#fff9ea;color:#9a762a;border-radius:8px;font-size:11px}@media(min-width:1600px){main{padding:30px 45px}.metric{padding:23px 26px}.metric-value{font-size:36px}}@media(max-width:1180px){.sidebar{width:185px;padding:25px 13px}main{margin-left:185px;padding:24px}.legend{gap:8px}.head-tools{gap:10px}.task{padding:15px}.priority span:last-child{display:none}.metric{padding:15px}.metric-value{font-size:28px}.brand{font-size:15px}}@media(max-width:900px){.sidebar{width:68px;padding:24px 9px}.brand{padding:0 8px 26px}.brand>span:last-child,.nav-label,.nav>span,.side-bottom{display:none}.mark{min-width:32px}.nav{padding:13px 16px}main{margin-left:68px;padding:22px}.heading{align-items:flex-start}.metrics{gap:10px}.metric-value{font-size:24px}.head-tools .legend{display:none}.tasks{gap:10px}.host small{display:none}.task-rate{font-size:22px}.task-grid{grid-template-columns:1fr}.copy-strip small{display:none}.priority{font-size:11px}.segmented button{padding:7px 11px}.pipeline{grid-template-columns:repeat(2,1fr)}.pipeline>div:after{display:none}.snapshot{font-size:10px}}@media(max-width:620px){.sidebar{display:none}main{margin:0;padding:17px 14px}.topbar{margin-bottom:20px}.crumb{font-size:10px}.snapshot span{display:none}.heading{gap:10px}h1{font-size:22px}.subtitle{font-size:10px}.actions .btn:first-child{display:none}.btn{padding:7px 10px;font-size:10px}.priority{padding:10px 12px;align-items:flex-start}.priority b{margin-bottom:4px}.toolbar{align-items:flex-start;flex-direction:column;gap:6px}.segmented{width:100%;justify-content:space-between}.segmented button{padding:7px 10px;font-size:11px}.metrics{grid-template-columns:repeat(2,1fr);gap:10px;margin-bottom:16px}.metric{padding:15px}.metric-value{font-size:28px}.metric-top{font-size:11px}.tasks{grid-template-columns:1fr}.task-grid{grid-template-columns:1fr 1fr}.task-name{margin-bottom:8px}.task-rate{margin-bottom:5px}.card-head{padding:17px 16px 13px}.card-head p{font-size:10px}.chart-bottom{padding:11px 16px;font-size:9px}.card{margin-bottom:16px}.filter-row{padding:0 16px 13px}.filter-row select{max-width:145px}.table-note{padding:12px 16px;align-items:flex-start;flex-direction:column}.section-title{margin-top:21px}.section-title span{font-size:9px}.copy-strip{font-size:10px}.foot{flex-direction:column;gap:8px}.head-tools{gap:6px}.mini-toggle button{padding:4px 7px}.parse-card{padding:19px}.pipeline{gap:10px}.pipeline>div{padding:12px}.tooltip{max-width:90vw}.scope{font-size:10px}}
.metric-date-control{display:flex;align-items:center;gap:9px;flex-wrap:wrap}.metric-date-control label{font-size:11px;color:#728098}.metric-date-control select{border:1px solid #dce3ee;border-radius:7px;background:white;padding:6px 9px;color:#425676;font-size:11px}.live-status{font-size:10px;color:#64877b;margin:-5px 0 16px;line-height:1.8}.live-status.stale{color:#b38234}.metric-date-badge{display:inline-block;font-size:9px;color:#8898b0;margin-bottom:5px}@media(max-width:620px){.metric-date-control{width:100%}.metric-date-control .scope{margin-left:auto}.live-status{font-size:9px}}
.global-summary{border:1px solid #dfe6f5;background:linear-gradient(120deg,#f5f8ff 0%,#fff 70%);border-radius:15px;padding:20px 23px 15px;margin-bottom:21px}.global-head{display:flex;align-items:center;justify-content:space-between;gap:15px;margin-bottom:15px}.global-head h2{margin:0;font-size:14px;font-weight:650}.global-head span{font-size:10px;color:#8795ab}.global-columns{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:25px}.global-column{padding-right:15px}.global-column+.global-column{border-left:1px solid #e3e9f3;padding-left:25px}.global-label{color:#7888a1;font-size:11px}.global-count{font-size:29px;font-weight:650;letter-spacing:-.5px;line-height:1.5;margin:4px 0}.global-count small{font-size:11px;color:#93a0b3;font-weight:400;margin-left:7px;letter-spacing:0}.global-size{font-size:11px;color:#7e8fa7}.global-foot{display:flex;justify-content:space-between;align-items:center;gap:15px;border-top:1px solid #e8edf5;margin-top:16px;padding-top:11px;font-size:10px;color:#8796ab}.global-foot .progress-pill{white-space:nowrap}.global-column:nth-child(2) .global-count{color:#168f7c}.global-column:nth-child(3) .global-count{color:#b98736}@media(max-width:620px){.global-summary{padding:16px;margin-bottom:17px}.global-head{gap:8px;align-items:flex-start}.global-head span{font-size:9px;text-align:right}.global-columns{gap:10px}.global-column{padding:0}.global-column+.global-column{padding-left:11px}.global-count{font-size:23px}.global-count small{font-size:9px;margin-left:3px}.global-label{font-size:9px}.global-size{font-size:10px}.global-foot{align-items:flex-start;flex-direction:column;gap:6px;font-size:9px}}
.nas-range{border:1px solid #dfe6ef;background:white;border-radius:7px;color:#62758f;padding:6px 9px;font-size:11px;max-width:210px}.nas-live{padding:0 23px 13px;color:#7c8da5;font-size:11px;overflow-wrap:anywhere}.nas-live strong{color:#3b6759;font-weight:500}.nas-summary{display:flex;gap:24px;padding:12px 23px;background:#f8fbfa;border-top:1px solid #edf2ef;border-bottom:1px solid #edf2ef;flex-wrap:wrap;color:#7b8d9e;font-size:10px}.nas-summary b{font-size:17px;font-weight:600;color:#536c7f;margin-left:6px}.nas-summary .done b{color:#198f7b}.nas-summary .pending b{color:#b88531}.nas-row-stale{color:#bd8b3f!important}.nas-scope{font-size:9px;border-radius:4px;background:#edf6f2;color:#488a73;padding:2px 6px}.nas-scope.history{background:#f0f3f7;color:#8a97a9}@media(max-width:620px){.nas-range{font-size:9px;max-width:142px}.nas-summary{padding:10px 16px;gap:12px;font-size:9px}.nas-summary b{font-size:15px}.nas-live{padding:0 16px 12px;font-size:10px}}

.remote-day-select{border:1px solid #dce3ee;border-radius:7px;background:white;padding:6px 9px;color:#425676;font-size:12px}.hourly-table{max-height:460px;overflow:auto}.hourly-table thead th{position:sticky;top:0;z-index:1}.remote-note{padding:0 23px 15px;color:#7c8da5;font-size:11px}.source-a{color:#4564e8}.source-b{color:#168c7b}.month-link{border:0;background:none;padding:0;color:#4564e8;font-size:12px;cursor:pointer}.remote-hour-chart svg{min-width:790px}.remote-head{display:flex;gap:20px;padding:0 23px 15px;flex-wrap:wrap;font-size:12px;color:#728098}.remote-head b{font-weight:600}.hour-row-link{border:0;padding:0;background:none;color:#4564e8;font-size:11px}@media(max-width:620px){.remote-note{padding:0 16px 13px;font-size:10px}.remote-head{padding:0 16px 13px;gap:10px;font-size:11px}}

.etl-overview-body{padding:0 23px 20px}.etl-stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:12px 0}.etl-stat{background:#f6f8fc;border-radius:9px;padding:12px 15px;color:#728098;font-size:11px}.etl-stat strong{display:block;font-size:23px;color:#273d61;font-weight:650}.etl-stat small{display:block;font-size:10px}.etl-progress{width:100%;height:8px;accent-color:#4564e8}.etl-current{font-size:11px;color:#718098;overflow-wrap:anywhere;margin-top:8px}.etl-errors{white-space:pre-wrap;overflow-wrap:anywhere;color:#a76c24;font-size:11px;max-height:240px;overflow:auto}.etl-package-name{white-space:normal;max-width:460px;overflow-wrap:anywhere}.etl-profile{display:flex;gap:18px;flex-wrap:wrap;color:#6c7d96;font-size:11px;padding:10px 0}.etl-state{font-size:11px;color:#547195;white-space:normal}@media(max-width:900px){.etl-stats{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:620px){.etl-overview-body{padding:0 16px 16px}.etl-stat strong{font-size:20px}}
.structured-json{white-space:pre-wrap;overflow-wrap:anywhere;background:#f5f7fb;padding:14px;border-radius:8px;max-height:360px;overflow:auto;font-size:11px;color:#48607c}.pagination{flex-wrap:wrap}.btn:disabled{opacity:.4;cursor:default}

.calendar-controls{display:flex;align-items:flex-end;gap:10px;flex-wrap:wrap;padding:13px 16px;margin:-5px 0 16px;background:#fff;border:1px solid var(--line);border-radius:11px}.calendar-field{display:flex;flex-direction:column;gap:4px}.calendar-field label{font-size:10px;color:#728098}.calendar-field input{height:34px;min-width:140px;border:1px solid #dce3ee;border-radius:7px;padding:5px 9px;background:white;color:#425676;font-size:12px}.month-calendar{display:flex;gap:5px;align-items:center}.month-calendar input{min-width:150px}.calendar-step{height:34px;width:30px;border:1px solid #dce3ee;border-radius:7px;background:#f8fafd;color:#526a8d;font-size:18px}.calendar-step:disabled{opacity:.35;cursor:default}.calendar-controls .btn{height:34px;padding:5px 11px}.calendar-message{flex:1 1 220px;font-size:10px;color:#7c8da5;align-self:center;padding-top:14px}.calendar-message.error{color:#bb5f3a}@media(max-width:760px){.toolbar{flex-wrap:wrap}.calendar-controls{gap:8px;padding:11px}.calendar-field{flex:1 1 135px}.calendar-field input{width:100%;min-width:0}.calendar-field.month-field{flex:1 1 100%}.month-calendar input{flex:1;min-width:0}.calendar-message{flex-basis:100%;padding-top:0}.segmented button{padding:7px 11px}}
</style>
</head>
<body>
<aside class="sidebar"><a class="brand" href="#overview"><span class="mark">▦</span><span>TeslaProduct<small>DATA OPERATIONS</small></span></a><div class="nav-label">Workspace</div>
<button class="nav active" data-nav="overview"><svg viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/></svg><span>Download overview</span></button>
<button class="nav" data-nav="daily"><svg viewBox="0 0 24 24"><path d="M4 5h16v16H4zM4 10h16M8 3v4M16 3v4M8 14h2M14 14h2M8 17h2M14 17h2"/></svg><span>Daily reconciliation</span></button>
<button class="nav" data-nav="files"><svg viewBox="0 0 24 24"><path d="M5 3h9l5 5v13H5zM14 3v6h5M8 13h8M8 17h6"/></svg><span>File details</span></button>
<button class="nav" data-nav="parsing"><svg viewBox="0 0 24 24"><path d="M4 20V10M10 20V4M16 20v-8M22 20H2"/></svg><span>Parsing</span><span class="soon">Live</span></button>
<button class="nav" data-nav="structured"><svg viewBox="0 0 24 24"><ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 4 16 4 16 0V5M4 12c0 4 16 4 16 0"/></svg><span>Structured records</span></button>
<div class="side-bottom"><strong>10.22.24.122</strong>Local storage node<div class="side-tag"><i class="dot" id="side-copy-dot"></i><span id="side-copy">Checking copy status</span></div><div style="margin-top:16px;color:#657b9b">ZIP INVENTORY · v1.0</div></div></aside>
<main id="overview">
<div class="topbar"><div class="crumb">Workspace <span> / </span><b id="breadcrumb">Download overview</b></div><div class="snapshot"><span>Read-only · Snapshot</span><time id="snapshot-time"></time></div></div>
<div class="heading"><div><h1 id="page-title">Downloads and reconciliation</h1><p class="subtitle">Daily remote and local file reconciliation since October 2026.</p></div><div class="actions"><button class="btn" id="snapshot-info">◷ Refresh information</button></div></div>
<div class="priority"><div><b>PRIORITY 01</b><strong>Complete November 1–7 backfills first</strong> .110 / .123 / .128 parallel download channels</div><span>Live copying continues on the first NIC</span></div>
<div id="download-view">
<section class="global-summary" id="global-summary" aria-label="All-time download summary"></section>
<section class="card" id="etl-overview" aria-label="Sequential MLE parsing progress"><div class="card-head"><div><h2>Legacy November 1 Parquet ETL · Reference only</h2><p>Process every hourly ZIP sequentially; errors are recorded separately. This panel refreshes independently every 3 seconds.</p></div><button class="btn" data-nav="parsing">View parsing details</button></div><div class="etl-overview-body"><div class="etl-state" id="etl-overview-state">Waiting for parser progress</div><div class="etl-stats" id="etl-overview-stats"></div><progress class="etl-progress" id="etl-overview-progress" max="1" value="0" aria-label="Fully processed ZIP count"></progress><div class="etl-current" id="etl-overview-current"></div></div></section>

<section class="card" id="remote-monthly" aria-label="Monthly remote file summary"><div class="card-head"><div><h2>Remote A / B · Monthly file summary</h2><p>Monthly totals since October; file counts before sizes; the current month uses the latest successful snapshot.</p></div></div><div class="table-scroll"><table><thead><tr><th>Month</th><th class="num">Remote A</th><th class="num">Remote B</th><th class="num">Deduplicated remote total</th><th class="num">Downloaded locally · Matched</th><th class="num">Pending · Includes mismatches</th><th class="num">Completion</th></tr></thead><tbody id="monthly-body"></tbody></table></div><div class="table-note"><span>Each source is counted by filename. Matching A/B filenames count once in deduplicated totals. Historical records no longer listed remotely remain in file details.</span><span id="monthly-updated"></span></div></section>

<div class="toolbar"><div class="segmented" id="range-tabs" aria-label="Calendar view"><button class="active" data-range="month">Month</button><button data-range="custom">Date range</button><button data-range="all">All dates</button><button data-range="week">P1 · Nov 1–7</button></div><div class="metric-date-control"><label for="metric-date">Metric date</label><select id="metric-date" aria-label="Date for the summary cards"></select><div class="scope" id="scope-text"></div></div></div>
<div class="calendar-controls" role="group" aria-label="Calendar date range">
<div class="calendar-field month-field"><label for="calendar-month">Month</label><div class="month-calendar"><button class="calendar-step" id="previous-month" aria-label="Previous month" title="Previous month">‹</button><input type="month" id="calendar-month" aria-label="Select a historical month"><button class="calendar-step" id="next-month" aria-label="Next month" title="Next month">›</button></div></div>
<div class="calendar-field"><label for="range-start">From</label><input type="date" id="range-start" aria-label="Start date" required></div>
<div class="calendar-field"><label for="range-end">To</label><input type="date" id="range-end" aria-label="End date" required></div>
<button class="btn primary" id="apply-calendar-range">Apply range</button><button class="btn" id="current-month">Current month</button><span id="calendar-message" class="calendar-message" role="status" aria-live="polite"></span>
</div>
<div class="live-status" id="live-status" role="status" aria-live="polite">Checking for updates…</div>
<div id="warnings"></div><div class="metrics" id="metrics"></div>
<section class="card" aria-label="Daily file distribution"><div class="card-head"><div><h2>Daily remote files and download progress</h2><p>A, B are remote storage locations; Full bars represent remote totals, Dark segments indicate downloaded files, Light segments indicate pending files</p></div><div class="head-tools"><div class="legend"><span>Storage: <b style="color:#4564e8">A</b> / <b style="color:#16a38e">B</b></span><span><i style="background:linear-gradient(90deg,#4564e8 50%,#16a38e 50%)"></i>Dark: Downloaded</span><span><i style="background:#e4e8ef"></i>Light gray: Incomplete</span></div><div class="mini-toggle" id="chart-mode"><button class="active" data-mode="count">Files</button><button data-mode="bytes">Size</button></div></div></div><div class="chart-wrap" id="chart"></div><div class="chart-bottom"><span><span style="color:#4564e8">●</span> A Storage <span style="color:#16a38e">●</span> B Storage Dark: Downloaded locally / Light gray: Incomplete · Select a date to view files</span><span id="overall-progress"></span></div><div id="local-monitor" style="border-top:1px solid #e6ebf2;margin-top:18px;padding-top:18px"><div class="card-head"><div><h2>Local /data/zip · Live monitoring</h2><p>A and B show files observed on each remote disk. Historical entries stay visible for reconciliation after the remote listing changes.</p></div></div><div class="live-status" id="local-monitor-status" role="status">Waiting for the first local observation…</div><div class="metrics" id="local-monitor-cards" style="grid-template-columns:repeat(auto-fit,minmax(170px,1fr))"></div><div style="padding:8px 0;color:#728098;font-size:12px"><span style="color:#687bd8">● Downloaded locally · Size matched</span> &nbsp; <span style="color:#96a2b6">● Not fully downloaded</span> &nbsp; One bar per disk · Label = downloaded / observed total · Conflicting remote sizes excluded from byte totals</div><div id="local-monitor-chart" style="display:flex;align-items:flex-end;gap:5px;height:190px;overflow-x:auto;padding:10px 0" aria-label="Local download completion against A and B historical remote totals"></div><div class="table-scroll"><table><thead><tr><th>Date</th><th class="num">Local files</th><th class="num">Local size</th><th class="num">Local copies · All versions</th><th class="num">Previously local · Now absent</th></tr></thead><tbody id="local-monitor-body"></tbody></table></div><div class="table-note"><span>Local file counts are deduplicated by filename; sizes use one observed version per filename. Local copies include all observed versions. Files archived to .123 are excluded from .122 totals. Metadata monitoring does not validate ZIP contents.</span></div><details style="padding:14px 0"><summary>Previously local files currently absent · Inspect before treating as deletion</summary><p id="local-monitor-migration" class="cell-sub"></p><div class="table-scroll"><table><thead><tr><th>Date</th><th>Filename</th><th class="num">Last observed size</th></tr></thead><tbody id="local-monitor-absent"></tbody></table></div><div class="table-note"><span id="local-monitor-page"></span><div><button class="btn" id="local-monitor-prev">Previous</button> <button class="btn" id="local-monitor-next">Next</button></div></div></details></div></section>

<section class="card" id="remote-hourly" aria-label="Hourly remote file reconciliation"><div class="card-head"><div><h2>Remote A / B · Daily hourly reconciliation</h2><p>Grouped by the hour in ZIP filenames, not actual remote write times; reconciliation covers all 24 hours.</p></div><select id="hourly-date" class="remote-day-select" aria-label="Date for hourly reconciliation"></select></div><div class="remote-head" id="hourly-summary"></div><div class="chart-wrap remote-hour-chart" id="hourly-chart"></div><div class="remote-note">Each hour shows A on the left and B on the right. Dark segments are local size matches; light segments are pending. Select a bar or hour to view all files in that interval. New files may still arrive for the current hour, A zero count does not confirm that no data was produced. </div><div class="table-scroll hourly-table"><table><thead><tr><th>File hour</th><th class="num">A · Current files</th><th class="num">A · Downloaded locally</th><th class="num">A · Pending</th><th class="num">B · Current files</th><th class="num">B · Downloaded locally</th><th class="num">B · Pending</th><th class="num">Deduplicated total</th><th class="num">Local matches · Deduplicated</th></tr></thead><tbody id="hourly-body"></tbody></table></div><div class="table-note"><span>Select the date independently, Today by default; Includes remote files listed in the latest successful snapshot. The previous data is retained if collection fails. </span><span id="hourly-updated"></span></div></section>
<div class="section-title" id="live-recovery-section"><h2>Live hourly ZIP recovery</h2><span id="live-recovery-note">Loading live task status…</span></div><div class="tasks" id="live-recovery-tasks"></div>
<div class="section-title" id="task-section"><h2>Historical backfill channels</h2><span>Rates are sampled over approximately 6 second sample · MB/s</span></div><div class="tasks" id="tasks"></div><div class="copy-strip" id="copy-strip"></div>
<section class="card" id="nas-copy"><div class="card-head"><div><h2>NAS Daily copy reconciliation</h2><p>Reconciles current NAS files against the same local relative paths. The live scan range is shown by default.</p></div><select id="nas-range" class="nas-range" aria-label="NAS Reconciliation date range"><option value="active">Last 3 days · Current tasks</option><option value="current">Use the selected date range</option><option value="all">All dates · Since October</option></select></div><div class="nas-live" id="nas-live"></div><div class="nas-summary" id="nas-summary"></div><div class="table-scroll"><table><thead><tr><th>NAS Directory date</th><th class="num">NAS Current files</th><th class="num">Stored locally · Size matched</th><th class="num">Missing locally</th><th class="num">Size mismatch</th><th class="num">Source / Read errors</th><th class="num">Total pending</th><th>Copy task scope</th></tr></thead><tbody id="nas-body"></tbody></table></div><div class="table-note"><span>Files are reconciled by NAS directory date and relative path. Stored files include size matches from copy and download channels. In-progress files remain missing until finalized.</span><span id="nas-updated"></span></div></section>
<section class="card" id="daily"><div class="card-head"><div><h2>Daily deduplicated reconciliation</h2><p>Downloaded and pending records are both retained; Local matches require the same filename and byte size</p></div></div><div class="table-scroll"><table><thead><tr><th>Date</th><th class="num">Remote A</th><th class="num">Remote B</th><th class="num">Remote deduplicated</th><th class="num">Local matches</th><th class="num">Not downloaded</th><th class="num">Size mismatch / Conflict</th><th class="num">Local-only extras</th><th class="num">File completion</th></tr></thead><tbody id="daily-body"></tbody></table></div><div class="table-note"><span>Counts represent files, Sizes appear below the counts; “Not downloaded” includes downloads that have not been finalized. </span><span id="daily-note"></span></div></section>
<section class="card" id="files"><div class="card-head"><div><h2>File details <span id="file-count" style="font-size:11px;font-weight:400;color:#8d9aad"></span></h2><p>Retains downloaded and pending files, version differences and records no longer listed remotely.</p></div></div><div class="filter-row"><label class="search"><input id="search" type="search" placeholder="Search filenames, factory or path…" aria-label="Search files"></label><select id="status-filter" aria-label="File status"><option value="all">All statuses</option><option value="downloaded_all">Present locally · All versions</option><option value="matched">Downloaded · Size matched</option><option value="missing">Not downloaded / Downloading</option><option value="mismatch">Local and remote sizes differ</option><option value="conflict">Remote version conflict</option><option value="local_only">Local only · Not listed remotely</option><option value="inactive">Historical record · Not currently listed</option></select><select id="date-filter" aria-label="Date"><option value="all">All dates</option></select><select id="hour-filter" aria-label="File hour"><option value="all">All hours</option></select><select id="source-filter" aria-label="Remote source"><option value="all">All sources</option><option value="A">Remote A</option><option value="B">Remote B</option><option value="both">A and B</option><option value="local">Local only / Historical</option></select><button class="clear" id="clear-filters">Reset</button></div><div class="table-scroll"><table><thead><tr><th>Filename / Date</th><th>Remote source</th><th class="num">Remote size</th><th class="num">Local size</th><th>Status</th><th>Parser / DB</th><th>View</th></tr></thead><tbody id="file-body"></tbody></table></div><div class="table-note"><span id="file-page-note"></span><div class="pagination"><button class="btn" id="prev">Previous</button><span id="page-number"></span><button class="btn" id="next">Next</button></div></div></section>
</div>
<section id="parsing-view" class="hidden"><div class="legacy-parquet-view" hidden><div style="display:flex;justify-content:space-between;gap:10px"><div><h2>Structured MLE workspace</h2><p>All November 1 ZIPs: recursive inventory → MLA decoding → structured output → full round-trip validation → publication.</p></div><span class="tag" id="etl-badge">Waiting for status</span></div><span id="parse-downloaded" hidden></span><div class="etl-state" id="etl-detail-state"></div><div class="etl-stats" id="etl-detail-stats"></div><progress class="etl-progress" id="etl-detail-progress" max="1" value="0" aria-label="Fully processed ZIP count"></progress><div class="etl-current" id="etl-detail-current"></div><div class="etl-profile" id="etl-profile"></div><div class="table-scroll"><table><thead><tr><th>Hourly ZIP</th><th>Status</th><th class="num">MLE References</th><th class="num">Validated</th><th class="num">Failed</th></tr></thead><tbody id="etl-packages"></tbody></table></div><div class="table-note"><span id="etl-page-note" role="status" aria-live="polite"></span><div class="pagination"><button class="btn" id="etl-page-first">First</button><button class="btn" id="etl-page-prev">Previous</button><span id="etl-page-number"></span><button class="btn" id="etl-page-next">Next</button><button class="btn" id="etl-page-last">Last</button></div></div><div class="etl-current" id="etl-backend"></div><div class="etl-current" id="etl-version"></div><p class="etl-current">MLE content deduplication only reduces repeated decoding. Each ZIP, nested member path and duplicate-member ordinal retains its source link. ZIPs without MLE are labeled No MLE. Decode failures and partial results are not counted as complete. Structured facts use local Parquet; original ZIPs are retained. Production MySQL / ClickHouse ingestion is not connected.</p><section style="margin-top:20px" id="etl-report"><h3 style="font-size:14px">Structured result summary</h3><div id="etl-report-body" class="etl-current"></div></section><details style="margin-top:14px"><summary>Errors and validation</summary><div class="etl-errors" id="etl-errors"></div><p class="etl-current">Validation reads every ZIP member and checks CRC, decodes each MLE, then reads back every field, type and array position from Parquet and compares canonical JSON hashes. This verifies preservation of the decoded output, not the completeness of the original test records.</p></details></div></section>
<section id="structured-view" class="hidden">
<section class="card"><div class="card-head"><div><h2>Published MLE · TeslaProduct</h2></div><button class="btn" id="structured-refresh">Refresh data</button></div><div class="etl-overview-body"><p class="etl-state" id="structured-state" role="status">Waiting for a query</p></div><div class="table-scroll"><table><thead><tr><th>Source ZIP / MLE</th><th class="num">Runs</th><th class="num">Actual test items</th><th class="num">Columnar size</th><th>View</th></tr></thead><tbody id="structured-files-body"></tbody></table></div><div class="table-note"><span id="structured-files-note"></span><div class="pagination"><button class="btn" id="structured-files-first">First</button><button class="btn" id="structured-files-prev">Previous</button><span id="structured-files-page"></span><button class="btn" id="structured-files-next">Next</button><button class="btn" id="structured-files-last">Last</button></div></div></section>
<section class="card"><div class="card-head"><div><h2>Actual test items in the MLE</h2><p id="structured-selected">Select a file above to view its runs and tests</p></div></div><div class="etl-overview-body"><p id="structured-query-state" class="etl-state" role="status"></p><p id="structured-runs" class="etl-current"></p><details open><summary>Run results · decoded MLE</summary><pre id="structured-run-results" class="structured-json"></pre></details><details><summary>Source lineage</summary><pre id="structured-trace" class="structured-json"></pre></details></div><div class="table-scroll"><table><thead><tr><th>Document / Run position</th><th>Test sequence</th><th>Test item</th><th>GPU</th><th>Raw result code</th><th>Result text</th><th class="num">Duration · μs</th></tr></thead><tbody id="structured-tests-body"></tbody></table></div><div class="table-note"><span id="structured-tests-note"></span><div class="pagination"><button class="btn" id="structured-tests-first">First</button><button class="btn" id="structured-tests-prev">Previous</button><span id="structured-tests-page"></span><button class="btn" id="structured-tests-next">Next</button><button class="btn" id="structured-tests-last">Last</button></div></div><div class="etl-overview-body"><details open><summary>Test record · Preview</summary><pre id="structured-json-preview" class="structured-json"></pre></details></div></section>
<section class="card" id="database-catalog"><div class="card-head"><h2>Database tables</h2><span class="tag">/data/Database</span></div><div class="database-catalog"><p id="database-catalog-state" role="status">Loading table statistics…</p><div class="table-scroll"><table><thead><tr><th>Table</th><th>Physical rows</th><th>Disk size</th><th>Active parts</th></tr></thead><tbody id="database-catalog-body"></tbody></table></div><div class="table-note"><span>10 tables per page</span><div class="pagination"><button class="btn" data-db-page="prev">Previous</button><span id="database-catalog-page"></span><button class="btn" data-db-page="next">Next</button></div></div></div></section>
</section>

<footer class="foot"><details><summary>Definitions and snapshot notes</summary><div id="methodology"></div></details><div class="version">TeslaProduct / Data Operations<br>Standalone HTML · No external dependencies</div></footer>
</main>
<dialog id="detail"><div class="dialog-head"><h3 id="detail-title">File details</h3><button class="btn" id="close-detail" aria-label="Close details">Close</button></div><div class="dialog-body" id="detail-body"></div></dialog>
<div id="tooltip" class="tooltip hidden" role="tooltip"></div><div id="toast" class="toast hidden" role="status" aria-live="polite"></div>
<script id="dashboard-data" type="application/json">__DASHBOARD_DATA__</script>
<script>
'use strict';
let DATA=JSON.parse(document.getElementById('dashboard-data').textContent);
const $=id=>document.getElementById(id),esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num=n=>Number(n||0).toLocaleString('en-US'),sum=(a,fn)=>a.reduce((n,x)=>n+fn(x),0);
const bytes=(n,d=2)=>n===null||n===undefined?'—':n>=1e12?(n/1e12).toFixed(d)+' TB':n>=1e9?(n/1e9).toFixed(d)+' GB':n>=1e6?(n/1e6).toFixed(d)+' MB':n>=1e3?(n/1e3).toFixed(d)+' KB':num(n)+' B';
const expected=f=>[...new Set(f[3].concat(f[4]))],canonical=f=>expected(f).length===1?expected(f)[0]:0;
const localSize=f=>f[2]==='matched'?f[5].find(p=>p[1]===canonical(f))[1]:(f[5].length?f[5][0][1]:null);
const labels={matched:'Downloaded · Size matched',missing:'Not downloaded / Downloading',mismatch:'Size mismatch',conflict:'Remote size conflict',local_only:'Local only',inactive:'Historical record · Not listed'};
let range='month',selectedMonth=DATA.end_date.slice(0,7),customStart='',customEnd='',rangeStart='',rangeEnd='',calendarDirty=false,mode='count',metricDay='all',page=1,filtered=[],scopeFiles=[],scopeDays=[],toastTimer,liveBusy=false;
const perPage=30;

let localMonitorData=null,localMonitorBusy=false,localMonitorPage=1;
let parsingCompletenessData=null,parsingCompletenessPage=1;
const parsingSection=document.createElement('section');
parsingSection.className='card';parsingSection.id='parsing-completeness';
parsingSection.setAttribute('aria-label','Local ZIP parsing reconciliation');
parsingSection.innerHTML=`<div class="card-head"><h2>Local ZIP parsing &amp; database completion</h2><a class="btn" href="#parsing">Processing details</a></div>
<div class="parse-completion-body"><div class="live-status" id="parse-completion-status" role="status" aria-live="polite">Checking progress…</div>
<div class="parse-completion-metrics" id="parse-completion-metrics"></div>
<div class="parse-completion-legend"><span><i style="background:#c1ddd7"></i>No MLE</span><span><i style="background:#168c7b"></i>Parsed</span><span><i style="background:#e1e6ee"></i>Remaining</span></div>
<div id="parse-completion-chart" class="parse-completion-chart" aria-label="Daily parsing completion for locally downloaded ZIPs"></div>
<div class="table-scroll"><table><thead><tr><th>Date</th><th class="num">Local ZIPs</th><th class="num">Inventoried ZIPs</th><th class="num">Inventoried MLE · Parsed</th><th class="num">Inventoried MLE · Fully in DB</th><th class="num">ZIPs fully in DB</th><th class="num">No MLE</th><th class="num">Awaiting inventory</th></tr></thead><tbody id="parse-completion-body"></tbody></table></div>
<div class="table-note"><span id="parse-completion-page"></span><div class="pagination"><button class="btn" id="parse-completion-prev">Previous</button><button class="btn" id="parse-completion-next">Next</button></div></div></div>`;
$('local-monitor').closest('section').after(parsingSection);
const parsingStyle=document.createElement('style');parsingStyle.textContent=`
#parsing-completeness>.card-head{flex-wrap:wrap;align-items:flex-start;gap:10px}#parsing-completeness h2{line-height:1.5}.parse-completion-body{padding:8px 23px 18px}.parse-completion-metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:14px;margin:16px 0 20px}.parse-completion-metric{border:1px solid #e6ebf2;border-radius:9px;padding:15px;min-width:0;display:flex;flex-direction:column;gap:7px}.parse-completion-metric>span{font-size:12px;color:#728098;line-height:1.5;min-height:18px}.parse-completion-metric strong{display:block;font-size:28px;line-height:1.35;font-weight:650;color:#273d61;font-variant-numeric:tabular-nums}.parse-completion-metric small{display:block;color:#728098;font-size:11px;line-height:1.6;min-height:35px;overflow-wrap:anywhere}.parse-completion-metric progress{display:block;width:100%;height:7px;margin-top:auto;accent-color:#168c7b}.parse-completion-legend{display:flex;gap:10px 18px;flex-wrap:wrap;font-size:11px;line-height:1.7;color:#728098}.parse-completion-legend span{white-space:nowrap}.parse-completion-legend i{display:inline-block;width:8px;height:8px;border-radius:2px;margin-right:5px}.parse-completion-chart{display:flex;gap:12px;align-items:flex-end;overflow-x:auto;padding:20px 0 16px;min-height:220px}.parse-completion-day{min-width:78px;flex:1;text-align:center}.parse-completion-bar{border:0;background:transparent;padding:0;width:100%;display:flex;flex-direction:column;align-items:center;gap:6px;font-size:11px;color:#728098}.parse-completion-bar:hover{background:transparent}.parse-completion-stack{height:130px;width:30px;display:flex;flex-direction:column-reverse}.parse-completion-segment{width:100%;flex-shrink:0}.parse-completion-label{display:flex;align-items:center;justify-content:center;min-height:34px;max-width:100%;font-size:11px;line-height:1.5;white-space:normal;overflow-wrap:anywhere}.parse-completion-date{display:block;margin-top:9px;font-size:11px;color:#728098}.parse-completion-body .table-scroll{max-height:440px}.parse-completion-body table{min-width:850px}.parse-completion-body th{white-space:normal;line-height:1.6;min-width:90px;position:sticky;top:0;z-index:1}.parse-completion-body td{line-height:1.7}.parse-completion-body td:first-child{white-space:nowrap}@media(max-width:620px){.parse-completion-body{padding:8px 12px 15px}.parse-completion-metrics{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.parse-completion-metric{padding:12px}.parse-completion-metric strong{font-size:24px}.parse-completion-metric>span{font-size:11px}}
`;document.head.append(parsingStyle);
function parsingFileState(file){
 const matches=file[5].filter(([,size])=>size===localSize(file)).map(([path,size])=>{
  const p=fileParserProgress&&fileParserProgress.files[path];
  return p&&p.bytes===size?p:null;
 }).filter(Boolean).sort((a,b)=>(b.loaded||0)-(a.loaded||0)||(b.parsed||0)-(a.parsed||0)||(b.state==='inventoried')-(a.state==='inventoried'));
 const p=matches[0];
 if(!p||p.state!=='inventoried'||!Number.isInteger(p.total)||p.total<0)return {category:'pending',progress:null};
 if(p.total===0)return {category:'noMle',progress:p};
 const complete=p.registered===p.total&&p.parsed===p.total&&p.loaded===p.total;
 return {category:complete?'complete':p.parsed===p.total?'decoded':p.parsed>0?'partial':'pending',progress:p};
}
function newParsingTotals(){return {files:0,bytes:0,inventoried:0,knownMle:0,parsedMle:0,loadedMle:0,reviewMle:0,complete:0,decoded:0,partial:0,noMle:0,pending:0,completeBytes:0,decodedBytes:0,partialBytes:0,noMleBytes:0,pendingBytes:0};}
function addParsingFile(t,file,state){
 const size=localSize(file)||0,p=state.progress,category=state.category;
 t.files++;t.bytes+=size;t[category]++;t[category+'Bytes']+=size;
 if(p){t.inventoried++;t.knownMle+=p.total;t.parsedMle+=Math.min(p.total,p.parsed||0);t.loadedMle+=Math.min(p.total,p.loaded||0);t.reviewMle+=p.review||0;}
}
function parsingChartTotals(t){return {...t,parsed:t.complete+t.decoded,remaining:t.partial+t.pending,parsedBytes:t.completeBytes+t.decodedBytes,remainingBytes:t.partialBytes+t.pendingBytes};}
function renderParsingCompleteness(){
 const days=new Map();
 const totals=newParsingTotals();
 const localAvailable=Array.isArray(localMonitorData?.zipFiles);
 for(const [name,date,paths] of localMonitorData?.zipFiles||[]){
  if(date<rangeStart||date>rangeEnd||!paths.length)continue;
  const file=[name,date,'local_only',[],[],paths,[]];
  const day=days.get(date)||{day:date,total:newParsingTotals()};
  days.set(file[1],day);
  const state=parsingFileState(file);
  addParsingFile(totals,file,state);addParsingFile(day.total,file,state);
 }
 const rows=[...days.values()].sort((a,b)=>a.day.localeCompare(b.day));
 const available=localAvailable&&Boolean(fileParserProgress),stamp=fileParserProgress&&fileParserProgress.checkedAt;
 const rangeKey=rangeStart+'/'+rangeEnd;
 if(parsingCompletenessData?.rangeKey!==rangeKey)parsingCompletenessPage=1;
 parsingCompletenessData={checkedAt:stamp||null,localCheckedAt:localMonitorData?.checkedAt||null,root:localMonitorData?.root||'/data/zip',available,totals,days:rows,rangeKey};
 const localDelayed=Boolean(localMonitorData?.error)||Date.now()-Date.parse(localMonitorData?.checkedAt)>90000;
 const status=$('parse-completion-status');status.classList.toggle('stale',fileParserProgress===false||localDelayed);
 const time=s=>s?s.replace('T',' ').slice(0,19):'—';
 status.textContent='/data/zip · '+rangeStart+' – '+rangeEnd+' · Local '+time(localMonitorData?.checkedAt)+' · Parser '+time(stamp)+(!localAvailable?' · Local inventory loading':localDelayed?' · Local scan delayed':'');
 const percent=(done,total)=>total?(done/total*100).toFixed(1)+'%':'—';
 const cards=[['Downloaded ZIPs',totals.files,null,null],['Inventoried ZIPs',totals.inventoried,totals.files,'ZIPs'],['Parsed MLE',totals.parsedMle,totals.knownMle,'inventoried MLE'],['MLE fully in database',totals.loadedMle,totals.knownMle,'inventoried MLE']];
 $('parse-completion-metrics').innerHTML=cards.map(([label,done,total,unit])=>'<div class="parse-completion-metric"><span>'+label+'</span><strong>'+(!localAvailable||unit&&!available?'—':num(done))+'</strong><small>'+(total===null?localAvailable?bytes(totals.bytes):'Local inventory loading':!available?'Waiting for progress':'of '+num(total)+' '+unit+'<br>'+percent(done,total))+'</small>'+(total===null?'':'<progress max="'+Math.max(1,total)+'" value="'+done+'" aria-label="'+label+'"></progress>')+'</div>').join('');
 const useBytes=mode==='bytes';
 const peak=Math.max(1,...rows.map(day=>day.total[useBytes?'bytes':'files']));
 const categories=[['noMle','#c1ddd7'],['parsed','#168c7b'],['remaining','#e1e6ee']];
 $('parse-completion-chart').innerHTML=rows.map(day=>{
  const t=parsingChartTotals(day.total);
  const title=[day.day+' · Local /data/zip','Downloaded ZIPs '+num(t.files)+' · '+bytes(t.bytes),...categories.map(([category])=>(category==='noMle'?'No MLE':category==='parsed'?'Parsed':'Remaining')+' '+num(t[category])+' ZIPs · '+bytes(t[category+'Bytes']))].join('\n');
  return '<div class="parse-completion-day"><button class="parse-completion-bar" data-day="'+day.day+'" data-total="'+t.files+'" data-parsed="'+t.parsed+'" data-no-mle="'+t.noMle+'" data-remaining="'+t.remaining+'" title="'+esc(title)+'"><span class="parse-completion-label">'+(useBytes?bytes(t.parsedBytes):num(t.parsed))+' / '+(useBytes?bytes(t.bytes):num(t.files))+'</span><span class="parse-completion-stack">'+categories.map(([category,color])=>'<span class="parse-completion-segment" data-state="'+category+'" data-count="'+t[category]+'" style="height:'+((useBytes?t[category+'Bytes']:t[category])/peak*130)+'px;background:'+color+'"></span>').join('')+'</span></button><span class="parse-completion-date">'+day.day.slice(5)+'</span></div>';
 }).join('')||'<div class="empty-row">'+(localAvailable?'No downloaded ZIPs in this range':'Loading local ZIP inventory…')+'</div>';
 const mleCell=(done,total)=>available?num(done)+' / '+num(total):'—';
 function row(day,t){return '<tr><td>'+esc(day)+'</td><td class="num">'+num(t.files)+'</td><td class="num">'+num(t.inventoried)+'</td><td class="num">'+mleCell(t.parsedMle,t.knownMle)+'</td><td class="num">'+mleCell(t.loadedMle,t.knownMle)+'</td><td class="num">'+num(t.complete)+'</td><td class="num">'+num(t.noMle)+'</td><td class="num">'+num(t.files-t.inventoried)+'</td></tr>';}
 const pages=Math.max(1,Math.ceil(rows.length/10));parsingCompletenessPage=Math.max(1,Math.min(pages,parsingCompletenessPage));
 const start=(parsingCompletenessPage-1)*10;
 $('parse-completion-body').innerHTML=rows.slice(start,start+10).map(day=>row(day.day,day.total)).join('')+(rows.length?row('Selected range total',totals):'<tr><td colspan="8">No local ZIPs in this range</td></tr>');
 $('parse-completion-page').textContent=num(rows.length)+' dates · '+parsingCompletenessPage+' / '+pages;
 $('parse-completion-prev').disabled=parsingCompletenessPage===1;$('parse-completion-next').disabled=parsingCompletenessPage===pages;
}
$('parse-completion-prev').addEventListener('click',()=>{parsingCompletenessPage--;renderParsingCompleteness();});
$('parse-completion-next').addEventListener('click',()=>{parsingCompletenessPage++;renderParsingCompleteness();});
$('parse-completion-chart').addEventListener('click',event=>{const bar=event.target.closest('[data-day]');if(!bar)return;$('source-filter').value='all';openDay(bar.dataset.day);});
function renderLocalSourceChart(rows){
 const chart=$('local-monitor-chart'),sources=['A','B'],useBytes=mode==='bytes';
 if(!rows.length){chart.innerHTML='';return;}
 if(!rows.some(d=>d.sourceReconciliation)){
  chart.textContent='Waiting for the first A/B reconciliation…';return;
 }
 const peak=Math.max(1,...rows.flatMap(d=>sources.map(source=>d.sourceReconciliation?.[source]?.[useBytes?'totalBytes':'totalFiles']||0)));
 chart.innerHTML=rows.map(d=>{
  const reconciliation=d.sourceReconciliation||{};
  const hover=[d.day];
  for(const [source,label] of [['A','Remote A'],['B','Remote B'],['combined','A + B (deduplicated)']]){
   const totals=reconciliation[source];
   if(!totals)continue;
   const {totalFiles,totalBytes,matchedFiles,matchedBytes,unlistedFiles,unlistedMatchedFiles,conflicts}=totals;
   hover.push(label+' · Total '+num(totalFiles)+' files / '+bytes(totalBytes)+' · Downloaded '+num(matchedFiles)+' / '+bytes(matchedBytes)+' · Pending '+num(totalFiles-matchedFiles)+' / '+bytes(totalBytes-matchedBytes));
   if(unlistedFiles)hover.push('  No longer listed · '+num(unlistedFiles)+' files ('+num(unlistedMatchedFiles)+' still matched locally)');
   if(conflicts)hover.push('  '+num(conflicts)+' size conflicts excluded from byte totals');
  }
  const bars=sources.map(source=>{
   const {totalFiles=0,totalBytes=0,matchedFiles=0,matchedBytes=0,unlistedFiles=0}=reconciliation[source]||{};
   const pending=totalFiles-matchedFiles,pendingBytes=totalBytes-matchedBytes;
   const doneHeight=(useBytes?matchedBytes:matchedFiles)/peak*110,pendingHeight=(useBytes?pendingBytes:pending)/peak*110;
   return '<div class="local-progress-column" data-day="'+d.day+'" data-source="'+source+'" data-total="'+totalFiles+'" data-bytes="'+totalBytes+'" data-done="'+matchedFiles+'" data-pending="'+pending+'" data-unlisted="'+unlistedFiles+'" style="min-width:37px;display:flex;flex-direction:column;align-items:center"><span style="height:15px;font-size:9px;color:#728098;white-space:nowrap">'+(useBytes?'':num(matchedFiles)+'/'+num(totalFiles))+'</span><div style="height:112px;display:flex;flex-direction:column-reverse;width:24px"><div class="local-downloaded-segment" data-count="'+matchedFiles+'" data-bytes="'+matchedBytes+'" style="width:100%;height:'+doneHeight+'px;background:#687bd8;flex-shrink:0"></div><div class="local-pending-segment" data-count="'+pending+'" data-bytes="'+pendingBytes+'" style="width:100%;height:'+pendingHeight+'px;background:#dce2ec;flex-shrink:0;border-radius:3px 3px 0 0"></div></div><span style="font-size:10px;color:#728098">'+source+'</span></div>';
  }).join('');
  return '<div title="'+esc(hover.join('\n'))+'" style="min-width:82px;flex:1;text-align:center"><div style="display:flex;justify-content:center;gap:4px">'+bars+'</div><span style="font-size:10px;color:#728098">'+d.day.slice(5)+'</span></div>';
 }).join('');
}
function renderLocalMonitor(){
 renderParsingCompleteness();
 const data=localMonitorData;if(!data)return;
 const rows=(data.days||[]).filter(d=>d.day>=rangeStart&&d.day<=rangeEnd);
 const keys=['localFiles','localBytes','localCopies','remoteA','remoteB','remoteUnique','matched','pending','mismatch','conflict','retained','absent','remoteABytes','remoteBBytes','remoteBytes','matchedBytes','pendingBytes','localUnlisted','localUnlistedBytes','localReview','localReviewBytes'];
 const all=Object.fromEntries(keys.map(k=>[k,rows.reduce((n,d)=>n+(d[k]||0),0)]));
 const localAge=(Date.now()-Date.parse(data.checkedAt))/1000,remoteAge=(Date.now()-Date.parse(data.remoteSnapshotAt))/1000;
 const delayed=Boolean(data.error)||!Number.isFinite(localAge)||localAge>90;
 const remoteDelayed=!Number.isFinite(remoteAge)||remoteAge>180;
 const time=s=>s?s.replace('T',' ').slice(0,19):'Not available';
 const status=$('local-monitor-status');status.classList.toggle('stale',delayed||remoteDelayed);
 status.textContent=(delayed?'Local scan delayed':'Local scan active')+' · Local '+time(data.checkedAt)+' · Remote '+time(data.remoteSnapshotAt)+(remoteDelayed?' · Remote delayed':'')+(data.error?' · '+data.error:'');
 const disk=data.disk||{};
 const cards=[['Local ZIP files',num(all.localFiles)+' files',bytes(all.localBytes)],['Local ZIP size',bytes(all.localBytes),num(all.localCopies)+' copies'],['Previously local · Now absent',num(all.absent)+' files',''],['Data disk available',bytes(disk.free),bytes(disk.used)+' used / '+bytes(disk.total)+' total']];
 $('local-monitor-cards').innerHTML=cards.map(c=>'<div class="metric"><div class="metric-top">'+c[0]+'</div><div style="font-size:24px;font-weight:700;padding:8px 0">'+c[1]+'</div><div class="metric-foot">'+c[2]+'</div></div>').join('');
 renderLocalSourceChart(rows);
 function row(d,label){return '<tr><td>'+esc(label||d.day)+'</td><td class="num"><strong>'+num(d.localFiles)+'</strong></td><td class="num">'+bytes(d.localBytes)+'</td><td class="num">'+num(d.localCopies)+'</td><td class="num">'+num(d.absent)+'</td></tr>';}
 $('local-monitor-body').innerHTML=rows.map(d=>row(d)).join('')+(rows.length?row(all,'Selected range total'):'<tr><td colspan="5">No observed files in this range.</td></tr>');
 const absent=(data.absentFiles||[]).filter(f=>f.day>=rangeStart&&f.day<=rangeEnd),pages=Math.max(1,Math.ceil(absent.length/10));
 localMonitorPage=Math.min(localMonitorPage,pages);const offset=(localMonitorPage-1)*10;
 $('local-monitor-absent').innerHTML=absent.slice(offset,offset+10).map(f=>'<tr><td>'+esc(f.day)+'</td><td>'+esc(f.name)+'</td><td class="num">'+f.lastObservedSizes.map(n=>bytes(n)).join(' / ')+'</td></tr>').join('')||'<tr><td colspan="3">No previously observed local files are absent in this range.</td></tr>';
 $('local-monitor-page').textContent=num(absent.length)+' records · '+localMonitorPage+' / '+pages;
 $('local-monitor-prev').disabled=localMonitorPage<=1;$('local-monitor-next').disabled=localMonitorPage>=pages;
 const migration=data.migration||{};
 $('local-monitor-migration').textContent='Local presence covers .122 only; .123 archives are not counted as files on .122. Absence does not establish deletion.'+(migration.state?' October archive task: '+migration.state+' → .123 '+(migration.target||migration.targetRoot||'')+'.':'');
}
async function pollLocalMonitor(){
 if(localMonitorBusy||document.hidden||!/^https?:$/.test(location.protocol))return;
 localMonitorBusy=true;const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),10000);
 try{const response=await fetch('/api/local-monitor',{cache:'no-store',signal:controller.signal});if(!response.ok)throw new Error('Local monitor unavailable');localMonitorData=await response.json();renderLocalMonitor();}
 catch(error){$('local-monitor-status').classList.add('stale');$('local-monitor-status').textContent='Local monitor connection delayed · Retaining the previous observation';}
 finally{clearTimeout(timer);localMonitorBusy=false;}
}
$('local-monitor-prev').addEventListener('click',()=>{localMonitorPage=Math.max(1,localMonitorPage-1);renderLocalMonitor();});
$('local-monitor-next').addEventListener('click',()=>{localMonitorPage++;renderLocalMonitor();});
pollLocalMonitor();if(/^https?:$/.test(location.protocol))setInterval(pollLocalMonitor,15000);

function monthBounds(month){const [year,number]=month.split('-').map(Number);return [month+'-01',new Date(Date.UTC(year,number,0)).toISOString().slice(0,10)];}
function refreshRangeBounds(){let bounds;if(range==='all')bounds=[DATA.start_date,DATA.end_date];else if(range==='week')bounds=['2026-11-01','2026-11-07'];else if(range==='custom')bounds=[customStart,customEnd];else bounds=monthBounds(selectedMonth);rangeStart=bounds[0]<DATA.start_date?DATA.start_date:bounds[0];rangeEnd=bounds[1]>DATA.end_date?DATA.end_date:bounds[1];}
function inRange(f){return f[1]>=rangeStart&&f[1]<=rangeEnd;}
function calendarMessage(message,error=false){$('calendar-message').textContent=message;$('calendar-message').classList.toggle('error',error);}
function syncCalendarControls(preserveDraft=false){const firstMonth=DATA.start_date.slice(0,7),lastMonth=DATA.end_date.slice(0,7);$('calendar-month').min=firstMonth;$('calendar-month').max=lastMonth;$('calendar-month').value=selectedMonth;$('previous-month').disabled=selectedMonth<=firstMonth;$('next-month').disabled=selectedMonth>=lastMonth;for(const id of ['range-start','range-end']){$(id).min=DATA.start_date;$(id).max=DATA.end_date;}if(!preserveDraft||!calendarDirty){$('range-start').value=rangeStart;$('range-end').value=rangeEnd;calendarMessage(`Showing ${rangeStart} — ${rangeEnd} · Data available ${DATA.start_date} — ${DATA.end_date}`);}}
function selectCalendarMonth(month){if(!/^\d{4}-(0[1-9]|1[0-2])$/.test(month)||month<DATA.start_date.slice(0,7)||month>DATA.end_date.slice(0,7)){calendarMessage('Choose a month within the available history.',true);return;}selectedMonth=month;setRange('month');}
function shiftCalendarMonth(step){const day=new Date(selectedMonth+'-01T00:00:00Z');day.setUTCMonth(day.getUTCMonth()+step);selectCalendarMonth(day.toISOString().slice(0,7));}
function validCalendarDay(day){if(!/^\d{4}-\d{2}-\d{2}$/.test(day))return false;const date=new Date(day+'T00:00:00Z');return Number.isFinite(date.getTime())&&date.toISOString().slice(0,10)===day;}
function applyCalendarRange(){const start=$('range-start').value,end=$('range-end').value;if(!validCalendarDay(start)||!validCalendarDay(end)){calendarMessage('Choose both a start date and an end date.',true);return;}if(start>end){calendarMessage('Start date must be on or before end date.',true);return;}if(start<DATA.start_date||end>DATA.end_date){calendarMessage(`Choose dates between ${DATA.start_date} and ${DATA.end_date}.`,true);return;}customStart=start;customEnd=end;selectedMonth=start.slice(0,7);setRange('custom');}
function freshDay(day){return {day,a:0,b:0,ab:0,bb:0,a_done:0,a_done_bytes:0,b_done:0,b_done_bytes:0,overlap:0,overlapb:0,remote:0,remoteb:0,matched:0,matchedb:0,missing:0,missingb:0,mismatch:0,mismatchb:0,conflict:0,local_only:0,local_onlyb:0,inactive:0};}
function aggregate(files,includeEmpty=true){const out=new Map();if(includeEmpty){let p=new Date(DATA.start_date+'T00:00:00Z'),end=new Date(DATA.end_date+'T00:00:00Z');while(p<=end){let day=p.toISOString().slice(0,10);if(inRange(['',day]))out.set(day,freshDay(day));p.setUTCDate(p.getUTCDate()+1);}}
for(const f of files){if(!out.has(f[1]))out.set(f[1],freshDay(f[1]));const d=out.get(f[1]);if(f[3].length){d.a++;d.ab+=f[3][0];if(f[3].length===1&&f[5].some(p=>p[1]===f[3][0])){d.a_done++;d.a_done_bytes+=f[3][0];}}if(f[4].length){d.b++;d.bb+=f[4][0];if(f[4].length===1&&f[5].some(p=>p[1]===f[4][0])){d.b_done++;d.b_done_bytes+=f[4][0];}}if(f[3].length&&f[4].length){d.overlap++;d.overlapb+=f[4][0];}if(f[3].length||f[4].length){d.remote++;d.remoteb+=canonical(f);}d[f[2]]++;if(f[2]==='matched')d.matchedb+=canonical(f);if(f[2]==='missing')d.missingb+=canonical(f);if(f[2]==='mismatch')d.mismatchb+=canonical(f);if(f[2]==='local_only')d.local_onlyb+=localSize(f)||0;}
return [...out.values()].sort((a,b)=>a.day.localeCompare(b.day));}
function total(days){return days.reduce((a,d)=>{for(const k in d)if(k!=='day')a[k]+=d[k];return a;},freshDay('Total'));}
function ratio(n,d){return d?Math.min(100,n/d*100):0;}
function toast(s){$('toast').textContent=s;$('toast').classList.remove('hidden');clearTimeout(toastTimer);toastTimer=setTimeout(()=>$('toast').classList.add('hidden'),5000);}
function setRange(v){if(v==='oct'||v==='nov'){selectedMonth=v==='oct'?'2026-10':'2026-11';v='month';}if(v==='custom'&&(!customStart||!customEnd)){customStart=rangeStart;customEnd=rangeEnd;}if(v==='week')selectedMonth='2026-11';range=v;calendarDirty=false;refreshRangeBounds();syncCalendarControls();page=1;$('date-filter').value='all';$('tooltip').classList.add('hidden');document.querySelectorAll('[data-range]').forEach(b=>b.classList.toggle('active',b.dataset.range===v));scopeFiles=DATA.files.filter(inRange);scopeDays=aggregate(scopeFiles);populateMetricDates();renderMetrics();renderChart();renderDaily();populateDates();renderFiles();renderNas();}
function populateMetricDates(){if(metricDay!=='all'&&!scopeDays.some(d=>d.day===metricDay))metricDay=scopeDays[0]?.day||'all';$('metric-date').innerHTML='<option value="all">Selected range total</option>'+scopeDays.map(d=>`<option value="${d.day}">${d.day}</option>`).join('');$('metric-date').value=metricDay;}
function renderGlobalSummary(){const d=total(aggregate(DATA.files,false)),remaining=d.missing+d.mismatch+d.conflict,remainingBytes=d.missingb+d.mismatchb,localCount=DATA.files.filter(f=>f[5].length).length,pct=ratio(d.matched,d.remote);$('global-summary').innerHTML=`<div class="global-head"><h2>All-time file summary</h2><span>${DATA.start_date} — ${DATA.end_date} · All dates, Unaffected by the daily filter</span></div><div class="global-columns"><div class="global-column"><div class="global-label">Currently listed remotely · Deduplicated total</div><div class="global-count"><span id="global-remote-count" data-count="${d.remote}">${num(d.remote)}</span><small>files</small></div><div class="global-size">${bytes(d.remoteb)} · A ${num(d.a)} / B ${num(d.b)}</div></div><div class="global-column"><div class="global-label">Downloaded · Matches the current remote version</div><div class="global-count"><span id="global-completed-count" data-count="${d.matched}">${num(d.matched)}</span><small>files</small></div><div class="global-size">${bytes(d.matchedb)} · Filename and byte size match</div></div><div class="global-column"><div class="global-label">Remaining · Including size mismatches</div><div class="global-count"><span id="global-remaining-count" data-count="${remaining}">${num(remaining)}</span><small>files</small></div><div class="global-size">${bytes(remainingBytes)} · Missing ${num(d.missing)} / Mismatch ${num(d.mismatch)}${d.conflict?' / Conflict '+num(d.conflict):''}</div></div></div><div class="global-foot"><span>Local storage retains ${num(localCount)} files (Deduplicated by filename); Including ${num(d.local_only)} files not currently listed remotely, ${num(d.mismatch)} size mismatches still pending. ${d.conflict?'Sizes of conflicting remote files need verification. ':''}</span><span class="progress-pill">All-time file completion ${pct.toFixed(1)}%</span></div>`;}
function renderMetrics(){const d=metricDay==='all'?total(scopeDays):(scopeDays.find(d=>d.day===metricDay)||total(scopeDays)),p=ratio(d.matched,d.remote);const cards=[['Deduplicated remote total',d.remote,bytes(d.remoteb),`A ${num(d.a)} / B ${num(d.b)}`,'▤'],['Downloaded locally · Matched',d.matched,bytes(d.matchedb),`File completion ${p.toFixed(1)}%`,'✓'],['Not downloaded',d.missing,bytes(d.missingb),'Including active downloads, Counted as complete once finalized','↓'],['Versions to review',d.mismatch+d.conflict,bytes(d.mismatchb),`Size mismatch ${num(d.mismatch)} / Remote conflicts ${num(d.conflict)}`,'≠']];$('metrics').innerHTML=cards.map(c=>`<div class="metric"><div class="metric-top">${c[0]}<span class="metric-icon">${c[4]}</span></div><div class="metric-date-badge">${metricDay==='all'?'Selected range total':metricDay}</div><div class="metric-value">${num(c[1])}<small>files</small></div><div class="metric-foot"><strong>${c[2]}</strong> · ${c[3]}</div></div>`).join('');$('scope-text').textContent=scopeDays.length?`${scopeDays[0].day} — ${scopeDays.at(-1).day} · ${scopeDays.length} days`:'No data';}

let hourlyDay=DATA.end_date;
function hourOf(f){
 const date=f[1].replace(/-/g,''),stamps=[...f[0].matchAll(/_(20\d{8})(?=_|\.zip)/g)].map(m=>m[1]);
 const stamp=stamps.find(s=>s.slice(0,8)===date),hour=stamp?Number(stamp.slice(8,10)):-1;
 return hour>=0&&hour<24?String(hour).padStart(2,'0'):'unknown';
}
function monthRows(){
 const months=new Map();
 for(const d of aggregate(DATA.files,false)){const key=d.day.slice(0,7);if(!months.has(key))months.set(key,[]);months.get(key).push(d);}
 let day=new Date(DATA.start_date.slice(0,7)+'-01T00:00:00Z'),end=DATA.end_date.slice(0,7);
 while(day.toISOString().slice(0,7)<=end){const key=day.toISOString().slice(0,7);if(!months.has(key))months.set(key,[]);day.setUTCMonth(day.getUTCMonth()+1);}
 return [...months].sort((a,b)=>a[0].localeCompare(b[0])).map(([month,days])=>({month,...total(days)}));
}
function renderMonthlySummary(){
 const rows=monthRows();
 const row=(d,all=false)=>{const remain=d.missing+d.mismatch+d.conflict;
 return '<tr class="'+(all?'total-row':'')+'"><td>'+(all?'Total':'<button class="month-link" data-month="'+d.month+'">'+d.month+'</button>')+'</td><td class="num">'+cell(d.a,d.ab)+'</td><td class="num">'+cell(d.b,d.bb)+'</td><td class="num">'+cell(d.remote,d.remoteb)+'</td><td class="num" style="color:#168f7c">'+cell(d.matched,d.matchedb)+'</td><td class="num">'+cell(remain,d.missingb+d.mismatchb)+(d.conflict?'<span class="cell-sub">Includes '+num(d.conflict)+' conflicts, Conflicting sizes need verification</span>':'')+'</td><td class="num">'+(d.remote?ratio(d.matched,d.remote).toFixed(1)+'%':'—')+'</td></tr>';};
 $('monthly-body').innerHTML=rows.map(d=>row(d)).join('')+row(total(rows),true);
 $('monthly-updated').textContent='Snapshot '+DATA.generated_at.slice(0,19).replace('T',' ');
}
function hourlyRows(day){
 const buckets=Array.from({length:24},(_,i)=>({hour:String(i).padStart(2,'0'),files:[]}));
 const unknown={hour:'unknown',files:[]};
 for(const f of DATA.files){if(f[1]!==day)continue;const hour=hourOf(f);(hour==='unknown'?unknown:buckets[Number(hour)]).files.push(f);}
 if(unknown.files.length)buckets.push(unknown);
 return buckets.map(b=>({hour:b.hour,...total(aggregate(b.files,false))}));
}
function renderHourly(){
 const days=[];let cursor=new Date(DATA.start_date+'T00:00:00Z'),end=new Date(DATA.end_date+'T00:00:00Z');
 while(cursor<=end){days.push(cursor.toISOString().slice(0,10));cursor.setUTCDate(cursor.getUTCDate()+1);}
 if(!days.includes(hourlyDay))hourlyDay=DATA.end_date;
 $('hourly-date').innerHTML=days.slice().reverse().map(d=>'<option value="'+d+'">'+d+(d===DATA.end_date?' · Today':'')+'</option>').join('');
 $('hourly-date').value=hourlyDay;
 const rows=hourlyRows(hourlyDay),d=total(rows),sourceName=k=>(DATA.roots[k]||k).split('/').filter(Boolean)[0]||k;
 $('hourly-summary').innerHTML='<span class="source-a"><b>A · '+esc(sourceName('A'))+'</b> '+num(d.a)+' files / '+bytes(d.ab)+'</span><span class="source-b"><b>B · '+esc(sourceName('B'))+'</b> '+num(d.b)+' files / '+bytes(d.bb)+'</span><span>Local matches · Deduplicated <b>'+num(d.matched)+'</b> / '+num(d.remote)+' files</span>';
 const row=(d,all=false)=>'<tr class="'+(all?'total-row':'')+'"><td>'+(all?'Total':'<button class="hour-row-link" data-hour="'+d.hour+'">'+(d.hour==='unknown'?'Unknown hour':d.hour+':00–'+String((Number(d.hour)+1)%24).padStart(2,'0')+':00')+'</button>')+'</td><td class="num source-a">'+cell(d.a,d.ab)+'</td><td class="num">'+cell(d.a_done,d.a_done_bytes)+'</td><td class="num">'+cell(d.a-d.a_done,d.ab-d.a_done_bytes)+'</td><td class="num source-b">'+cell(d.b,d.bb)+'</td><td class="num">'+cell(d.b_done,d.b_done_bytes)+'</td><td class="num">'+cell(d.b-d.b_done,d.bb-d.b_done_bytes)+'</td><td class="num">'+cell(d.remote,d.remoteb)+'</td><td class="num">'+cell(d.matched,d.matchedb)+'</td></tr>';
 $('hourly-body').innerHTML=rows.map(d=>row(d)).join('')+row(d,true);
 $('hourly-updated').textContent='Collection window '+(DATA.started_at||DATA.generated_at).slice(11,19)+' — '+DATA.generated_at.slice(11,19)+' UTC+08:00';
 renderHourlyChart(rows);
}
function renderHourlyChart(rows){
 const W=1160,H=210,L=46,R=12,T=18,B=36,height=H-T-B,step=(W-L-R)/rows.length,bw=Math.min(14,step*.27),max=Math.max(1,...rows.flatMap(d=>[d.a,d.b]))*1.15,scale=n=>n/max*height;
 let svg='<svg viewBox="0 0 '+W+' '+H+'" role="img" aria-label="'+hourlyDay+' Hourly remote A B file counts and local download progress">';
 for(let i=0;i<=4;i++){const y=T+height-height*i/4;svg+='<line x1="'+L+'" x2="'+(W-R)+'" y1="'+y+'" y2="'+y+'" stroke="#edf1f6" stroke-dasharray="3 4"/><text x="'+(L-8)+'" y="'+(y+4)+'" text-anchor="end" fill="#8b98aa" font-size="10">'+num(Math.round(max*i/4))+'</text>';}
 rows.forEach((d,i)=>{const x=L+(i+.5)*step,base=T+height;
 svg+='<g data-hour="'+d.hour+'" tabindex="0" role="button" aria-label="'+d.hour+' hour A '+d.a+' files B '+d.b+' files, View files" style="cursor:pointer"><rect x="'+(x-step/2)+'" y="'+T+'" width="'+step+'" height="'+(height+30)+'" fill="transparent"/>';
 for(const k of ['a','b']){const left=k==='a'?x-bw-2:x+2,done=d[k+'_done'],count=d[k],pending=count-done;
 svg+='<rect x="'+left+'" y="'+(base-scale(count))+'" width="'+bw+'" height="'+scale(pending)+'" fill="#e4e8ef"/><rect x="'+left+'" y="'+(base-scale(done))+'" width="'+bw+'" height="'+scale(done)+'" fill="'+(k==='a'?'#4564e8':'#16a38e')+'"/>';}
 svg+='<text x="'+x+'" y="'+(base+18)+'" text-anchor="middle" fill="#8897ac" font-size="10">'+(d.hour==='unknown'?'Other':d.hour)+'</text><title>'+hourlyDay+' '+(d.hour==='unknown'?'Unknown hour':d.hour+' hour')+'\nA '+num(d.a)+' files, Downloaded '+num(d.a_done)+' files\nB '+num(d.b)+' files, Downloaded '+num(d.b_done)+' files</title></g>';});
 $('hourly-chart').innerHTML=svg+'</svg>';
}
function openHour(day,hour){
 if(!inRange(['',day]))selectCalendarMonth(day.slice(0,7));
 $('search').value='';$('status-filter').value='all';$('source-filter').value='all';
 openDay(day);$('hour-filter').value=hour;page=1;renderFiles();
}

function renderChart(){renderLocalMonitor();
const days=scopeDays,W=1160,H=240,L=58,R=15,T=14,B=42,h=H-T-B,step=(W-L-R)/Math.max(days.length,1),bw=Math.min(20,step*.25),sourceTotal=(d,k)=>mode==='bytes'?d[k==='A'?'ab':'bb']:d[k.toLowerCase()],sourceDone=(d,k)=>d[k.toLowerCase()+(mode==='bytes'?'_done_bytes':'_done')],max=Math.max(1,...days.flatMap(d=>[sourceTotal(d,'A'),sourceTotal(d,'B')]))*1.14;
let svg=`<svg viewBox="0 0 ${W} ${H}" style="min-width:${Math.max(550,days.length*32+L+R)}px" role="img" aria-label="Daily remote A, B Total, Stacked by downloaded and pending files">`;
for(let i=0;i<=4;i++){const y=T+h-h*i/4,v=max*i/4;svg+=`<line x1="${L}" x2="${W-R}" y1="${y}" y2="${y}" stroke="#edf1f6" stroke-dasharray="3 4"/><text x="${L-10}" y="${y+4}" text-anchor="end" fill="#9aa7ba" font-size="10">${mode==='bytes'?bytes(v,1):num(Math.round(v))}</text>`;}
days.forEach((d,i)=>{const x=L+i*step+step/2,base=T+h,scale=v=>v/max*h,show=days.length<=31||i%2===0||i===days.length-1;svg+=`<g class="chart-day" data-day="${d.day}" tabindex="0" role="button" aria-label="${d.day}, A ${d.a} completed ${d.a_done} files, B ${d.b} completed ${d.b_done} files, View details"><rect class="hit" x="${x-step/2+1}" y="${T}" width="${step-2}" height="${h+34}" fill="transparent" rx="5"/>`;
for(const source of ['A','B']){const total=sourceTotal(d,source),done=sourceDone(d,source),pending=Math.max(0,total-done),left=source==='A'?x-bw-3:x+3,color=source==='A'?'#4564e8':'#16a38e';svg+=`<rect data-source="${source}" data-state="pending" x="${left}" y="${base-scale(total)}" width="${bw}" height="${scale(pending)}" fill="#e4e8ef" rx="1.5"/><rect data-source="${source}" data-state="completed" x="${left}" y="${base-scale(done)}" width="${bw}" height="${scale(done)}" fill="${color}" rx="1.5"/>${show?`<text x="${left+bw/2}" y="${base+12}" text-anchor="middle" fill="${color}" font-size="8">${source}</text>`:''}`;}
svg+=`${show?`<text x="${x}" y="${base+29}" text-anchor="middle" fill="#8897ac" font-size="10">${d.day.slice(5).replace('-','/')}</text>`:''}</g>`;
});$('chart').innerHTML=svg+'</svg>';const t=total(scopeDays),done=mode==='bytes'?t.a_done_bytes+t.b_done_bytes:t.a_done+t.b_done,totalValue=mode==='bytes'?t.ab+t.bb:t.a+t.b;$('overall-progress').innerHTML=`Combined ${mode==='bytes'?'size':'file'} completion <span class="progress-pill">${ratio(done,totalValue).toFixed(1)}%</span>`;
}
function cell(count,size){return `${num(count)}<span class="cell-sub">${bytes(size)}</span>`;}
function dailyRow(d,isTotal=false){const pct=ratio(d.matched,d.remote),date=isTotal?'Total':`<button class="date-link" data-day="${d.day}">${d.day.slice(5)}${/^2026-11-0[1-7]$/.test(d.day)?'<span class="p1">P1</span>':''}</button>`;return `<tr class="${isTotal?'total-row':''}"><td>${date}</td><td class="num">${cell(d.a,d.ab)}</td><td class="num">${cell(d.b,d.bb)}</td><td class="num">${cell(d.remote,d.remoteb)}</td><td class="num" style="color:#208f7d">${cell(d.matched,d.matchedb)}</td><td class="num">${cell(d.missing,d.missingb)}</td><td class="num" style="color:${d.mismatch+d.conflict?'#c67656':'#92a0b3'}">${num(d.mismatch)} / ${num(d.conflict)}<span class="cell-sub">${bytes(d.mismatchb)}</span></td><td class="num">${cell(d.local_only,d.local_onlyb)}</td><td class="num"><span class="bar-track"><i style="width:${pct}%"></i></span>${d.remote?pct.toFixed(1)+'%':'—'}</td></tr>`;}
function renderDaily(){$('daily-body').innerHTML=scopeDays.map(d=>dailyRow(d)).join('')+dailyRow(total(scopeDays),true);const t=total(scopeDays);$('daily-note').textContent=`A / B Duplicate names ${num(t.overlap)} files · Historical files no longer listed remotely ${num(t.inactive)} files`;}
function populateDates(){const current=$('date-filter').value;$('date-filter').innerHTML='<option value="all">All dates</option>'+scopeDays.map(d=>`<option value="${d.day}">${d.day}</option>`).join('');$('date-filter').value=scopeDays.some(d=>d.day===current)?current:'all';}
let fileParserProgress=null;
function fileParserStatus(f){
 if(!f[5].length)return '<span class="cell-sub">No local ZIP</span>';
 if(!fileParserProgress)return '<span class="cell-sub">'+(fileParserProgress===false?'Progress unavailable':'Checking progress…')+'</span>';
 const matches=f[5].map(([path,size])=>{
  const progress=fileParserProgress.files[path];
  if(!progress)return null;
  return [path,progress.bytes===size?progress:{state:'version'}];
 }).filter(Boolean);
 if(!matches.length)return '<span class="cell-sub">Not queued</span>';
 const status=matches.map(([path,p])=>{
  let label='',counts='',style=' warn';
  if(p.state==='version')label='ZIP version changed';
  else if(p.state==='review')label='Inventory needs review';
  else if(p.state!=='inventoried')label='Awaiting inventory';
  else if(p.total===0){ label='No MLE'; style=''; }
  else{
   counts='Parsed '+num(p.parsed)+' / '+num(p.total)+' · In DB '+num(p.loaded)+' / '+num(p.total);
   if(p.registered===p.total&&p.parsed===p.total&&p.loaded===p.total){label='Complete';style='';}
   else if(p.review){ label=num(p.review)+' to review'; }
   else if(p.registered<p.total&&p.parsed===p.total){ label='Awaiting DB registration'; }
   else if(p.parsed===p.total){ label='Awaiting full DB load'; }
   else{ label='Parsing pending'; }
  }
  const detail=(counts?'<span class="cell-sub">'+esc(counts)+'</span>':'')
    +(p.partial?'<span class="cell-sub">'+num(p.partial)+' partial DB</span>':'');
  return '<div title="'+esc(path)+'"><span class="tag'+style+'">'+esc(label)+'</span>'+detail+'</div>';
 }).join('');
 return status+(matches.length!==f[5].length?'<span class="cell-sub">'+num(matches.length)+' / '+num(f[5].length)+' local copies tracked</span>':'');
}
function updateFileParserProgress(progress,error){
 const next=progress&&progress.files&&Date.now()-Date.parse(progress.checkedAt)<180000?progress:(progress||error?false:null);
 if((next&&fileParserProgress&&next.checkedAt===fileParserProgress.checkedAt)||next===fileParserProgress)return;
 fileParserProgress=next;
 renderParsingCompleteness();
 $('file-body').querySelectorAll('[data-parser-index]').forEach(cell=>{
  const file=filtered[Number(cell.dataset.parserIndex)];
  if(file)cell.innerHTML=fileParserStatus(file);
 });
}
function renderFiles(){const query=$('search').value.trim().toLowerCase(),status=$('status-filter').value,day=$('date-filter').value,source=$('source-filter').value,hour=$('hour-filter').value;filtered=scopeFiles.filter(f=>(status==='all'||status==='downloaded_all'&&f[5].length||f[2]===status)&&(day==='all'||f[1]===day)&&(hour==='all'||hourOf(f)===hour)&&(source==='all'||source==='A'&&f[3].length||source==='B'&&f[4].length||source==='both'&&f[3].length&&f[4].length||source==='local'&&!f[3].length&&!f[4].length)&&(!query||f[0].toLowerCase().includes(query)||f[5].some(p=>p[0].toLowerCase().includes(query))||f[6].some(p=>p.toLowerCase().includes(query))));filtered.sort((a,b)=>a[1].localeCompare(b[1])||a[0].localeCompare(b[0]));const pages=Math.max(1,Math.ceil(filtered.length/perPage));page=Math.min(page,pages);const start=(page-1)*perPage;$('file-body').innerHTML=filtered.slice(start,start+perPage).map((f,i)=>{const e=expected(f),src=[f[3].length?'A':'',f[4].length?'B':''].filter(Boolean).join(' + ')||'—';return `<tr><td><span class="file-name" title="${esc(f[0])}">${esc(f[0])}</span><span class="cell-sub">${f[1]}${f[5].length>1?' · Local '+f[5].length+' copies':''}</span></td><td>${src}</td><td class="num">${e.length?e.map(x=>bytes(x)).join(' / '):'—'}</td><td class="num">${bytes(localSize(f))}</td><td><span class="status ${f[2]}">${labels[f[2]]}</span></td><td data-parser-index="${start+i}">${fileParserStatus(f)}</td><td><button class="detail-btn" data-index="${start+i}">Details ↗</button></td></tr>`;}).join('')||'<tr><td colspan="7" class="empty-row">No files match the current filters</td></tr>';$('file-count').textContent=` / ${num(filtered.length)} records`;$('file-page-note').textContent=`Showing ${filtered.length?start+1:0}–${Math.min(start+perPage,filtered.length)} / ${num(filtered.length)} records; Completed records are retained. `;$('page-number').textContent=`${page} / ${pages}`;$('prev').disabled=page===1;$('next').disabled=page===pages;}
function openDay(day){$('hour-filter').value='all';metricDay=day;$('metric-date').value=day;renderMetrics();$('date-filter').value=day;page=1;renderFiles();$('files').scrollIntoView({behavior:'smooth',block:'start'});}
let liveRecoveryBusy=false;
async function pollLiveRecovery(){
 if(liveRecoveryBusy||document.hidden||!/^https?:$/.test(location.protocol))return;
 liveRecoveryBusy=true;const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
 try{
  const response=await fetch('/api/live-recovery',{cache:'no-store',signal:controller.signal});if(!response.ok)throw new Error('Status unavailable');
  const data=await response.json(),tasks=data.tasks||{},observation=data.observation||{};
  $('live-recovery-tasks').innerHTML=Object.entries(tasks.hosts||{}).map(([host,node])=>{const state=node.state||{},good=node.alive&&!node.probeError,rate=Number(state.downloadMBps||0);return `<div class="task"><div class="task-header"><span class="host">${esc(host)}<small>Live hourly gap recovery</small></span><span class="tag ${good?'':'warn'}">${esc(good?(state.phase||'Watching'):'Check status')}</span></div><div class="task-rate">${rate.toFixed(2)} <small>MB/s · FTP payload</small></div><div class="task-name" title="${esc(state.current||'')}">${esc(state.current||'Watching for missing hourly ZIPs')}</div><div class="task-grid"><div><strong>${num(node.assignedFiles||0)} files / ${bytes(node.assignedBytes||0)}</strong>Assigned, including active file</div><div><strong>${esc(state.interface||'—')} / ${esc(state.sourceIp||'—')}</strong>NAS copy has priority · Staging free ${bytes(node.availableBytes)}</div></div></div>`;}).join('');
  const windowText=observation.startedAt?` · 3-hour observation ${observation.complete?'complete':'running'} · Ends ${observation.endsAt.replace('T',' ').slice(0,19)} · ${num(observation.sampleCount||0)} samples`:'';
  $('live-recovery-note').textContent=(tasks.error||'NAS copy → live gap recovery → historical backfill')+windowText;
 }catch(error){$('live-recovery-note').textContent='Live recovery status temporarily unavailable';}
 finally{clearTimeout(timer);liveRecoveryBusy=false;}
}
pollLiveRecovery();if(/^https?:$/.test(location.protocol))setInterval(pollLiveRecovery,15000);
function renderTasks(){$('tasks').innerHTML=DATA.tasks.map(t=>{const good=!t.error&&t.worker?.alive&&t.supervisor?.alive,rate=t.download_mbps===null||t.download_mbps===undefined?'—':t.download_mbps.toFixed(2),name=t.state?.current||t.error||'No active file',port=t.host.endsWith('.110')?'Local second NIC':'Backfill node';return `<div class="task"><div class="task-header"><span class="host">${esc(t.host)}<small>${port}</small></span><span class="tag ${good?'':'warn'}">${good?'Running':'Check status'}</span></div><div class="task-rate">${rate} <small>MB/s · Download sample</small></div><div class="task-name" title="${esc(name)}">${esc(name)}</div><div class="task-grid"><div><strong>${t.remaining_count===undefined?'—':num(t.remaining_count)} files / ${bytes(t.remaining_bytes)}</strong>Pending in the current queue (Including active downloads)</div><div><strong>${esc(t.interface)} · ${t.link_mbps||'—'} Mbps</strong>NIC receive ${t.nic_rx_mbps===null||t.nic_rx_mbps===undefined?'—':t.nic_rx_mbps.toFixed(2)} MB/s</div></div></div>`;}).join('');const c=DATA.copy;$('side-copy').textContent=c.alive?'Live copy running':'Check live copy status';$('side-copy-dot').style.background=c.alive?'#16a38e':'#d99322';const recent=c.recent.at(-1)||'';$('copy-strip').innerHTML=`<span><i class="dot" style="background:${c.alive?'#16a38e':'#d99322'}"></i><strong>Live copy on the first NIC · ${c.alive?'Running':'Check status'}</strong> eno8303 / 10.22.24.122 NAS → /data/zip</span><small title="${esc(recent)}">Last finalized ${esc(recent.slice(0,19)||'—')}</small>`;}
function renderNas(){const c=DATA.copy||{},nas=c.nas||{},range=$('nas-range').value,all=nas.days||[],days=all.filter(d=>range==='all'||range==='active'&&d.in_task_scope||range==='current'&&inRange(['',d.day])),fields=['total','total_bytes','matched','matched_bytes','missing','missing_bytes','mismatch','mismatch_bytes','empty','unreadable','remaining','remaining_bytes'];const totals=Object.fromEntries(fields.map(k=>[k,sum(days,d=>d[k]||0)]));
$('nas-summary').innerHTML=`<span>NAS Current files<b>${all.length?num(totals.total):'—'}</b></span><span class="done">Stored locally<b>${all.length?num(totals.matched):'—'}</b></span><span>Missing locally<b>${all.length?num(totals.missing):'—'}</b></span><span>Size mismatch<b>${all.length?num(totals.mismatch):'—'}</b></span><span class="pending">Pending<b>${all.length?num(totals.remaining):'—'}</b></span>`;
const phase=c.current?'Copying':'Waiting for new files or scanning',rate=c.write_mbps===null||c.write_mbps===undefined?'—':c.write_mbps.toFixed(2),progress=c.current?` · ${esc(c.current)} · Written ${bytes(c.current_bytes)}${c.expected_bytes?' / '+bytes(c.expected_bytes):''}`:'';
$('nas-live').innerHTML=`<strong>${c.alive?phase:'Check copy process'}</strong> · Copy write ${rate} MB/s (about ${c.sample_seconds||0} second sample)${progress}<br>Source: ${esc(nas.source_root||'/mnt/HDZipPackage')} → ${esc(nas.destination_root||'/data/zip')} · The task scans only the last ${nas.active_days||3} days${nas.error?' · <span class="nas-row-stale">'+esc(nas.error)+'</span>':''}${days.some(d=>d.partial||d.stale)?' · <span class="nas-row-stale">Some dates have partial reads or use previous data, See the corresponding rows. </span>':''}`;
const parallel=c.parallel||{},hosts=parallel.hosts||{},phaseNames={copying:'Copying from NAS',validating:'ZIP validation',transferring:'Return transfer to .122',verifying:'Validating received data',watching:'Watching for new files',waiting_nas_access:'Waiting for readable NAS access',waiting_space:'Waiting for staging space',unreachable:'Waiting for connection recovery'};if(Object.keys(hosts).length){$('nas-live').innerHTML+='<br><strong>Additional copy monitoring on three hosts</strong> · '+['10.22.24.122','10.22.24.123','10.22.24.128'].map(h=>{const st=hosts[h]||{},rate=st.copy_mbps?` · Average copy rate ${st.copy_mbps.toFixed(2)} MB/s`:'';return `${h}: ${esc(phaseNames[st.phase]||st.phase||'Preparing')} · Queue ${num(st.assigned_files)} items${rate}${st.current?' · '+esc(st.current):''}${st.delivery?.phase?' · Concurrent '+esc(phaseNames[st.delivery.phase]||st.delivery.phase)+' '+esc(st.delivery.current||''):''}`;}).join('<br>');const q=parallel.queue_counts||{};if(parallel.retained_tasks){$('nas-live').innerHTML+=`<br><strong>Persistent queue · Oldest files first</strong> · Total indexed ${num(parallel.retained_tasks)} version records · Stored locally ${num((q.landed_verified||0)+(q.landed_size_match||0))} · Missing source paths awaiting recovery ${num(q.needs_remote_recovery||0)} · ZIP Errors ${num(q.invalid_zip||0)} (Cumulative indexed scope; Records with missing sources are retained)`;}}
const row=(d,total=false)=>{const stale=d.stale||d.partial,prefix=d.partial&&!d.stale?'≥ ':'',label=total?'Total':d.day.slice(5),warn=stale?`<span class="cell-sub nas-row-stale">${d.stale?'Retaining the last successful data':'Partial read'} · ${esc((d.checked_at||'').slice(11,19))}</span>`:'';return `<tr class="${total?'total-row':''}"><td>${label}${warn}</td><td class="num">${prefix}${cell(d.total,d.total_bytes)}</td><td class="num" style="color:#208f7d">${cell(d.matched,d.matched_bytes)}</td><td class="num">${cell(d.missing,d.missing_bytes)}</td><td class="num">${cell(d.mismatch,d.mismatch_bytes)}</td><td class="num">${num((d.empty||0)+(d.unreadable||0))}<span class="cell-sub">Empty files ${num(d.empty)} / Unreadable ${num(d.unreadable)}</span></td><td class="num" style="color:#b38435">${cell(d.remaining,d.remaining_bytes)}</td><td>${total?'—':`<span class="nas-scope ${d.in_task_scope?'':'history'}">${d.in_task_scope?'Live scan':'History, Reconciliation only'}</span>`}</td></tr>`;};
$('nas-body').innerHTML=all.length?days.map(d=>row(d)).join('')+row(totals,true):'<tr><td colspan="8" class="empty-row">Reading NAS Daily data; Existing records are retained after read failures. </td></tr>';$('nas-updated').textContent=nas.checked_at?'NAS Reconciliation '+nas.checked_at.slice(0,19).replace('T',' '):'Waiting for the first NAS Reconciliation';const opt=$('nas-range').querySelector('[value=active]');opt.textContent=`Last ${nas.active_days||3} days · Current tasks`;
}
function showDetail(f){$('detail-title').textContent=labels[f[2]];$('detail-body').innerHTML=`<dl><dt>Filename</dt><dd>${esc(f[0])}</dd><dt>File date</dt><dd>${f[1]}</dd><dt>Remote A · Bytes</dt><dd>${f[3].length?f[3].map(num).join(' / '):'Not currently listed'}</dd><dt>Remote B · Bytes</dt><dd>${f[4].length?f[4].map(num).join(' / '):'Not currently listed'}</dd><dt>Local paths / Exact bytes</dt><dd>${f[5].length?f[5].map(x=>`<div>${esc(x[0])}<br>${num(x[1])} bytes</div>`).join('<br>'):'Not finalized yet'}</dd><dt>${f[3].length||f[4].length?'Current remote paths':'Historical remote paths (Not currently listed)'}</dt><dd>${f[6].length?f[6].map(esc).join('<br>'):'No remote record'}</dd><dt>Last listed remotely</dt><dd>${esc(f[7]||'No record')}</dd></dl>`;$('detail').showModal();}
function navigate(id){const parsing=id==='parsing',structured=id==='structured';$('download-view').classList.toggle('hidden',parsing||structured);$('parsing-view').classList.toggle('hidden',!parsing);$('structured-view').classList.toggle('hidden',!structured);$('page-title').textContent=parsing?'Parsing workspace':structured?'Structured data queries':'Downloads and reconciliation';$('breadcrumb').textContent={overview:'Download overview',daily:'Daily reconciliation',files:'File details',parsing:'Parsing',structured:'Structured records'}[id];document.querySelectorAll('[data-nav]').forEach(n=>n.classList.toggle('active',n.dataset.nav===id));if(id==='overview'||parsing||structured)window.scrollTo({top:0,behavior:'smooth'});else $(id).scrollIntoView({behavior:'smooth'});if(structured)loadStructuredFiles();}
$('snapshot-time').textContent=DATA.generated_at.slice(0,19).replace('T',' ')+' UTC+08:00';
$('parse-downloaded').textContent=num(DATA.files.filter(f=>f[2]==='matched').length);
function renderMethodology(){$('methodology').innerHTML=`Collection window: ${esc(DATA.started_at)} to ${esc(DATA.generated_at)}. Sources are read separately, so this is a windowed snapshot.<br>Remote A: ${esc(DATA.roots.A)}<br>Remote B: ${esc(DATA.roots.B)}<br>Counts cover configured TestData and related hourly ZIP directories, excluding unrelated FTP data. Deduplicated totals use filenames. Size conflicts are listed separately and excluded from the deduplicated byte total. Chart bars show A and B independently; dark segments count local files matching that source in size. Summary cards and daily tables deduplicate by filename.<br>Local scope: /data/zip/*_1h_zip and _remote_versions, finalized .zip files only. A size match confirms reconciliation, not a new integrity check of all historical ZIPs. Local-only and previously observed remote records are retained separately and excluded from current remote totals.<br>The daily chart defaults to the latest snapshot month and shows dates through the latest available day. Use the month calendar, previous/next month buttons or inclusive From/To dates to browse history; the selected calendar range is preserved during live updates. Monthly summaries show both sources and deduplicated totals. Hourly grouping uses filename timestamps, not actual write or arrival times. Unknown hours remain separate. Current-hour data can still change. Daily grouping uses the first filename timestamp; month-boundary files retain the existing end-month grouping and are counted once. MB, GB and TB are decimal units.<br>Unlisted directories: ${DATA.not_found_directories.map(x=>esc(x.remote+' / '+x.folder+' (550)')).join('; ')}. A missing directory does not establish deletion.<br>Task cards cover November 1–7 backfills. Pending counts use current channel queues checked against finalized local files. Rates are approximately 6-second samples, not sustained averages.<br>Online snapshots refresh every 60 seconds; the page checks every 15 seconds. Dates, filters and scroll position are preserved. Collection failures retain the last successful data with a delay notice. Opening the HTML directly shows an offline snapshot. This page provides read-only browsing, with no task controls or export. Historical records are retained.`;}
renderMethodology();
if(DATA.files.some(f=>f[2]==='conflict'))$('warnings').innerHTML='<div class="warning-banner">Remote files with the same name have conflicting sizes, Listed separately; Their byte sizes are excluded from the deduplicated total, See file details. </div>';
$('range-tabs').addEventListener('click',e=>{const b=e.target.closest('[data-range]');if(!b)return;if(b.dataset.range==='custom')applyCalendarRange();else setRange(b.dataset.range);});
$('calendar-month').addEventListener('change',()=>selectCalendarMonth($('calendar-month').value));
$('previous-month').addEventListener('click',()=>shiftCalendarMonth(-1));$('next-month').addEventListener('click',()=>shiftCalendarMonth(1));
$('current-month').addEventListener('click',()=>selectCalendarMonth(DATA.end_date.slice(0,7)));
$('apply-calendar-range').addEventListener('click',applyCalendarRange);
for(const id of ['range-start','range-end']){$(id).addEventListener('input',()=>{calendarDirty=true;calendarMessage('Select Apply range to update the chart and reconciliation tables.');});$(id).addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();applyCalendarRange();}});}
$('chart-mode').addEventListener('click',e=>{const b=e.target.closest('[data-mode]');if(!b)return;mode=b.dataset.mode;document.querySelectorAll('[data-mode]').forEach(x=>x.classList.toggle('active',x===b));renderChart();});
$('daily-body').addEventListener('click',e=>{const b=e.target.closest('[data-day]');if(b)openDay(b.dataset.day);});
$('chart').addEventListener('click',e=>{const b=e.target.closest('[data-day]');if(b)openDay(b.dataset.day);});
$('chart').addEventListener('keydown',e=>{const b=e.target.closest('[data-day]');if(b&&(e.key==='Enter'||e.key===' ')){e.preventDefault();openDay(b.dataset.day);}});
$('chart').addEventListener('pointermove',e=>{const segment=e.target.closest('[data-source][data-state]'),group=segment?.closest('[data-day]');if(!segment||!group){$('tooltip').classList.add('hidden');return;}const d=scopeDays.find(x=>x.day===group.dataset.day),source=segment.dataset.source,key=source.toLowerCase(),completed=segment.dataset.state==='completed',sourceName=(DATA.roots[source]||'').split('/').filter(Boolean)[0]||source,totalCount=d[key],totalBytes=d[source==='A'?'ab':'bb'],doneCount=d[key+'_done'],doneBytes=d[key+'_done_bytes'],count=completed?doneCount:totalCount-doneCount,size=completed?doneBytes:totalBytes-doneBytes;$('tooltip').textContent=`${d.day}
Remote ${source} · ${sourceName}
${completed?'Downloaded locally':'Incomplete (Including size mismatches)'}   ${num(count)} files / ${bytes(size)}
Remote total   ${num(totalCount)} files / ${bytes(totalBytes)}`;$('tooltip').classList.remove('hidden');$('tooltip').style.left=Math.max(8,Math.min(e.clientX+15,window.innerWidth-$('tooltip').offsetWidth-12))+'px';$('tooltip').style.top=Math.max(8,Math.min(e.clientY+15,window.innerHeight-$('tooltip').offsetHeight-12))+'px';});
$('chart').addEventListener('pointerleave',()=>$('tooltip').classList.add('hidden'));
for(const id of ['status-filter','date-filter','source-filter','hour-filter'])$(id).addEventListener('change',()=>{page=1;renderFiles();});
let searchTimer;$('search').addEventListener('input',()=>{clearTimeout(searchTimer);searchTimer=setTimeout(()=>{page=1;renderFiles();},150);});
$('clear-filters').addEventListener('click',()=>{$('search').value='';for(const id of ['status-filter','date-filter','source-filter','hour-filter'])$(id).value='all';page=1;renderFiles();});
$('prev').addEventListener('click',()=>{if(page>1){page--;renderFiles();}});$('next').addEventListener('click',()=>{if(page*perPage<filtered.length){page++;renderFiles();}});
$('file-body').addEventListener('click',e=>{const b=e.target.closest('[data-index]');if(b)showDetail(filtered[Number(b.dataset.index)]);});$('close-detail').addEventListener('click',()=>$('detail').close());$('detail').addEventListener('click',e=>{if(e.target===$('detail')){const r=$('detail').getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)$('detail').close();}});
$('snapshot-info').addEventListener('click',()=>{$('detail-title').textContent='Automatic refresh';$('detail-body').innerHTML='<p>When accessed online, remote sources, local files and task status are collected every 60 seconds. The page checks for a new snapshot every 15 seconds.</p><p>Monthly summaries cover October onward. The daily chart opens on the current snapshot month. Use the calendar to choose a historical month or an inclusive date range. Hourly reconciliation defaults to today and supports other dates.</p><p>The summary cards support individual dates and range totals. Refreshes preserve the selected date, filters and scroll position.</p><p>If collection fails, the previous successful snapshot is retained with a delay notice. Opening the HTML file directly shows an offline snapshot.</p><p>This page is read-only.</p>';$('detail').showModal();});
document.querySelectorAll('[data-nav]').forEach(b=>b.addEventListener('click',()=>navigate(b.dataset.nav)));

$('hour-filter').innerHTML='<option value="all">All hours</option>'+Array.from({length:24},(_,i)=>{const h=String(i).padStart(2,'0');return '<option value="'+h+'">'+h+':00 Time window</option>';}).join('')+'<option value="unknown">Unknown hour</option>';
$('hourly-date').addEventListener('change',()=>{hourlyDay=$('hourly-date').value;renderHourly();});
$('monthly-body').addEventListener('click',e=>{const b=e.target.closest('[data-month]');if(b)selectCalendarMonth(b.dataset.month);});
for(const id of ['hourly-body','hourly-chart'])$(id).addEventListener('click',e=>{const b=e.target.closest('[data-hour]');if(b)openHour(hourlyDay,b.dataset.hour);});
$('hourly-chart').addEventListener('keydown',e=>{const b=e.target.closest('[data-hour]');if(b&&(e.key==='Enter'||e.key===' ')){e.preventDefault();openHour(hourlyDay,b.dataset.hour);}});

$('nas-range').addEventListener('change',renderNas);
$('metric-date').addEventListener('change',()=>{metricDay=$('metric-date').value;renderMetrics();});
function applySnapshot(next){DATA=next;refreshRangeBounds();syncCalendarControls(true);renderGlobalSummary();renderMonthlySummary();renderHourly();scopeFiles=DATA.files.filter(inRange);scopeDays=aggregate(scopeFiles);populateMetricDates();renderMetrics();renderChart();renderDaily();populateDates();renderFiles();renderTasks();renderNas();renderMethodology();$('parse-downloaded').textContent=num(DATA.files.filter(f=>f[2]==='matched').length);$('snapshot-time').textContent=DATA.generated_at.slice(0,19).replace('T',' ')+' UTC+08:00';window.ZIPDashboard.parsing=DATA.parsing;}
function showLiveStatus(status){const age=status.last_success?(Date.now()-Date.parse(status.last_success))/1000:Infinity,stale=Boolean(status.error)||age>180;$('live-status').classList.toggle('stale',stale);$('live-status').textContent=`${stale?'Collection delayed; retaining the last successful data':status.refreshing?'Collecting the latest data':'Automatic refresh enabled'} · Reconcile every 60s / check every 15s · Last success ${status.last_success?status.last_success.slice(0,19).replace('T',' '):'Waiting for the first collection'}`;$('snapshot-time').title=status.refreshing?'Collecting the next snapshot':'Last successful reconciliation';}
async function pollLive(){if(liveBusy||document.hidden)return;if(!/^https?:$/.test(location.protocol)){$('live-status').textContent='Offline snapshot · Open the IP URL for automatic updates';return;}liveBusy=true;const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),20000);try{const r=await fetch('/api/status',{cache:'no-store',signal:controller.signal});if(!r.ok)throw new Error('status unavailable');const status=await r.json();if(status.revision&&status.revision!==DATA.generated_at){const snapshot=await fetch('/api/snapshot',{cache:'no-store',signal:controller.signal});if(!snapshot.ok)throw new Error('snapshot unavailable');const next=await snapshot.json();applySnapshot(next);}showLiveStatus(status);}catch(error){$('live-status').classList.add('stale');$('live-status').textContent='Update connection temporarily unavailable, Retaining the previous data · Retrying automatically';}finally{clearTimeout(timeout);liveBusy=false;}}
setRange('month');renderTasks();renderGlobalSummary();renderMonthlySummary();renderHourly();renderNas();
// Reserved integration surface: connect real parser output before showing metrics.

// Independent read-only ETL progress: FTP inventory delays do not block this poll.
let parsingBusy=false,parsingData=DATA.parsing,parsingPackagePage=1;
const parsingPerPage=10;
const etlStatuses={pending:'Pending',inventory:'Inventory in progress',decoding:'Parsing',complete:'Validated',emptyZip:'Empty ZIP · Indexed',noMle:'No MLE · Inventory complete',partial:'Incomplete MLE',failed:'Processing error',running:'Running',interrupted:'Interrupted',completedWithErrors:'Run finished · With errors'};
const etlStages={starting:'Preparing',startingPackage:'Preparing ZIP',sourceHash:'Source ZIP hashing',inventory:'Recursive inventory',decode:'MLA Decode',transform:'Columnar transformation',validate:'Full round-trip validation',publish:'Publishing data',queryCatalog:'Updating query catalog',finished:'Run finished',interrupted:'Interrupted'};
// Reporting belongs to this HTML template. The ETL worker writes facts and progress only.
function writeReport(p){
 const t=p.totals||{},attempted=(t.zipComplete||0)+(t.zipFailed||0),slots=t.arraySlots||0;
 const nullRatio=slots?((t.nullSlots||0)*100/slots).toFixed(2):'0.00';
 const groups=p.versions||[],mleVersions=[...new Set(groups.map(v=>v.mleVersion).filter(Boolean))].sort();
 const reportVersions=[...new Set(groups.map(v=>v.reportVersion).filter(Boolean))].sort();
 const paragraphs=[
  'November 1: '+num(t.zipTotal)+' ZIPs indexed, '+num(attempted)+' attempted and '+num(Math.max(0,(t.zipTotal||0)-attempted))+' pending. '+num(t.zipComplete)+' fully processed, including '+num(t.zipEmpty)+' empty ZIPs and '+num(t.zipNoMle)+' ZIPs without MLE. '+num(t.zipFailed)+' ZIPs have incomplete data.',
  num(t.mleRefsComplete)+' validated MLE source references represent '+num(t.mleUniqueComplete)+' unique contents. Structured Parquet output: '+bytes(t.outputBytes)+', with '+num(t.runs)+' content-level runs and '+num(t.tests)+' actual test items. Content deduplication reduces repeated decoding and does not identify business retests.',
  'Validated documents contain '+num(slots)+' original array positions: '+num(t.nullSlots)+' nulls ('+nullRatio+'%), '+num(t.nonNullValues)+' non-null values and '+num(t.zeroValues)+' preserved zeros. Original types and positions are retained; absent test items do not generate placeholder rows.',
  'Queues and progress use row-based records. Structured facts use columnar files. Arrays preserve their length, non-null source positions and typed values. All-null arrays, empty objects, empty arrays and scalar nulls remain distinct.',
  'Version check: '+(p.toolVersion||'Pending')+'. MLE versions with successful decode and round-trip validation: '+(mleVersions.join(' / ')||'Pending')+'. Report schema versions: '+(reportVersions.join(' / ')||'Pending')+'. Decode and version errors remain separate; version checks are not bypassed.',
  'Keepalive: '+(p.keepaliveEnabled?'enabled':'disabled')+'. Worker: '+(p.processAlive?'online':p.status==='running'?'offline, awaiting recovery':'not running')+'. Supervisor: '+(p.supervisorAlive?'online':'not running')+'. Processing continues after the terminal closes and resumes from validated checkpoints.'
 ];
 $('etl-report-body').innerHTML=paragraphs.map(text=>'<p>'+esc(text)+'</p>').join('');
}
function renderParsingPackages(){
 const packages=parsingData&&Array.isArray(parsingData.packages)?parsingData.packages:[];
 const total=packages.length,pages=Math.max(1,Math.ceil(total/parsingPerPage));
 parsingPackagePage=Math.max(1,Math.min(parsingPackagePage,pages));
 const offset=(parsingPackagePage-1)*parsingPerPage,visible=packages.slice(offset,offset+parsingPerPage);
 $('etl-packages').innerHTML=visible.map(x=>'<tr><td class="etl-package-name">'+esc(x.name)+'<span class="cell-sub">'+esc(bytes(x.sourceBytes))+'</span></td><td>'+esc(etlStatuses[x.status]||x.status)+'<span class="cell-sub">'+esc(x.error||'')+'</span></td><td class="num">'+num(x.mleRefs)+'</td><td class="num">'+num(x.mleDone)+'</td><td class="num">'+num(x.mleFailed)+'</td></tr>').join('');
 if(!total)$('etl-packages').innerHTML='<tr><td colspan="5" class="empty-row">No parsing tasks available</td></tr>';
 $('etl-page-note').textContent=num(total)+' records · '+parsingPerPage+' per page'+(total?' · Showing '+num(offset+1)+'–'+num(Math.min(offset+parsingPerPage,total)):'');
 $('etl-page-number').textContent='Page '+num(parsingPackagePage)+' of '+num(pages);
 for(const id of ['etl-page-first','etl-page-prev'])$(id).disabled=parsingPackagePage<=1;
 for(const id of ['etl-page-next','etl-page-last'])$(id).disabled=parsingPackagePage>=pages;
}
$('etl-page-first').addEventListener('click',()=>{parsingPackagePage=1;renderParsingPackages();});
$('etl-page-prev').addEventListener('click',()=>{parsingPackagePage-=1;renderParsingPackages();});
$('etl-page-next').addEventListener('click',()=>{parsingPackagePage+=1;renderParsingPackages();});
$('etl-page-last').addEventListener('click',()=>{parsingPackagePage=Math.max(1,Math.ceil(((parsingData&&parsingData.packages)||[]).length/parsingPerPage));renderParsingPackages();});
function renderParsing(p){
 if(!p||!p.connected){$('etl-overview-state').textContent='No parser connected';return;}
 parsingData=p;if(window.ZIPDashboard)window.ZIPDashboard.parsing=p;
 const t=p.totals||{},age=p.updatedAt?(Date.now()-Date.parse(p.updatedAt))/1000:Infinity;
 const stale=p.status==='running'&&(age>15||p.processAlive===false);
 const state=(stale?'Progress delayed / Check process status':etlStatuses[p.status]||p.status||'Waiting for status')+' · '+(etlStages[p.stage]||p.stage||'')+' · Last updated '+(p.updatedAt||'—').replace('T',' ').slice(0,19);
 for(const id of ['etl-overview-state','etl-detail-state'])$(id).textContent=state;
 $('etl-badge').textContent=stale?'Status delayed':etlStatuses[p.status]||p.status;
 $('etl-badge').classList.toggle('warn',stale||p.status==='completedWithErrors'||p.status==='interrupted');
 const pending=Math.max(0,(t.mleRefs||0)-(t.mleRefsComplete||0)-(t.mleRefsFailed||0));
 const tiles=[['Complete ZIPs',num(t.zipComplete)+' / '+num(t.zipTotal),'Empty ZIP '+num(t.zipEmpty)+'; No MLE '+num(t.zipNoMle)+'; Errors '+num(t.zipFailed)+' ZIPs'],['Validated MLEs',num(t.mleRefsComplete)+' / '+num(t.mleRefs),'Source references; Pending '+num(pending)+'; Failed '+num(t.mleRefsFailed)],['Decode rate',Number(p.decodeMBps||0).toFixed(2)+' MB/s','MLA decoding time only; End-to-end '+Number(p.effectiveMBps||0).toFixed(2)+' MB/s'],['Structured output',bytes(t.outputBytes),'Non-null array values '+num(t.nonNullValues)+'; '+num(p.valuesPerSec)+' values/s']];
 const cards=tiles.map(x=>'<div class="etl-stat">'+esc(x[0])+'<strong>'+esc(x[1])+'</strong><small>'+esc(x[2])+'</small></div>').join('');
 for(const id of ['etl-overview-stats','etl-detail-stats'])$(id).innerHTML=cards;
 for(const id of ['etl-overview-progress','etl-detail-progress']){$(id).max=t.zipTotal||1;$(id).value=t.zipComplete||0;}
 const current=(p.currentPackage?'Current ZIP: '+p.currentPackage:'')+(p.currentMle?' · MLE: '+p.currentMle:(p.currentMember?' · Member: '+p.currentMember:''));
 for(const id of ['etl-overview-current','etl-detail-current'])$(id).textContent=current;
 $('etl-profile').textContent='Content-unique MLE '+num(t.mleUnique)+', Validated '+num(t.mleUniqueComplete)+', Failed '+num(t.mleUniqueFailed)+' · Runs after content deduplication '+num(t.runs)+' · Actual test items '+num(t.tests)+' · Original null positions '+num(t.nullSlots)+' · Zeros preserved '+num(t.zeroValues)+' · Indexed attachments '+num(t.indexedAttachments);
 renderParsingPackages();
 $('etl-backend').textContent='Storage: '+'SQLite task queue + Parquet structured facts'+' · '+(p.outputRoot||'');
 const tool=p.compatibility||{};
 $('etl-version').textContent=tool.toolVersion?('Tool: '+tool.toolVersion+' · MLE version: '+(tool.mleVersions||[]).join(' / ')+' · ReportVersion: '+(tool.reportVersions||[]).join(' / ')+' · '+(tool.verdict||'Checking each file')):'MLA / MLE versions: Checking each file';
 const errors=(p.errors||[]).map(x=>x.sha256+': '+x.error).concat((p.packages||[]).filter(x=>x.error).map(x=>x.name+': '+x.error));
 $('etl-errors').textContent=errors.length?errors.join('\n\n'):'No errors currently recorded. ';
 writeReport(p);
}
async function pollParsing(){
 if(parsingBusy||document.hidden||!/^https?:$/.test(location.protocol))return;
 parsingBusy=true;const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),6000);
 try{const response=await fetch('/api/parsing',{cache:'no-store',signal:controller.signal});if(!response.ok)throw new Error('Parser status unavailable');renderParsing(await response.json());}
 catch(error){$('etl-overview-state').textContent='Parser status connection temporarily unavailable, Retaining the previous progress';$('etl-detail-state').textContent='Parser status connection temporarily unavailable, Retaining the previous progress';}
 finally{clearTimeout(timeout);parsingBusy=false;}
}
let structuredFilePage=1,structuredTestPage=1,structuredFileTotal=0,structuredTestTotal=0,structuredSelected='',structuredFilesBusy=false,structuredDetailSequence=0;
const structuredPageSize=10;
async function structuredFetch(kind,params){
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),25000);
 try{const response=await fetch('/api/structured/'+kind+'?'+new URLSearchParams(params),{cache:'no-store',signal:controller.signal});const data=await response.json();if(!response.ok)throw new Error(data.error||'Query temporarily unavailable');return data;}finally{clearTimeout(timer);}
}
function structuredPager(kind,page,total){
 const pages=Math.max(1,Math.ceil(total/structuredPageSize)),start=(page-1)*structuredPageSize;
 $('structured-'+kind+'-note').textContent=num(total)+' records · 10 per page'+(total?' · Showing '+num(start+1)+'–'+num(Math.min(start+10,total)):'');
 $('structured-'+kind+'-page').textContent='Page '+num(page)+' of '+num(pages);
 for(const id of ['first','prev'])$('structured-'+kind+'-'+id).disabled=page<=1;
 for(const id of ['next','last'])$('structured-'+kind+'-'+id).disabled=page>=pages;
}
async function loadStructuredFiles(){
 if(structuredFilesBusy)return;structuredFilesBusy=true;$('structured-state').textContent='Querying validated source files…';
 try{const data=await structuredFetch('files',{page:structuredFilePage});structuredFileTotal=data.total;
 $('structured-files-body').innerHTML=data.rows.length?data.rows.map(row=>'<tr><td class="etl-package-name">'+esc((row.sourcePath||'').split('/').pop()||row.packageName)+'<span class="cell-sub">'+esc(row.mleName)+'</span></td><td class="num">'+num(row.runs)+'</td><td class="num">'+num(row.tests)+'</td><td class="num">'+esc(data.engine&&data.engine.startsWith('ClickHouse')?'—':bytes(row.outputBytes))+'</td><td><button class="btn" data-mle-uid="'+esc(row.fileUid)+'">View records</button></td></tr>').join(''):'<tr><td colspan="5" class="empty-row">No published structured data yet</td></tr>';
 structuredPager('files',structuredFilePage,data.total);$('structured-state').textContent='Query successful · '+data.queriedAt.replace('T',' ').slice(0,19)+' · '+data.engine;
 if(!structuredSelected&&data.rows.length){const first=data.rows.find(row=>row.tests>0)||data.rows[0];structuredSelected=first.fileUid;structuredTestPage=1;loadStructuredTests();}
 }catch(error){$('structured-state').textContent='Query failed: '+error.message;}finally{structuredFilesBusy=false;}
}
async function loadStructuredTests(){
 if(!structuredSelected)return;const sequence=++structuredDetailSequence;$('structured-query-state').textContent='Querying actual runs and test items…';
 try{const data=await structuredFetch('tests',{page:structuredTestPage,fileUid:structuredSelected});if(sequence!==structuredDetailSequence)return;
 structuredTestTotal=data.total;$('structured-selected').textContent=data.source.name;
 $('structured-query-state').textContent=data.engine+' · '+data.queriedAt.replace('T',' ').slice(0,19);
 $('structured-runs').textContent=data.runs.map(run=>'Document '+run.documentIndex+' / run '+run.runIndex+' · Original RunId '+(run.rawRunId??'not provided')+' · '+run.testCount+' test items · Raw final result '+(run.finalRc??'not provided')+' '+(run.finalRcText??'')).join('; ');
 $('structured-run-results').textContent=JSON.stringify(data.runs.map(run=>({documentIndex:run.documentIndex,runIndex:run.runIndex,FinalRcData:run.FinalRcData})),null,2);
 let chain;try{chain=JSON.parse(data.source.memberChain);}catch(error){chain=[];}
 $('structured-trace').textContent='SourceZIP: '+data.source.sourcePath+'\npackageUid: '+data.source.packageUid+'\nContent lookup UID: '+data.source.fileUid+'\nSource occurrence UID: '+(data.source.sourceFileUid||'See source manifest')+'\nmleSha256: '+data.source.sha256+'\nArchive member chain: \n'+chain.map(member=>'#'+member.ordinal+' '+member.name).join('\n');
 $('structured-trace').textContent+='\nsourcePathInfo: '+JSON.stringify(data.source.sourcePathInfo||[],null,2);
 $('structured-tests-body').innerHTML=data.rows.length?data.rows.map(row=>'<tr><td>'+num(row.documentIndex)+' / '+num(row.runIndex)+'</td><td>'+esc(row.testSeq??'—')+'</td><td class="etl-package-name">'+esc(row.testName??'Field not provided in the source')+'<span class="cell-sub" title="'+esc(row.testUid)+'">'+esc(row.testUid.slice(0,16))+'…</span></td><td>'+esc(row.gpuIndex??'—')+'</td><td>'+esc(row.rc??'—')+'</td><td>'+esc(row.rcText??'—')+'</td><td class="num">'+(row.durationUs===null?'—':num(row.durationUs))+'</td></tr>').join(''):'<tr><td colspan="7" class="empty-row">This MLE has no Tests entries. Its run and device summaries remain available.</td></tr>';
 structuredPager('tests',structuredTestPage,data.total);
 if(data.rows.length){const row=data.rows[0];$('structured-json-preview').textContent=JSON.stringify({fileUid:data.source.fileUid,testUid:row.testUid,documentIndex:row.documentIndex,runIndex:row.runIndex,testIndex:row.testIndex,Info:{TestSeq:row.testSeq,Name:row.testName,Gpu:row.gpuIndex},Results:{Rc:row.rc,RcText:row.rcText,DurationUs:row.durationUs}},null,2);}else{$('structured-json-preview').textContent=JSON.stringify({runs:data.runs,tests:[]},null,2);}
 }catch(error){if(sequence===structuredDetailSequence)$('structured-query-state').textContent='Query failed: '+error.message;}
}
$('structured-files-body').addEventListener('click',event=>{const button=event.target.closest('[data-mle-uid]');if(button){structuredSelected=button.dataset.mleUid;structuredTestPage=1;loadStructuredTests();}});
$('structured-refresh').addEventListener('click',()=>{loadStructuredFiles();if(structuredSelected)loadStructuredTests();});
for(const kind of ['files','tests'])for(const action of ['first','prev','next','last'])$('structured-'+kind+'-'+action).addEventListener('click',()=>{const total=kind==='files'?structuredFileTotal:structuredTestTotal,pages=Math.max(1,Math.ceil(total/10)),current=kind==='files'?structuredFilePage:structuredTestPage;const next=action==='first'?1:action==='last'?pages:action==='prev'?Math.max(1,current-1):Math.min(pages,current+1);if(kind==='files'){structuredFilePage=next;loadStructuredFiles();}else{structuredTestPage=next;loadStructuredTests();}});
if(location.hash==='#structured')navigate('structured');

renderParsing(parsingData);pollParsing();if(/^https?:$/.test(location.protocol))setInterval(pollParsing,3000);
if(location.hash==='#parsing')navigate('parsing');
window.addEventListener('hashchange',()=>{if(location.hash==='#parsing')navigate('parsing');else if(location.hash==='#structured')navigate('structured');else if(location.hash==='#overview')navigate('overview');});

 window.ZIPDashboard={schemaVersion:DATA.schema_version,parsing:DATA.parsing,getDaily:()=>scopeDays.map(x=>({...x})),getFilteredFiles:()=>filtered.map(f=>[...f]),getLocalMonitor:()=>localMonitorData,getParsingCompleteness:()=>parsingCompletenessData,getMetricDay:()=>metricDay,setRange};
pollLive();if(/^https?:$/.test(location.protocol)){setInterval(pollLive,15000);document.addEventListener('visibilitychange',()=>{if(!document.hidden)pollLive();});}
</script>
<!-- BEGIN VERIFIED MLE MONITOR -->
<style>
#etl-overview,.legacy-parquet-view{display:none!important}.verified-etl{margin:0 0 22px}.verified-etl .v-content{padding:0 23px 20px}.verified-etl .v-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:14px 0}.verified-etl .v-tile{background:#f7f9fc;border:1px solid #e7edf5;border-radius:9px;padding:12px;min-width:0}.verified-etl .v-label{font-size:11px;color:#728098}.verified-etl .v-number{font-size:24px;font-weight:650;overflow-wrap:anywhere}.verified-etl .v-note{font-size:12px;color:#728098;overflow-wrap:anywhere}.verified-etl .v-status{padding:8px 12px;background:#edf3ff;border-radius:7px;font-size:12px;overflow-wrap:anywhere}.verified-etl .v-stages{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:16px 0}.verified-etl .v-stage{border:1px solid #e2e8f1;border-radius:8px;padding:12px;min-width:0}.verified-etl .v-stage.active{border-color:#416dcc;background:#eff4ff}.verified-etl .v-step-head{display:flex;justify-content:space-between;gap:6px;font-size:12px;font-weight:600;margin-bottom:10px}.verified-etl .v-stage .v-note{margin-top:5px;font-size:11px}.verified-etl .v-step-value{font-size:17px;font-weight:600}.verified-etl .v-current{margin:12px 0;display:grid;grid-template-columns:110px minmax(0,1fr);gap:7px;font-size:12px}.verified-etl .v-current dd{margin:0;overflow-wrap:anywhere}.verified-etl .v-current dt{color:#728098}.verified-etl .v-resource{margin:12px 0;line-height:1.8}.verified-etl td{white-space:normal;overflow-wrap:anywhere;max-width:500px}.verified-etl .v-review{max-height:270px;overflow:auto}.verified-etl details{margin:16px 0}.verified-etl summary{font-size:13px;font-weight:600;cursor:pointer}.verified-etl .v-tools{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin:12px 0}.verified-etl .v-tools input{max-width:100%;min-width:180px;padding:8px;border:1px solid #dce4f0;border-radius:6px}.verified-etl .v-tools select{padding:8px;border:1px solid #dce4f0;border-radius:6px}.verified-etl .v-page{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-top:12px;font-size:12px}.verified-etl .v-page-controls{display:flex;gap:8px;align-items:center}.verified-etl tr.v-active-row{background:#eff4ff}.database-catalog{margin:0 23px 20px}.database-catalog .table-scroll{max-height:480px}@media(max-width:1050px){.verified-etl .v-grid,.verified-etl .v-stages{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:600px){.verified-etl .v-content{padding:0 12px 15px}.verified-etl .v-current{grid-template-columns:1fr}.verified-etl .v-current dt{margin-top:6px}.verified-etl .v-stages{grid-template-columns:1fr}}
</style>
<script>
(()=>{
 const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const n=value=>value===null||value===undefined?'—':Number(value).toLocaleString('en-US',{maximumFractionDigits:2});
 const bytes=value=>{if(value===null||value===undefined)return '—';value=Number(value);for(const unit of ['B','KiB','MiB','GiB','TiB']){if(value<1024||unit==='TiB')return n(value)+' '+unit;value/=1024;}};
 const labels={inventory:'ZIP inventory',validatingLegacyArtifacts:'Cached JSON verification',decodingAndStructuring:'MLE decoding',profilingAndValidating:'Profile & validate',structuring:'Structure & reconstruct',loading:'ClickHouse write',loadVerifying:'Database read-back',publishing:'Publish',starting:'Starting',paused:'Paused'};
 const inventoryLabels={queued:'Queued',inventoried:'Inventory ready',emptyZip:'Empty ZIP',noMle:'No MLE',failed:'Inventory error'};
 const panels=[];let snapshot=null,busy=false,dbPage=1;
 const pageSize=10;
  for(const [suffix,target] of [['parsing','parsing-view'],['structured','structured-view']]){
   const parent=document.getElementById(target);if(!parent)continue;
   const section=document.createElement('section');section.className='card verified-etl';section.id='verified-etl-'+suffix;
   section.innerHTML='<div class="card-head"><h2>November 1 · MLE processing</h2><a class="btn" href="#structured">Published data</a></div><div class="v-content"><div class="v-status" role="status">Loading live status…</div><div class="v-grid"></div><div class="v-stages" aria-label="Processing steps"></div><dl class="v-current"></dl><div class="v-resource v-note"></div><details class="v-queue" '+(suffix==='parsing'?'open':'')+'><summary>ZIP queue</summary><div class="v-tools"><input class="v-search" aria-label="Search ZIP queue" placeholder="Search ZIP name"><select class="v-filter" aria-label="Filter ZIP queue"><option value="all">All ZIPs</option><option value="active">Current ZIP</option><option value="queued">Awaiting inventory</option><option value="inventoried">Inventory ready</option><option value="failed">Inventory errors</option></select></div><div class="table-scroll"><table><thead><tr><th>Hourly ZIP</th><th>Status</th><th>MLE references</th><th>ZIP size</th><th>Inventory updated</th></tr></thead><tbody class="v-queue-body"></tbody></table></div><div class="v-page"><span class="v-page-note"></span><div class="v-page-controls"><button class="btn" data-page="first">First</button><button class="btn" data-page="prev">Previous</button><span class="v-page-number"></span><button class="btn" data-page="next">Next</button><button class="btn" data-page="last">Last</button></div></div></details><details><summary>Review & errors</summary><div class="v-review table-scroll"></div></details></div>';
   parent.prepend(section);const panel={section,page:1};panels.push(panel);
   const redraw=()=>{panel.page=1;renderQueue(panel);};section.querySelector('.v-search').addEventListener('input',redraw);section.querySelector('.v-filter').addEventListener('change',redraw);
   section.addEventListener('click',event=>{const button=event.target.closest('[data-page]');if(!button)return;panel.page=button.dataset.page==='first'?1:button.dataset.page==='last'?panel.pages:panel.page+(button.dataset.page==='next'?1:-1);renderQueue(panel);});
 }
 function renderQueue(panel){
   if(!snapshot)return;const section=panel.section,search=section.querySelector('.v-search').value.toLowerCase(),filter=section.querySelector('.v-filter').value;
   const rows=((snapshot.queue||{}).rows||[]).filter(row=>(!search||row.name.toLowerCase().includes(search))&&(filter==='all'||(filter==='active'?row.active:row.status===filter)));
   panel.pages=Math.max(1,Math.ceil(rows.length/pageSize));panel.page=Math.min(panel.pages,Math.max(1,panel.page));const start=(panel.page-1)*pageSize;
   section.querySelector('.v-queue-body').innerHTML=rows.slice(start,start+pageSize).map(row=>'<tr class="'+(row.active?'v-active-row':'')+'"><td title="'+esc(row.sourcePath)+'">'+esc(row.name)+'</td><td>'+esc(row.active?'Processing':inventoryLabels[row.status]||row.status)+(row.error?'<span class="cell-sub">'+esc(row.error)+'</span>':'')+'</td><td>'+n(row.mleRefs)+'</td><td>'+bytes(row.sourceBytes)+'</td><td>'+esc(row.updatedAt||'—')+'</td></tr>').join('')||'<tr><td colspan="5">'+esc(snapshot.queueError?'Queue unavailable':'No matching ZIPs')+'</td></tr>';
   section.querySelector('.v-page-note').textContent=n(rows.length)+' ZIPs · 10 per page'+(rows.length?' · '+n(start+1)+'–'+n(Math.min(start+pageSize,rows.length)):'');section.querySelector('.v-page-number').textContent=n(panel.page)+' / '+n(panel.pages);
   for(const button of section.querySelectorAll('[data-page]'))button.disabled=['first','prev'].includes(button.dataset.page)?panel.page===1:panel.page===panel.pages;
 }
 function renderDatabase(){
   const host=document.getElementById('database-catalog-body');if(!host||!snapshot)return;const tables=(snapshot.database||{}).tables||[],pages=Math.max(1,Math.ceil(tables.length/10));dbPage=Math.max(1,Math.min(dbPage,pages));
   host.innerHTML=tables.slice((dbPage-1)*10,dbPage*10).map(t=>'<tr><td>'+esc(t.table)+'</td><td>'+n(t.rows)+'</td><td>'+bytes(t.bytesOnDisk)+'</td><td>'+n(t.activeParts)+'</td></tr>').join('')||'<tr><td colspan="4">No table statistics</td></tr>';
   document.getElementById('database-catalog-state').textContent='TeslaProduct · '+n(tables.length)+' tables · '+bytes((snapshot.database||{}).bytesOnDisk)+' · '+(snapshot.checkedAt||'—');
   document.getElementById('database-catalog-page').textContent=dbPage+' / '+pages;
   for(const b of document.querySelectorAll('[data-db-page]'))b.disabled=b.dataset.dbPage==='prev'?dbPage===1:dbPage===pages;
 }
 const reviewDialog=document.createElement('dialog');reviewDialog.id='mle-source-review';
 reviewDialog.innerHTML='<div class="dialog-head"><h3>Source ZIP & validation evidence</h3><button class="btn" id="mle-review-close">Close</button></div><div class="dialog-body"><pre class="structured-json" id="mle-review-content"></pre></div>';
 document.body.append(reviewDialog);document.getElementById('mle-review-close').addEventListener('click',()=>reviewDialog.close());
 document.addEventListener('click',async event=>{const button=event.target.closest('[data-review-uid]');if(!button)return;
  const output=document.getElementById('mle-review-content');output.textContent='Loading source evidence…';reviewDialog.showModal();
  try{const response=await fetch('/api/structured/review?'+new URLSearchParams({fileUid:button.dataset.reviewUid,page:'1'}),{cache:'no-store'});const data=await response.json();if(!response.ok)throw new Error(data.error||'Query failed');output.textContent=JSON.stringify(data,null,2);}catch(error){output.textContent=error.message;}
 });
 document.addEventListener('click',event=>{const button=event.target.closest('[data-db-page]');if(button){dbPage+=button.dataset.dbPage==='next'?1:-1;renderDatabase();}});
 function render(data){
   snapshot=data;window.MLEVerifiedMonitor=data;updateFileParserProgress(data.fileProgress,data.fileProgressError);
   const etl=data.etl||{},counts=data.counts||etl.counts||{},db=data.database||{},process=data.process||{},queue=data.queue||{},session=etl.sessionCounts||{},stages=Object.fromEntries((data.sessionStageTotals||[]).map(s=>[s.stage,s]));
   const age=data.checkedAt?Math.max(0,(Date.now()-Date.parse(data.checkedAt))/1000):null;
   const active=process.alive&&age!==null&&age<35;
   const currentStage=etl.stage||'starting';const stepKeys=['queue','inventory','decode','profilingAndValidating','structuring','loading','loadVerifying','publishing'];
   const activeKey=['validatingLegacyArtifacts','decodingAndStructuring'].includes(currentStage)?'decode':currentStage;
   const cards=[['Source ZIPs',queue.zipTotal??etl.zipTotal],['Awaiting ZIP inventory',queue.zipAwaitingInventory],['Identified MLE',queue.identifiedMle],['Pending current rules',queue.pendingCurrentRules],['Published MLE',data.publishedContentCount??counts.published],['Awaiting review',counts.hold||0],['Rejected',counts.reject||0],['Processing errors',counts.failed||0]];
   const finished=key=>(stages[key]||{}).units||0;
   const duration=key=>(stages[key]||{}).elapsedSec||0;
   const stepData=[
    ['Queue',n(queue.zipTotal??etl.zipTotal)+' ZIPs','Awaiting inventory '+n(queue.zipAwaitingInventory),''],
    ['ZIP inventory',n(queue.inventoriedZips)+' inventoried','Visited this run '+n(etl.packagesVisited),''],
    ['Decode / cached verification',n((session.reusedParquet||0)+(session.decodedMle||0))+' MLE','Decoded '+n(session.decodedMle||0)+' · Cache verified '+n(session.reusedParquet||0),n(etl.decodeMBps||0)+' MB/s'],
    ['Profile & validate',n(finished('profilingAndValidating'))+' completed attempts',n(duration('profilingAndValidating'))+' s',''],
    ['Structure & reconstruct',n(finished('structuring'))+' completed attempts',n(duration('structuring'))+' s',''],
    ['ClickHouse write',n(etl.businessInsertRows||0)+' physical rows',n(etl.businessInsertRowsPerSec||0)+' rows/s · '+n(etl.businessInsertMBps||0)+' MB/s',n(duration('loading'))+' s'],
    ['Database read-back',n(finished('loadVerifying'))+' completed attempts',n(duration('loadVerifying'))+' s',''],
    ['Publish',n(data.publishedContentCount??counts.published??0)+' MLE','This run '+n(session.published||0),n(duration('publishing'))+' s']
   ];
   let chain=[];try{chain=JSON.parse(etl.currentMle||'[]');}catch(error){}
   const currentDetails=[['ZIP',etl.currentPackage||'—'],['MLE',chain.map(m=>m.name).join(' → ')||'—'],['Content UID',etl.sourceContentUid||'—'],['Load attempt',etl.loadAttemptUid||'—']];
   for(const panel of panels){const section=panel.section;
    section.querySelector('.v-status').textContent=(labels[currentStage]||currentStage)+' · '+(process.alive?'Worker online':'Worker stopped')+' · Keepalive '+(data.keepaliveEnabled?'on':'off')+' · ClickHouse '+(db.available?'online':'offline')+' · '+(data.checkedAt||'—')+(age>35?' · Delayed':'');
    section.querySelector('.v-grid').innerHTML=cards.map(([label,value])=>'<div class="v-tile"><div class="v-label">'+esc(label)+'</div><div class="v-number">'+n(value)+'</div></div>').join('');
    section.querySelector('.v-stages').innerHTML=stepData.map(([title,value,detail,rate],index)=>'<div class="v-stage '+(active&&activeKey===stepKeys[index]?'active':'')+'" '+(active&&activeKey===stepKeys[index]?'aria-current="step"':'')+'><div class="v-step-head"><span>'+String(index+1).padStart(2,'0')+' → '+esc(title)+'</span><span>'+esc(active&&activeKey===stepKeys[index]?'Running':'')+'</span></div><div class="v-step-value">'+esc(value)+'</div><div class="v-note">'+esc(detail)+'</div>'+(rate?'<div class="v-note">'+esc(rate)+'</div>':'')+'</div>').join('');
    section.querySelector('.v-current').innerHTML=currentDetails.map(([key,value])=>'<dt>'+esc(key)+'</dt><dd>'+esc(value)+'</dd>').join('');
    section.querySelector('.v-resource').textContent='Elapsed '+n(etl.sessionElapsedSec)+' s · RSS '+bytes(process.rssBytes)+' · CPU '+n(process.cpuPercent)+'% · Free '+bytes(data.freeBytes)+' · '+(etl.toolVersion||'');
    const issues=data.recentIssues||[];section.querySelector('.v-review').innerHTML=issues.length?'<table><thead><tr><th>MLE content</th><th>Status</th><th>Rule / error</th><th>Updated</th></tr></thead><tbody>'+issues.map(item=>'<tr><td title="'+esc(item.sourceContentUid)+'">'+esc((item.sourceContentUid||'').slice(0,16))+'…<br><button class="btn" data-review-uid="'+esc(item.sourceContentUid)+'">Source ZIP / evidence</button></td><td>'+esc(item.status)+'</td><td>'+esc(item.error||'—')+'</td><td>'+esc(item.updatedAt||'—')+'</td></tr>').join('')+'</tbody></table>':'<div class="v-note">0 records</div>';
    renderQueue(panel);
   }
   renderDatabase();
 }
 async function poll(){
   if(busy||document.hidden||!/^https?:$/.test(location.protocol))return;busy=true;
   const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),9000);
   try{const response=await fetch('/api/mle-monitor',{cache:'no-store',signal:controller.signal});if(!response.ok)throw new Error('HTTP '+response.status);render(await response.json());}
   catch(error){for(const {section} of panels)section.querySelector('.v-status').textContent='Monitor unavailable · '+error.message;}
   finally{clearTimeout(timer);busy=false;}
 }
 poll();setInterval(poll,10000);document.addEventListener('visibilitychange',()=>{if(!document.hidden)poll();});
})();
</script>
<!-- END VERIFIED MLE MONITOR -->

</body></html>
'''

    markup, scripts = TEMPLATE.split('<script id="dashboard-data"', 1)
    markup = re.sub(r'<p(?: class="subtitle")?>.*?</p>', '', markup, flags=re.S)
    markup = re.sub(r'<div class="remote-note">[^<]*</div>', '', markup)
    markup = re.sub(r'(<div class="table-note">)<span>[^<]*</span>', r'\1', markup)
    markup = markup.replace(' &nbsp; One bar per disk · Label = downloaded / observed total · Conflicting remote sizes excluded from byte totals', '')
    TEMPLATE = markup + '<script id="dashboard-data"' + scripts

    RUNTIME = Path('/data/zip/logs/zip_dashboard')

    def readParsing():
        base=Path('/data/zip/logs/mle_etl_20261101')
        payload=readJson(base/'progress.json',{'connected':False})
        payload['keepaliveEnabled']=bool(readJson(base/'keepalive.json',{}).get('enabled'))
        supervisor=readJson(base/'supervisor.json',{})
        def isParser(pid):
            try:return b'TestDataZIP/mleParser.py' in Path('/proc/'+str(int(pid or 0))+'/cmdline').read_bytes()
            except (OSError,ValueError,TypeError):return False
        payload['processAlive']=isParser(payload.get('pid'))
        payload['supervisorAlive']=isParser(supervisor.get('pid'))
        groups=payload.get('versions',[])
        payload['compatibility']={'toolVersion':payload.get('toolVersion',''),
            'mleVersions':sorted({str(v['mleVersion']) for v in groups if v.get('mleVersion')}),
            'reportVersions':sorted({str(v['reportVersion']) for v in groups if v.get('reportVersion')}),
            'verdict':'Listed versions have successful decode and round-trip samples. Failed files remain separate; version checks are not bypassed.'}
        return payload

    def ensureMleEtl():
        if Path('/data/Database/.mleEtl/clickhouse.json').is_file():return
        base=Path('/data/zip/logs/mle_etl_20261101')
        config=readJson(base/'keepalive.json',{})
        if not config.get('enabled'):return
        python=Path('/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python')
        try:
            result=subprocess.run([str(python),'-B',str(HERE/'mleParser.py'),'status',
                '--runtime',str(base),'--output',config['outputRoot']],
                capture_output=True,text=True,timeout=12)
            payload={'checkedAt':dt.datetime.now(TZ).isoformat(timespec='seconds'),
                'exitCode':result.returncode,'message':(result.stdout+result.stderr)[-1000:]}
        except (OSError,subprocess.TimeoutExpired) as error:
            payload={'checkedAt':dt.datetime.now(TZ).isoformat(timespec='seconds'),'error':str(error)[:300]}
        temp=RUNTIME/('parser_watchdog.'+str(os.getpid())+'.tmp')
        temp.write_text(json.dumps(payload,ensure_ascii=False))
        os.replace(temp,RUNTIME/'parser_watchdog.json')

    def parserKeepaliveLoop(stop):
        while not stop.is_set():
            try:ensureMleEtl()
            except Exception as error:print('Parser keepalive check failed:',type(error).__name__,flush=True)
            stop.wait(30)

    DEFAULT_BIND = '10.22.24.122'

    DEFAULT_PORT = 18084

    REFRESH_SECONDS = 60

    NAS_ROOT = Path('/mnt/HDZipPackage')

    NAS_EXPECTED_SOURCE = '10.23.200.238:/volume1/LogsAndReports'

    BASE = Path('/data/zip/logs/november_full_download_20261106')

    ROOT = Path('/data/zip')

    TZ = dt.timezone(dt.timedelta(hours=8))

    START = '2026-10-01'

    def readJson(path, default=None):
        try:
            return json.loads(Path(path).read_text())
        except (FileNotFoundError, ValueError, PermissionError):
            return default

    def previous():
        if not OUTPUT.exists():
            return None
        match = re.search(r'<script id="dashboard-data" type="application/json">(.*?)</script>', OUTPUT.read_text(), re.S)
        return json.loads(match.group(1)) if match else None

    def dayOf(name):
        # Keep cross-month ZIPs in the ending month, as in the existing November
        # reconciliation; otherwise use the first timestamp. Count each name once.
        stamps = re.findall(r'_(20\d{8})(?=_|\.zip)', name)
        if not stamps:
            return None
        month = max(x[:6] for x in stamps)
        raw = next(x[:8] for x in stamps if x.startswith(month))
        try:
            return dt.datetime.strptime(raw, '%Y%m%d').date().isoformat()
        except ValueError:
            return None

    def collectRemote():
        # Reuse the deployed, read-only FTP directory scanner in memory, broadening
        # its filename filter to October onward. Do not invoke its main/commit_plan.
        source = (BASE / 'controller.py').read_text()
        old = "if '_202611' not in line or not line.lower().endswith('.zip'):continue"
        assert source.count(old) == 1, 'FTP collector changed; review the filter before continuing'
        source = source.replace(old, "if not re.search(r'_(20\\d{8})(?:_|\\.zip)',line) or not line.lower().endswith('.zip'):continue")
        scope = {'__name__': 'dashboard_readonly_inventory', '__file__': str(BASE / 'controller.py')}
        exec(compile(source, str(BASE / 'controller.py'), 'exec'), scope)
        return scope['remote_inventory'](), scope['ROOTS']

    def collectLocal(root=None):
        root=Path(root or ROOT)
        names = collections.defaultdict(list)
        def fail(error):
            raise error
        sites = list(root.glob('*_1h_zip'))
        for version_dir in ('_remote_versions','_nas_versions'):
            versions = root / version_dir
            if versions.exists():sites.append(versions)
        for site in sites:
            for folder, dirs, files in os.walk(site, onerror=fail):
                for name in files:
                    if not name.lower().endswith('.zip') or not dayOf(name):
                        continue
                    p = Path(folder) / name
                    if p.is_symlink():
                        continue
                    try:
                        names[name].append([str(p), p.stat().st_size])
                    except FileNotFoundError:
                        pass  # A temporary file may have been atomically renamed.
        return names


    # Independent local metadata monitoring. No ZIP payload reads or remote probes.
    class LocalMonitor:
        def __init__(self,root=None,runtime=None,snapshotReader=None,seedPaths=None):
            self.root=Path(root or ROOT)
            self.runtime=Path(runtime or RUNTIME/'local_monitor')
            self.snapshotReader=snapshotReader or previous
            self.seedPaths=seedPaths if seedPaths is not None else [
                RUNTIME/'backups/english_20261112_215329/zipDownloadDashboard.html',
                RUNTIME/'backups/calendarRange_20261116_094828/dashboard.before.html']
            self.lock=threading.Lock()
            self.stop=threading.Event()
            self.thread=None
            self.payload=readJson(self.runtime/'latest.json',{})
            self.error=None
            self.rootDevice=self.payload.get('rootDevice')
        def connection(self):
            import sqlite3
            self.runtime.mkdir(parents=True,exist_ok=True)
            db=sqlite3.connect(self.runtime/'history.sqlite',timeout=15)
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS history(name TEXT PRIMARY KEY,day TEXT NOT NULL,a TEXT NOT NULL,b TEXT NOT NULL,everLocal INTEGER NOT NULL,lastLocal TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
            return db
        def ingestSnapshot(self,db,data):
            if not data:return
            for f in data.get('files',[]):
                old=db.execute('SELECT a,b,everLocal,lastLocal FROM history WHERE name=?',(f[0],)).fetchone()
                old=old or ('[]','[]',0,'[]')
                a=json.dumps(f[3]) if f[3] else old[0]
                b=json.dumps(f[4]) if f[4] else old[1]
                local=json.dumps(sorted({p[1] for p in f[5]})) if f[5] else old[3]
                db.execute('INSERT INTO history VALUES(?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET day=excluded.day,a=excluded.a,b=excluded.b,everLocal=MAX(history.everLocal,excluded.everLocal),lastLocal=CASE WHEN history.lastLocal=\'[]\' THEN excluded.lastLocal ELSE history.lastLocal END',
                           (f[0],f[1],a,b,int(bool(f[5])) or old[2],local))
        def scan(self):
            device=self.root.stat().st_dev
            if self.rootDevice is not None and device!=self.rootDevice:
                raise RuntimeError('Local filesystem changed; retaining the previous observation')
            if self.root==ROOT and not Path('/data').is_mount():
                raise RuntimeError('/data mount unavailable; retaining the previous observation')
            data=self.snapshotReader() or {}
            local=collectLocal(self.root)
            stamp=dt.datetime.now(TZ).isoformat(timespec='seconds')
            db=self.connection()
            try:
                with db:
                    initialized=db.execute("SELECT value FROM meta WHERE key='initialized'").fetchone()
                    if not initialized:
                        seeds=[]
                        for path in self.seedPaths:
                            try:
                                match=re.search(r'<script id="dashboard-data" type="application/json">(.*?)</script>',Path(path).read_text(),re.S)
                                if match:seeds.append(json.loads(match.group(1)))
                            except (OSError,ValueError):continue
                        for seed in sorted(seeds,key=lambda d:d.get('generated_at','')):self.ingestSnapshot(db,seed)
                        self.ingestSnapshot(db,data)
                        db.execute("INSERT INTO meta VALUES('initialized',?)",(stamp,))
                    previousRemote=db.execute("SELECT value FROM meta WHERE key='remoteAt'").fetchone()
                    remoteAt=data.get('generated_at')
                    if remoteAt and (not previousRemote or remoteAt>previousRemote[0]):
                        self.ingestSnapshot(db,data)
                        db.execute("INSERT INTO meta VALUES('remoteAt',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(remoteAt,))
                    for name,paths in local.items():
                        day=dayOf(name)
                        if not day or day<START:continue
                        sizes=json.dumps(sorted({p[1] for p in paths}))
                        db.execute("INSERT INTO history VALUES(?,?,'[]','[]',1,?) ON CONFLICT(name) DO UPDATE SET everLocal=1,lastLocal=excluded.lastLocal WHERE history.everLocal=0 OR history.lastLocal<>excluded.lastLocal",(name,day,sizes))
                history=list(db.execute('SELECT name,day,a,b,everLocal,lastLocal FROM history'))
            finally:db.close()
            current={f[0]:f for f in data.get('files',[])}
            days={}
            fields=('remoteA','remoteB','remoteUnique','localFiles','localBytes','localCopies','matched','pending','mismatch','conflict','retained','absent','historicalRemote','remoteABytes','remoteBBytes','remoteBytes','matchedBytes','pendingBytes','localUnlisted','localUnlistedBytes','localReview','localReviewBytes')
            sourceFields=('totalFiles','totalBytes','matchedFiles','matchedBytes','unlistedFiles','unlistedMatchedFiles','conflicts')
            absent=[]
            for name,day,rawA,rawB,everLocal,lastSizes in history:
                if day>dt.datetime.now(TZ).date().isoformat():continue
                if day not in days:
                    days[day]=dict(day=day,**dict.fromkeys(fields,0),sourceReconciliation={s:dict.fromkeys(sourceFields,0) for s in ('A','B','combined')})
                row=days[day]
                f=current.get(name)
                a=f[3] if f else []
                b=f[4] if f else []
                sizes=set(a+b)
                paths=local.get(name,[])
                historyA,historyB=json.loads(rawA),json.loads(rawB)
                historicalSizes=set(historyA+historyB)
                known=bool(historicalSizes)
                for source,listed,observed in (('A',a,historyA),('B',b,historyB),('combined',sizes,historicalSizes)):
                    if not observed:continue
                    side=row['sourceReconciliation'][source]
                    side['totalFiles']+=1
                    side['unlistedFiles']+=not listed
                    if len(historicalSizes)>1:
                        side['conflicts']+=1
                        continue
                    expectedBytes=next(iter(observed))
                    side['totalBytes']+=expectedBytes
                    if any(size==expectedBytes for _,size in paths):
                        side['matchedFiles']+=1
                        side['matchedBytes']+=expectedBytes
                        side['unlistedMatchedFiles']+=not listed
                row['historicalRemote']+=known
                row['remoteA']+=bool(a);row['remoteB']+=bool(b);row['remoteUnique']+=bool(sizes)
                row['remoteABytes']+=a[0] if len(a)==1 else 0
                row['remoteBBytes']+=b[0] if len(b)==1 else 0
                row['remoteBytes']+=next(iter(sizes)) if len(sizes)==1 else 0
                if paths:
                    row['localFiles']+=1;row['localCopies']+=len(paths)
                    selected=next((p[1] for p in paths if p[1] in sizes),paths[0][1])
                    row['localBytes']+=selected
                    row['retained']+=known and not sizes
                    if not sizes:
                        row['localUnlisted']+=1;row['localUnlistedBytes']+=selected
                    elif len(sizes)>1 or not any(p[1] in sizes for p in paths):
                        row['localReview']+=1;row['localReviewBytes']+=selected
                if len(sizes)>1:row['conflict']+=1
                elif sizes:
                    match=any(p[1] in sizes for p in paths)
                    row['matched']+=match
                    row['matchedBytes']+=next(iter(sizes)) if match else 0
                    row['pending']+=not match
                    row['pendingBytes']+=next(iter(sizes)) if not match else 0
                    row['mismatch']+=bool(paths) and not match
                if everLocal and not paths:
                    row['absent']+=1
                    absent.append({'name':name,'day':day,'lastObservedSizes':json.loads(lastSizes)})
            disk=shutil.disk_usage(self.root)
            totals={k:sum(d[k] for d in days.values()) for k in fields}
            payload={'checkedAt':stamp,'remoteSnapshotAt':data.get('generated_at'),'root':str(self.root),'rootDevice':device,
                     'scanSeconds':30,'totals':totals,'days':sorted(days.values(),key=lambda d:d['day']),
                     'zipFiles':sorted([[name,dayOf(name),paths] for name,paths in local.items()
                                        if dayOf(name) and START<=dayOf(name)<=dt.datetime.now(TZ).date().isoformat()],
                                       key=lambda row:(row[1],row[0])),
                     'absentFiles':sorted(absent,key=lambda d:(d['day'],d['name'])),'disk':dict(total=disk.total,used=disk.used,free=disk.free),
                     'method':'ZIP metadata only; same filename and byte size do not establish CRC/content integrity.',
                     'migration':readJson(Path('/data/zip/logs/octoberRelocation_20261118/status.json'),{}) if self.root==ROOT else {}}
            temp=self.runtime/'latest.json.tmp'
            temp.write_text(json.dumps(payload,ensure_ascii=False,separators=(',',':')))
            os.replace(temp,self.runtime/'latest.json')
            with self.lock:self.payload=payload;self.error=None;self.rootDevice=device
            return payload
        def read(self):
            with self.lock:
                return {**self.payload,'error':self.error,'localRefreshSeconds':30}
        def run(self):
            while not self.stop.is_set():
                try:self.scan()
                except Exception as error:
                    with self.lock:self.error=type(error).__name__+': '+str(error)[:250]
                self.stop.wait(30)
        def start(self):
            self.thread=threading.Thread(target=self.run,name='local-zip-monitor',daemon=True)
            self.thread.start()

    PROBE = r'''
import json,time,os
from pathlib import Path
job=Path(JOB)
iface=IFACE

def load(p):
 try:return json.loads(p.read_text())
 except (OSError,ValueError):return {}
def number(p):
 try:return int(Path(p).read_text().strip())
 except (OSError,ValueError):return None
def process(p):
 try:
  pid=int(p.read_text().strip());return {'pid':pid,'alive':Path('/proc/'+str(pid)).exists()}
 except (OSError,ValueError):return {'pid':None,'alive':False}
def rx():return number('/sys/class/net/'+iface+'/statistics/rx_bytes')
def transferred():
 total=0
 for p in Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:
   if (p/'comm').read_text().strip()!='lftp':continue
   worker=process(job/'runtime/worker.pid')['pid']
   parent=int(next(x.split(':')[1] for x in (p/'status').read_text().splitlines() if x.startswith('PPid:')))
   if parent!=worker:continue
   lines=(p/'io').read_text().splitlines()
   total+=int(next(x.split(':')[1] for x in lines if x.startswith('wchar:')))
  except (OSError,StopIteration,ValueError):pass
 return total
r0=rx();b0=transferred();t0=time.monotonic();time.sleep(6);elapsed=time.monotonic()-t0
r1=rx();b1=transferred()
s=load(job/'runtime/state.json')
print(json.dumps({'state':s,'worker':process(job/'runtime/worker.pid'),'supervisor':process(job/'runtime/supervisor.pid'),'interface':iface,'link_mbps':number('/sys/class/net/'+iface+'/speed'),'link_up':number('/sys/class/net/'+iface+'/carrier'),'nic_rx_mbps':(r1-r0)/elapsed/1e6 if r1 is not None and r0 is not None and r1>=r0 else None,'download_mbps':(b1-b0)/elapsed/1e6 if b1>=b0 else None,'sample_seconds':elapsed,'sampled_at':time.strftime('%Y-%m-%d %H:%M:%S')}))
'''

    def collectTask(host, iface, job):
        code = PROBE.replace('JOB', repr(job)).replace('IFACE', repr(iface))
        if host == '10.22.24.110':
            # The direct downloader exposes its durable range progress.
            path = Path(job) / 'runtime/state.json'
            a = readJson(path, {})
            t = time.monotonic()
            command = ['python3', '-c', code]
        else:
            command = ['ssh', '-oBatchMode=yes', '-oStrictHostKeyChecking=yes', '-oConnectTimeout=10', 'tesla_pde@'+host, 'python3 -c '+shlex.quote(code)]
        try:
            p = subprocess.run(command, capture_output=True, text=True, timeout=30)
            if p.returncode:
                return {'host': host, 'error': 'Unable to read task status', 'interface': iface}
            data = json.loads(p.stdout)
            if host == '10.22.24.110':
                b = readJson(path, {})
                elapsed = time.monotonic() - t
                if a.get('current') == b.get('current') and 'downloaded_bytes' in a and 'downloaded_bytes' in b and b['downloaded_bytes'] >= a['downloaded_bytes']:
                    data['download_mbps'] = (b['downloaded_bytes'] - a['downloaded_bytes']) / elapsed / 1e6
                else:
                    data['download_mbps'] = None
                data['state'] = b
            manifest = readJson(BASE / (host.rsplit('.', 1)[1]+'_manifest.json'), {})
            files = manifest.get('files', [])
            pending = []
            for item in files:
                target = Path(item['target_path'])
                try:
                    done = target.is_file() and target.stat().st_size == item['expected_bytes']
                except FileNotFoundError:
                    done = False
                if not done:
                    pending.append(item)
            data.update(host=host, manifest_at=manifest.get('created_at'), assigned_count=len(files), remaining_count=len(pending), remaining_bytes=sum(x['expected_bytes'] for x in pending), completed_in_manifest=len(files)-len(pending), phase=manifest.get('phase'))
            return data
        except (subprocess.TimeoutExpired, ValueError, OSError):
            return {'host': host, 'interface': iface, 'error': 'Status collection timed out or is unavailable'}

    def scanNas():
        started=dt.datetime.now(TZ).isoformat(timespec='seconds')
        mounts=[]
        for line in Path('/proc/mounts').read_text().splitlines():
            parts=line.split()
            if len(parts)>2 and parts[1]==str(NAS_ROOT):mounts.append(parts)
        if not any(x[0]==NAS_EXPECTED_SOURCE and x[2].startswith('nfs') for x in mounts):
            raise RuntimeError('NAS mount unavailable')
        active_days=3
        try:
            pid=int(Path('/data/zip/logs/hd_zip_land_copy.pid').read_text())
            args=Path('/proc/'+str(pid)+'/cmdline').read_bytes().decode().split('\0')
            if '--days' in args:active_days=max(1,int(args[args.index('--days')+1]))
        except (OSError,ValueError,IndexError):pass
        today=dt.datetime.now(TZ).date();day=dt.date.fromisoformat(START);rows={}
        while day<=today:
            key=day.isoformat();rows[key]={'day':key,'total':0,'total_bytes':0,'matched':0,'matched_bytes':0,'missing':0,'missing_bytes':0,'mismatch':0,'mismatch_bytes':0,'empty':0,'unreadable':0,'unknown_source_bytes':0,'remaining':0,'remaining_bytes':0,'partial':False,'stale':False,'directory_errors':[],'checked_at':started,'in_task_scope':day>=today-dt.timedelta(days=active_days-1)};day+=dt.timedelta(days=1)
        with os.scandir(NAS_ROOT) as entries:
            sites=sorted([Path(e.path) for e in entries if e.name.endswith('_1h_zip') and e.is_dir()],key=str)
        for site in sites:
            for key,row in rows.items():
                folder=site/key[:4]/key[5:7]/key[8:10]
                try:
                    with os.scandir(folder) as entries:files=list(entries)
                except FileNotFoundError:continue
                except OSError as error:
                    row['partial']=True;row['directory_errors'].append({'path':str(folder),'errno':error.errno});continue
                for entry in files:
                    name=entry.name;lower=name.lower()
                    if name.startswith('.') or not lower.endswith('.zip') or '.part.' in lower or '.partial.' in lower:continue
                    try:source=entry.stat()
                    except FileNotFoundError:continue
                    except OSError:
                        row['total']+=1;row['unreadable']+=1;row['unknown_source_bytes']+=1;continue
                    if not stat.S_ISREG(source.st_mode):continue
                    size=source.st_size;row['total']+=1;row['total_bytes']+=size
                    if size<=0:row['empty']+=1;continue
                    local=ROOT/site.name/key[:4]/key[5:7]/key[8:10]/name
                    try:target=local.stat()
                    except FileNotFoundError:
                        row['missing']+=1;row['missing_bytes']+=size;continue
                    except OSError:
                        row['unreadable']+=1;continue
                    if not stat.S_ISREG(target.st_mode):row['missing']+=1;row['missing_bytes']+=size
                    elif target.st_size==size:row['matched']+=1;row['matched_bytes']+=size
                    else:row['mismatch']+=1;row['mismatch_bytes']+=size
        for row in rows.values():
            row['remaining']=row['total']-row['matched'];row['remaining_bytes']=row['total_bytes']-row['matched_bytes']
            assert row['total']==row['matched']+row['missing']+row['mismatch']+row['empty']+row['unreadable']
        return {'ok':True,'source_root':str(NAS_ROOT),'destination_root':str(ROOT),'source':NAS_EXPECTED_SOURCE,'active_days':active_days,'checked_at':dt.datetime.now(TZ).isoformat(timespec='seconds'),'started_at':started,'days':list(rows.values()),'error':None}

    def collectNas(old=None):
        old=old or {}
        try:
            child=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--nas-scan'],capture_output=True,text=True,timeout=45)
            if child.returncode:raise RuntimeError('NAS scan failed')
            data=json.loads(child.stdout)
            previous_days={x['day']:x for x in old.get('days',[])}
            for i,row in enumerate(data['days']):
                if row['partial'] and row['day'] in previous_days:
                    kept=dict(previous_days[row['day']]);kept.update(stale=True,last_attempt=row['checked_at'],directory_errors=row['directory_errors'],in_task_scope=row['in_task_scope']);data['days'][i]=kept
            return data
        except (subprocess.TimeoutExpired,ValueError,OSError,RuntimeError):
            kept=dict(old);kept.update(ok=False,error='NAS read failed or timed out; retaining the previous data',last_attempt=dt.datetime.now(TZ).isoformat(timespec='seconds'))
            return kept

    def collectCopy(sample_seconds=0):
        log = Path('/data/zip/logs/hd_zip_land_copy.log')
        alive = []
        for p in Path('/proc').iterdir():
            if not p.name.isdigit():
                continue
            try:
                cmd = (p/'cmdline').read_bytes().split(b'\0')
                if any(str(path).encode() in cmd for path in (HERE/'download.py', HERE/'hd_zip_land_copy.py', HERE.parent/'hd_zip_land_copy.py')) and b'--worker' in cmd:
                    alive.append(int(p.name))
            except (OSError, PermissionError):
                pass
        recent = []
        if log.exists():
            with log.open('rb') as f:
                f.seek(max(0, log.stat().st_size-24000))
                recent = [s for s in f.read().decode(errors='replace').splitlines() if ' copied ' in s][-5:]
        def written(pid):
            try:
                return int(next(line.split(':')[1] for line in Path('/proc/'+str(pid)+'/io').read_text().splitlines() if line.startswith('write_bytes:')))
            except (OSError,StopIteration,ValueError):return None
        rate=None
        if alive and sample_seconds:
            begin=written(alive[0]);t=time.monotonic();time.sleep(sample_seconds);end=written(alive[0]);elapsed=time.monotonic()-t
            if begin is not None and end is not None and end>=begin:rate=(end-begin)/elapsed/1e6
        current=None;current_bytes=None;expected_bytes=None;process_state=None
        for pid in alive:
            try:
                process_state=next(x.split(':',1)[1].strip() for x in Path('/proc/'+str(pid)+'/status').read_text().splitlines() if x.startswith('State:'))
                for fd in Path('/proc/'+str(pid)+'/fd').iterdir():
                    try:
                        path=Path(os.readlink(fd));suffix='.partial.'+str(pid)
                        if not path.name.endswith(suffix):continue
                        final=path.with_name(path.name[:-len(suffix)]);relative=final.relative_to(ROOT);current=str(relative);current_bytes=fd.stat().st_size
                        try:expected_bytes=(NAS_ROOT/relative).stat().st_size
                        except OSError:pass
                        break
                    except (OSError,ValueError):continue
            except (OSError,StopIteration):pass
        return {'alive': bool(alive), 'pids': alive, 'interface': 'eno8303', 'source': '10.23.200.238:/volume1/LogsAndReports', 'destination': '/data/zip', 'recent': recent,'write_mbps':rate,'sample_seconds':sample_seconds,'current':current,'current_bytes':current_bytes,'expected_bytes':expected_bytes,'process_state':process_state,'parallel':readJson(Path('/data/zip/logs/nas_live_copy_20261109/state.json'),{})}

    def collect():
        started = dt.datetime.now(TZ).isoformat(timespec='seconds')
        old = previous() or {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=7) as pool:
            rf = pool.submit(collectRemote)
            lf = pool.submit(collectLocal)
            nf = pool.submit(collectNas,old.get('copy',{}).get('nas',{}))
            cf = pool.submit(collectCopy,6)
            task_futures = [pool.submit(collectTask, *x) for x in [
                ('10.22.24.110', 'eno8403', '/data/zip/logs/november_second_port_20261109'),
                ('10.22.24.123', 'ens255f1', '/home/tesla_pde/november_full_download_20261106'),
                ('10.22.24.128', 'enp3s0', '/home/tesla_pde/november_full_download_20261106')]]
            (remote, not_found), roots = rf.result()
            local = lf.result()
            tasks = [f.result() for f in task_futures]
            copy=cf.result();copy['nas']=nf.result()
        old_files = {x[0]: x for x in old.get('files', [])}
        end = dt.datetime.now(TZ).date().isoformat()
        files = []
        # Schema: name,day,status,A_bytes,B_bytes,local_paths,remote_paths,last_seen_remote.
        # All status groups are retained, including previously observed remote entries.
        for name in sorted(set(remote) | set(local) | set(old_files)):
            day = dayOf(name)
            if not day or not START <= day <= end:
                continue
            values = remote.get(name, [])
            loc = sorted(local.get(name, []))
            a = sorted(set(x['bytes'] for x in values if x['path'].startswith(roots['A']+'/')))
            b = sorted(set(x['bytes'] for x in values if x['path'].startswith(roots['B']+'/')))
            sizes = set(a+b)
            if len(sizes)>1:
                status = 'conflict'
            elif len(sizes)==1:
                expected = next(iter(sizes))
                status = 'matched' if any(x[1] == expected for x in loc) else ('mismatch' if loc else 'missing')
            else:
                status = 'local_only' if loc else 'inactive'
            last_seen = started if values else (old_files.get(name, [None]*8)[7] if name in old_files else None)
            paths = sorted(set(x['path'] for x in values))
            if not paths and name in old_files:
                paths = old_files[name][6]
            files.append([name, day, status, a, b, loc, paths, last_seen])
        d = {'schema_version':1, 'title':'ZIP download overview', 'started_at':started, 'generated_at':dt.datetime.now(TZ).isoformat(timespec='seconds'), 'timezone':'Asia/Shanghai', 'start_date':START, 'end_date':end, 'roots':roots, 'local_root':str(ROOT), 'not_found_directories':not_found, 'files':files, 'tasks':tasks, 'copy':copy, 'plan':readJson(BASE/'plan.json', {}), 'parsing':readParsing()}
        validate(d)
        return d

    def validate(d):
        assert len({x[0] for x in d['files']}) == len(d['files']), 'duplicate filenames'
        for x in d['files']:
            assert len(x)==8
            sizes=set(x[3]+x[4])
            if x[2]=='matched':
                assert len(sizes)==1 and any(v[1]==next(iter(sizes)) for v in x[5])
            if x[2]=='missing':
                assert len(sizes)==1 and not x[5]
            if x[2]=='mismatch':
                assert len(sizes)==1 and x[5] and all(v[1]!=next(iter(sizes)) for v in x[5])
            if x[2] in ('inactive','local_only'):
                assert not sizes

    def render(d):
        d['parsing']=readParsing()
        validate(d)
        assert TEMPLATE.count('__DASHBOARD_DATA__') == 1
        payload=json.dumps(d,ensure_ascii=False,separators=(',',':')).replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
        html=TEMPLATE.replace('__DASHBOARD_DATA__',payload)
        temp=OUTPUT.with_suffix('.html.tmp.'+str(os.getpid()))
        temp.write_text(html,encoding='utf-8')
        os.replace(temp,OUTPUT)
        return {'html':str(OUTPUT),'generated_at':d['generated_at'],'file_records':len(d['files']),'statuses':dict(collections.Counter(x[2] for x in d['files'])),'bytes':OUTPUT.stat().st_size}

    class SnapshotStore:
        def __init__(self,data):
            self.lock=threading.Lock()
            self.stop=threading.Event()
            self.thread=None
            self.payload=b''
            self.compressed=b''
            self.status={'refreshing':False,'error':None,'refresh_seconds':REFRESH_SECONDS,'last_success':None,'revision':None}
            if data:
                self.commit(data)
        def commit(self,data):
            validate(data)
            payload=json.dumps(data,ensure_ascii=False,separators=(',',':')).encode('utf-8')
            compressed=gzip.compress(payload,compresslevel=3)
            with self.lock:
                self.payload=payload
                self.compressed=compressed
                self.status.update(last_success=data['generated_at'],revision=data['generated_at'],error=None)
        def readStatus(self):
            with self.lock:return dict(self.status)
        def refreshOnce(self):
            with self.lock:self.status['refreshing']=True
            try:
                data=collect()
                render(data)
                self.commit(data)
            except Exception as error:
                with self.lock:self.status['error']='Collection failed; retaining the last successful data'
                print(dt.datetime.now(TZ).isoformat(timespec='seconds'),'refresh failed:',type(error).__name__,flush=True)
            finally:
                with self.lock:self.status['refreshing']=False
        def run(self):
            while not self.stop.is_set():
                started=time.monotonic()
                self.refreshOnce()
                self.stop.wait(max(1,REFRESH_SECONDS-(time.monotonic()-started)))
        def start(self):
            self.thread=threading.Thread(target=self.run,name='dashboard-readonly-collector',daemon=True)
            self.thread.start()

    structuredQuerySlots=threading.BoundedSemaphore(2)
    def queryStructured(route,query):
        kind=route.rsplit('/',1)[-1]
        pageText=query.get('page',['1'])[0]
        if not re.fullmatch(r'[0-9]{1,7}',pageText) or not 1<=int(pageText)<=1000000:raise ValueError('Invalid page')
        if Path('/data/Database/.mleEtl/clickhouse.json').is_file():
            command=['/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python','-B',str(HERE/'download.py'),'dashboardQuery','--kind',kind,'--page',pageText]
        else:
            command=['/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python','-B',str(HERE/'download.py'),'structuredQuery',kind,'--page',pageText]
        if kind in ['tests','review']:
            uid=query.get('fileUid',[''])[0]
            if not re.fullmatch(r'[0-9a-f]{64}',uid):raise ValueError('Invalid fileUid')
            command.extend(['--file-uid',uid])
        if not structuredQuerySlots.acquire(blocking=False):raise RuntimeError('Queries busy; retry shortly')
        try:
            result=subprocess.run(command,capture_output=True,text=True,timeout=22)
            if result.returncode:
                print('Structured query failed:',kind,result.stderr[-500:],flush=True)
                raise RuntimeError('Structured query unavailable')
            return json.loads(result.stdout)
        finally:structuredQuerySlots.release()

    def refreshMleCatalogLoop(stop):
        while not stop.is_set():
            if Path('/data/Database/.mleEtl/clickhouse.json').is_file():
                stop.wait(60);continue
            try:
                output=Path(readJson(Path('/data/zip/logs/mle_etl_20261101/plan.json'),{}).get('outputRoot','/data/zip/mleStructured/2026-11-01'))
                manifest=readJson(output/'catalogManifest.json',{})
                stamp=manifest.get('updatedAt')
                age=(dt.datetime.now(TZ)-dt.datetime.fromisoformat(stamp)).total_seconds() if stamp else 999999
                if age>=300:
                    result=subprocess.run(['/home/tesla_product/.local/share/teslaProduct/venvs/mleEtl/bin/python','-B',str(HERE/'download.py'),'structuredQuery','catalog'],capture_output=True,text=True,timeout=120)
                    if result.returncode:print('Structured catalog refresh failed:',result.stderr[-300:],flush=True)
            except Exception as error:print('Structured catalog refresh:',type(error).__name__,flush=True)
            stop.wait(60)

    class DashboardHandler(BaseHTTPRequestHandler):
        server_version = 'ZIPDashboard/2.0'
        def doHead(self):
            self.respond(head_only=True)
        def doGet(self):
            self.respond()
        # HTTPServer 固定钩子：实现采用驼峰命名，入口保留框架要求的名称。
        do_HEAD = doHead
        do_GET = doGet
        def respond(self,head_only=False):
            route=urllib.parse.urlsplit(self.path).path
            httpStatus=200
            if route=='/healthz':
                body=json.dumps({'service':'zip-download-dashboard','status':'ok','pid':os.getpid(),'snapshot_exists':OUTPUT.is_file(),'api_version':2,'auto_refresh':True,'collector_alive':bool(self.server.store.thread and self.server.store.thread.is_alive())}).encode()
                content_type='application/json; charset=utf-8'
            elif route.startswith('/mle-json/nov01-gc19/'):
                name=route[len('/mle-json/nov01-gc19/'):] or 'index.html'
                if not re.fullmatch(r'(?:index\.html|allMle\.json|manifest\.json|[0-9]{3}_[A-Za-z0-9_.-]+\.json)',name):
                    self.send_error(404,'Not found');return
                base=Path('/data/zip/mleStructured/2026-11-01/sampleJson/nov01-gc19').resolve()
                path=(base/name).resolve()
                if path.parent!=base:
                    self.send_error(404,'Not found');return
                try:body=path.read_bytes()
                except (FileNotFoundError,IsADirectoryError):
                    self.send_error(404,'Not found');return
                content_type='text/html; charset=utf-8' if name.endswith('.html') else 'application/json; charset=utf-8'
            elif route in ('/api/structured/files','/api/structured/tests','/api/structured/review'):
                try:payload=queryStructured(route,urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query))
                except ValueError as error:httpStatus=400;payload={'error':str(error)}
                except (OSError,RuntimeError,subprocess.TimeoutExpired,ValueError):httpStatus=503;payload={'error':'Data query is temporarily unavailable. Please retry.'}
                body=json.dumps(payload,ensure_ascii=False).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route=='/api/local-monitor':
                payload=self.server.localMonitor.read()
                if not payload.get('checkedAt'):httpStatus=503
                body=json.dumps(payload,ensure_ascii=False).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route=='/api/mle-monitor':
                body=json.dumps(readJson(Path('/data/Database/.mleEtl/monitor.json'),{'status':'initializing'}),ensure_ascii=False).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route=='/api/parsing':
                body=json.dumps(readParsing(),ensure_ascii=False).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route in ('/api/live-recovery','/api/live-observation'):
                base=Path('/data/zip/logs/liveZipRecovery_20261116')
                payload={'tasks':readJson(base/'state.json',{}),'observation':readJson(base/'observationReport.json',{})}
                body=json.dumps(payload,ensure_ascii=False).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route=='/api/status':
                body=json.dumps(self.server.store.readStatus()).encode('utf-8')
                content_type='application/json; charset=utf-8'
            elif route=='/api/snapshot':
                with self.server.store.lock:
                    compressed='gzip' in self.headers.get('Accept-Encoding','').lower()
                    body=self.server.store.compressed if compressed else self.server.store.payload
                if not body:
                    self.send_error(503,'Snapshot not available');return
                content_type='application/json; charset=utf-8'
            elif route in ('/','/zipDownloadDashboard.html','/zip_download_dashboard.html'):
                try:body=OUTPUT.read_bytes()
                except FileNotFoundError:
                    self.send_error(503,'Snapshot not available');return
                content_type='text/html; charset=utf-8'
            else:
                self.send_error(404,'Not found');return
            self.send_response(httpStatus)
            self.send_header('Content-Type',content_type)
            self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store')
            self.send_header('X-Content-Type-Options','nosniff')
            if route=='/api/snapshot':
                self.send_header('Vary','Accept-Encoding')
                if compressed:self.send_header('Content-Encoding','gzip')
            self.end_headers()
            if not head_only:
                try:self.wfile.write(body)
                except (BrokenPipeError,ConnectionResetError):pass

    def serve(bind,port):
        RUNTIME.mkdir(parents=True,exist_ok=True)
        with (RUNTIME/'server.lock').open('w') as lock:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                raise SystemExit('Dashboard server is already running')
            if not OUTPUT.exists():
                render(collect())
            with ThreadingHTTPServer((bind,port),DashboardHandler) as httpd:
                httpd.daemon_threads=True
                httpd.localMonitor=LocalMonitor()
                httpd.localMonitor.start()
                httpd.store=SnapshotStore(previous())
                httpd.store.start()
                httpd.parserStop=threading.Event()
                httpd.parserThread=threading.Thread(target=parserKeepaliveLoop,args=(httpd.parserStop,),name='mle-etl-keepalive',daemon=True)
                httpd.parserThread.start()
                httpd.catalogThread=threading.Thread(target=refreshMleCatalogLoop,args=(httpd.parserStop,),name='structured-catalog',daemon=True)
                httpd.catalogThread.start()
                (RUNTIME/'server.pid').write_text(str(os.getpid()))
                print('Dashboard: http://'+bind+':'+str(port)+'/zipDownloadDashboard.html',flush=True)
                try:httpd.serve_forever()
                finally:
                    httpd.localMonitor.stop.set()
                    httpd.store.stop.set()
                    httpd.parserStop.set()
                    (RUNTIME/'server.pid').unlink(missing_ok=True)

    def health(bind,port):
        # Bypass proxy environment variables for this local service probe.
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open('http://'+bind+':'+str(port)+'/healthz',timeout=2) as response:
                return json.load(response).get('service')=='zip-download-dashboard'
        except (OSError,ValueError,urllib.error.URLError):
            return False

    def ensureServing(bind,port):
        RUNTIME.mkdir(parents=True,exist_ok=True)
        ensureMleEtl()
        if Path('/data/Database/.mleEtl/testModsInfo/enabled').is_file():
            try:
                result=subprocess.run(
                    [sys.executable,'-B',str(HERE/'mleParser.py'),'testMods','ensure'],
                    capture_output=True,text=True,timeout=12,
                )
                if result.returncode:print('Test MODS keepalive pending:',result.stderr[-300:])
            except (OSError,subprocess.TimeoutExpired):
                print('Test MODS keepalive retry on next check')
        nas=readJson(RUNTIME/'nas_live_copy.json',{})
        if nas.get('enabled'):
            try:
                result=subprocess.run([sys.executable,'-B',str(HERE/'download.py'),'--nas-live-mode','ensure','--nas-live-base',nas['base']],capture_output=True,text=True,timeout=12)
                if result.returncode:print('NAS monitor keepalive pending:',result.stderr[-300:])
            except (OSError,subprocess.TimeoutExpired):print('NAS monitor keepalive retry on next check')
        with (RUNTIME/'launcher.lock').open('w') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            if health(bind,port):
                return
            if not OUTPUT.exists():
                render(collect())
            with (RUNTIME/'server.log').open('ab',buffering=0) as log:
                subprocess.Popen([sys.executable,'-B',str(Path(__file__).resolve()),'--serve','--bind',bind,'--port',str(port)],stdin=subprocess.DEVNULL,stdout=log,stderr=log,start_new_session=True,cwd=str(HERE))
            for _ in range(30):
                if health(bind,port):
                    print('Dashboard ready: http://'+bind+':'+str(port)+'/zipDownloadDashboard.html');return
                time.sleep(.2)
            raise SystemExit('Dashboard failed to start; inspect '+str(RUNTIME/'server.log'))

    def main():
        ap=argparse.ArgumentParser(description=__doc__)
        modes=ap.add_mutually_exclusive_group()
        modes.add_argument('--local-monitor-once',action='store_true',help='Scan local ZIP metadata without remote reads')
        modes.add_argument('--render-only',action='store_true',help='Rebuild from the existing snapshot without FTP or SSH reads')
        modes.add_argument('--nas-scan',action='store_true',help=argparse.SUPPRESS)
        modes.add_argument('--serve',action='store_true',help='Serve the snapshot with the built-in HTTP server')
        modes.add_argument('--ensure-serving',action='store_true',help='Start a detached server only if it is not already running')
        ap.add_argument('--bind',default=DEFAULT_BIND)
        ap.add_argument('--port',type=int,default=DEFAULT_PORT)
        args=ap.parse_args()
        if args.local_monitor_once:
            data=LocalMonitor().scan()
            print(json.dumps({k:data[k] for k in ('checkedAt','remoteSnapshotAt','totals','disk')}))
            return
        if args.nas_scan:
            print(json.dumps(scanNas(),ensure_ascii=False));return
        if args.serve:
            serve(args.bind,args.port);return
        if args.ensure_serving:
            ensureServing(args.bind,args.port);return
        d=previous() if args.render_only else collect()
        if not d:
            raise SystemExit('No previous snapshot exists')
        print(json.dumps(render(d),ensure_ascii=False))


    _module = ModuleType('download.dashboard')
    _namespace = dict(locals())
    _module.__dict__.update({k: v for k, v in _namespace.items() if k != '_module'})
    return _module

# ==================== 模块四：实时小时包补下载与资源观察 ====================
def _buildLiveRecoveryModule():
    """P1 NAS copy；P2 实时缺口 FTP；P3 历史逐日下载。独立清单与保活。"""
    import collections
    import concurrent.futures
    import datetime as dt
    import fcntl
    import ftplib
    import hashlib
    import runpy
    import shlex
    import socket
    import threading
    import urllib.parse
    import zipfile
    import zlib
    from pathlib import PurePosixPath

    selfPath = Path(__file__).resolve()
    master = Path('/data/zip/logs/liveZipRecovery_20261116')
    root = Path('/data/zip')
    nasBase = Path('/data/zip/logs/nas_live_copy_20261109')
    remoteBase = '/home/tesla_pde/liveZipRecovery_20261116'
    timezone = dt.timezone(dt.timedelta(hours=8))
    sites = {'BYD':'byd_1h_zip','FXG':'fxg_1h_zip','FXHC':'fxhc_1h_zip','FXHT':'fxht_1h_zip','FXLH':'fxlh_1h_zip','FXMG':'fxmg_1h_zip','FXSJ':'fxsj_1h_zip','FXTJ':'fxtj_1h_zip','WIA3':'wia3_1h_zip','WIDT':'widt_1h_zip','WIN2':'wistron2_1h_zip','WIHK':'wistron_1h_zip','Wistron':'wistron_1h_zip','FXFG':'fxfg_1h_zip','IGFG':'igfg_1h_zip','IGSJ':'igsj_1h_zip'}
    roots = ('/netapp-hq14/consumers/engineering/','/rno2-cdot19-corp01/opsdata03/Engineering03/')

    class Paused(Exception):
        pass

    def now():
        return dt.datetime.now(timezone).isoformat(timespec='seconds')

    def read(path, default=None):
        try:
            return json.loads(Path(path).read_text())
        except (OSError, ValueError):
            return default

    def atomic(path, value):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(path.name+'.tmp.'+str(os.getpid()))
        with temp.open('w') as output:
            json.dump(value, output, ensure_ascii=False)
            output.flush()
            os.fsync(output.fileno())
        temp.chmod(0o600)
        os.replace(temp, path)

    def event(base, eventName, **values):
        with (base/'events.jsonl').open('a') as output:
            output.write(json.dumps({'time':now(),'event':eventName,**values},ensure_ascii=False)+'\n')

    def digest(path):
        value = hashlib.sha256()
        with path.open('rb') as source:
            for block in iter(lambda:source.read(4*1024**2), b''):
                value.update(block)
        return value.hexdigest()

    def tokenFor(relative, expected):
        return hashlib.sha256((relative+'\0'+str(expected)).encode()).hexdigest()[:24]

    def validateItem(item):
        relative = PurePosixPath(item['relativePath'])
        parts = relative.parts
        actual = parts[2:] if len(parts)==7 and parts[0]=='_remote_versions' and re.fullmatch('[0-9a-f]{24}',parts[1]) else parts
        if relative.is_absolute() or '..' in parts or len(actual)!=5 or actual[0] not in set(sites.values()):
            raise ValueError('Unsafe live ZIP destination')
        if not re.fullmatch(r'20\d{2}',actual[1]) or not re.fullmatch(r'\d{2}',actual[2]) or not re.fullmatch(r'\d{2}',actual[3]):
            raise ValueError('Invalid live ZIP date')
        dt.date(int(actual[1]),int(actual[2]),int(actual[3]))
        name = actual[4]
        if name!=item['name'] or not re.fullmatch(r'[A-Za-z0-9_.()+ -]+\.zip',name):
            raise ValueError('Unsafe ZIP filename')
        if not isinstance(item['expectedBytes'],int) or item['expectedBytes']<22:
            raise ValueError('Invalid live ZIP size')
        if tokenFor(str(relative),item['expectedBytes'])!=item['token']:
            raise ValueError('Live ZIP identity mismatch')
        for path in item['remotePaths']:
            if any(x in path for x in ('\r','\n','\0')) or '..' in PurePosixPath(path).parts or not path.startswith(roots) or PurePosixPath(path).name!=name:
                raise ValueError('Unsafe FTP source')
        if not item['remotePaths']:
            raise ValueError('Missing FTP source')
        return str(relative)

    def receiverDispatch(words):
        # 既有 forced-command 密钥只增加这一组白名单协议；不开放任意 SSH 命令。
        if len(words) not in (3,4) or words[0]!='live-zip' or not re.fullmatch('[0-9a-f]{24}',words[2]):
            raise ValueError('Invalid live ZIP protocol')
        action, token = words[1:3]
        if action not in ('probe','prepare','receive','install') or (action=='install')!=(len(words)==4):
            raise ValueError('Invalid live ZIP action')
        item = read(master/'receiverManifest.json',{}).get('files',{}).get(token)
        if not item or item['token']!=token:
            raise ValueError('Live ZIP is not authorized')
        relative = validateItem(item)
        target = root/relative
        if target.resolve()!=target or root not in target.parents:
            raise ValueError('Destination escapes ZIP data directory')
        expected = item['expectedBytes']
        partial = target.with_name(target.name+'.partial.liveRelay.'+token)
        if partial.is_symlink():
            raise ValueError('Unsafe receiver partial')
        if action=='probe':
            if target.exists() and (not target.is_file() or target.stat().st_size!=expected):
                raise RuntimeError('Existing destination conflicts; retained')
            return {'exists':target.is_file(),'verification':'size_only' if target.is_file() else None}
        if action=='prepare':
            target.parent.mkdir(parents=True, exist_ok=True)
            if partial.exists() and (not partial.is_file() or partial.stat().st_size>expected):
                raise RuntimeError('Receiver partial conflicts; retained')
            offset=partial.stat().st_size if partial.exists() else 0
            if shutil.disk_usage(root).free<expected-offset+1000000000000:
                raise RuntimeError('Receiver preserves 1 TB for NAS copy; sender stage retained')
            if not partial.exists():
                partial.touch(exist_ok=False)
            return {'offset':partial.stat().st_size}
        if action=='receive':
            if not partial.is_file():
                raise RuntimeError('Receiver must be prepared')
            with partial.open('ab') as output:
                fcntl.flock(output,fcntl.LOCK_EX|fcntl.LOCK_NB)
                remaining = expected-output.tell()
                if remaining<0:
                    raise RuntimeError('Receiver partial too large')
                while remaining:
                    if shutil.disk_usage(root).free<1000000000000:
                        raise RuntimeError('Receiver yields disk reserve to NAS; partial retained')
                    block = sys.stdin.buffer.read(min(4*1024**2,remaining))
                    if not block:
                        raise RuntimeError('Relay interrupted; partial retained')
                    output.write(block)
                    remaining -= len(block)
                output.flush()
                os.fsync(output.fileno())
            return {'receivedBytes':expected}
        checksum = words[3]
        if not re.fullmatch('[0-9a-f]{64}',checksum) or not partial.is_file() or partial.stat().st_size!=expected:
            raise RuntimeError('Invalid relay checksum or size')
        if digest(partial)!=checksum:
            partial.rename(partial.with_name(partial.name+'.shaMismatch.'+str(time.time_ns())))
            raise RuntimeError('Relay checksum mismatch; both sources retained')
        installLocal(partial,target,expected,checksum)
        return {'installed':str(target),'bytes':expected,'sha256':checksum}

    def installLocal(partial,target,expected,checksum):
        if target.resolve()!=target:
            raise ValueError('Unsafe target')
        target.parent.mkdir(parents=True,exist_ok=True)
        try:
            os.link(partial,target)
        except FileExistsError:
            if not target.is_file() or target.stat().st_size!=expected or digest(target)!=checksum:
                raise RuntimeError('Concurrent destination differs; both versions retained')
        fd = os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        partial.unlink()

    def activePid(base,role):
        try:
            pid = int((base/(role+'.pid')).read_text())
            args = Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
            return pid if b'liveRecovery' in args and role.encode() in args and str(base).encode() in args else None
        except (OSError,ValueError):
            return None

    def ensure(base):
        cfg = read(base/'job.json',{})
        if not cfg.get('enabled',False):
            return
        role = cfg['role']
        if role not in ('coordinator','worker'):
            raise ValueError('Invalid live role')
        with (base/'launcher.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            if activePid(base,role):
                return
            with (base/(role+'.log')).open('ab',buffering=0) as output:
                subprocess.Popen([sys.executable,'-B',str(selfPath),'liveRecovery',role,'--base',str(base)],stdin=subprocess.DEVNULL,stdout=output,stderr=output,start_new_session=True)
            for _ in range(50):
                if activePid(base,role):
                    return
                time.sleep(.1)
            raise RuntimeError('Live recovery role did not start')

    def boundConnect(cfg,address,timeout=60):
        device, source = cfg['interface'],cfg['sourceIp']
        if cfg['host']=='10.22.24.128' and (device!='enp3s0' or source!='10.22.24.128'):
            raise RuntimeError('The .128 live channel must use its gigabit interface')
        if int((Path('/sys/class/net')/device/'speed').read_text())<1000:
            raise Paused('Selected NIC is not gigabit; no fallback to 100M')
        error = None
        for family,kind,proto,_,endpoint in socket.getaddrinfo(*address,socket.AF_INET,socket.SOCK_STREAM):
            connection = socket.socket(family,kind,proto)
            try:
                connection.settimeout(timeout)
                connection.setsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,device.encode()+b'\0')
                connection.bind((source,0))
                connection.connect(endpoint)
                return connection
            except OSError as exc:
                error = exc
                connection.close()
        raise error or OSError('No IPv4 endpoint')

    def ftpClient(cfg,secret):
        class BoundFTP(ftplib.FTP):
            def connect(self,host='',port=0,timeout=-999,source_address=None):
                self.host,self.port = host,port or 21
                self.sock = boundConnect(cfg,(host,self.port),90)
                self.af = self.sock.family
                self.file = self.sock.makefile('r',encoding=self.encoding)
                self.welcome = self.getresp()
                return self.welcome

            def ntransfercmd(self,cmd,rest=None):
                if not self.passiveserver:
                    raise RuntimeError('Only passive FTP is allowed')
                _,port = self.makepasv()
                # 固定数据连接到控制连接对端，忽略 PASV 广告中的第三方 IP。
                connection = boundConnect(cfg,(self.sock.getpeername()[0],port),90)
                try:
                    if rest is not None:
                        self.sendcmd('REST %s'%rest)
                    response = self.sendcmd(cmd)
                    if response[0]=='2':
                        response = self.getresp()
                    if response[0]!='1':
                        raise ftplib.error_reply(response)
                    return connection,None
                except BaseException:
                    connection.close()
                    raise
        parsed = urllib.parse.urlparse(secret['LFTP_HOST'])
        if parsed.scheme!='ftp':
            raise ValueError('Only configured FTP source is supported')
        client = BoundFTP()
        try:
            client.connect(parsed.hostname,parsed.port or 21)
            client.login(secret['LFTP_USERNAME'],secret['LFTP_PASSWORD'])
            client.voidcmd('TYPE I')
            return client
        except BaseException:
            client.close()
            raise

    def remoteIdentity(client,path):
        size = client.size(path)
        try:
            modified = client.sendcmd('MDTM '+path)
        except ftplib.error_perm:
            modified = None
        return {'size':size,'modified':modified}

    def proxy(base):
        cfg = read(base/'job.json',{})
        target = cfg.get('returnAddress','10.22.24.110')
        if target not in ('10.22.24.110','10.22.24.122'):
            raise ValueError('Unexpected relay address')
        connection = boundConnect(cfg,(target,22),15)
        event(base,'RETURN_CONNECTED',interface=cfg['interface'],sourceIp=connection.getsockname()[0],target=target)
        connection.settimeout(None)
        def send():
            nextByteTime=time.monotonic()
            lastPolicy=0.0
            limit=2000000
            try:
                while True:
                    block = os.read(0,256*1024)
                    if not block:
                        break
                    tick=time.monotonic()
                    if tick-lastPolicy>=3:
                        manifest=read(base/'manifest.json',{})
                        limit=max(65536,int(manifest.get('returnRateLimit',2000000)))
                        lastPolicy=tick
                    scheduled=max(tick,nextByteTime)
                    nextByteTime=scheduled+len(block)/limit
                    delay=max(0,scheduled-time.monotonic())
                    if delay:time.sleep(delay)
                    connection.sendall(block)
            except OSError:
                pass
            finally:
                try:
                    connection.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
        threading.Thread(target=send,daemon=True).start()
        try:
            while True:
                block = connection.recv(256*1024)
                if not block:
                    break
                view = memoryview(block)
                while view:
                    count = os.write(1,view)
                    if count<=0:
                        raise OSError('Relay stdout closed')
                    view = view[count:]
        finally:
            connection.close()

    def receiverCmd(base,cfg,item,action,checksum=None):
        words = ['live-zip',action,item['token']]+([checksum] if checksum else [])
        command = shlex.join([sys.executable,'-B',str(selfPath),'liveRecovery','proxy','--base',str(base)])
        return ['ssh','-i',cfg['identity'],'-oIdentitiesOnly=yes','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oHostKeyAlias=10.22.24.122','-oProxyCommand='+command,'-oConnectTimeout=15','-oServerAliveInterval=20','-oServerAliveCountMax=3','tesla_product@'+cfg['returnAddress'],shlex.join(words)]

    def receiver(base,cfg,item,action,checksum=None):
        result = subprocess.run(receiverCmd(base,cfg,item,action,checksum),capture_output=True,text=True,timeout=3600 if action=='install' else 60)
        if result.returncode:
            raise RuntimeError(result.stderr[-700:])
        return json.loads(result.stdout)

    def checkpoint(base,cfg,phase,item=None,**values):
        state = read(base/'state.json',{})
        state.update({'updatedAt':now(),'pid':os.getpid(),'host':cfg['host'],'interface':cfg['interface'],'sourceIp':cfg['sourceIp'],'phase':phase,'current':item['name'] if item else None,'token':item['token'] if item else None,**values})
        state['availableBytes'] = shutil.disk_usage(cfg['stageRoot']).free
        atomic(base/'state.json',state)

    def allowedNow(base,item):
        manifest = read(base/'manifest.json',{})
        stamp = dt.datetime.fromisoformat(manifest.get('updatedAt','2000-01-01T00:00:00+00:00'))
        if (dt.datetime.now(timezone)-stamp).total_seconds()>180:
            raise Paused('Coordinator manifest is stale; partial retained')
        if not any(x['token']==item['token'] for x in manifest.get('files',[])):
            raise Paused('Assignment yielded to NAS or another completed copy')
        return manifest

    def downloadOne(base,cfg,secret,item,partial):
        expected = item['expectedBytes']
        lastError = None
        for remote in item['remotePaths']:
            client = None
            try:
                client = ftpClient(cfg,secret)
                identity = remoteIdentity(client,remote)
                if identity['size']!=expected:
                    raise RuntimeError('FTP size changed; wait for a fresh inventory')
                metaPath = partial.with_name(partial.name+'.checkpoint.json')
                meta = read(metaPath,{})
                if partial.exists() and (meta.get('identity')!=identity or meta.get('remote')!=remote or partial.stat().st_size>expected):
                    partial.rename(partial.with_name(partial.name+'.versionChanged.'+str(time.time_ns())))
                atomic(metaPath,{'remote':remote,'identity':identity,'expectedBytes':expected})
                if partial.is_symlink():
                    raise ValueError('Unsafe FTP partial')
                offset = partial.stat().st_size if partial.exists() else 0
                required = expected-offset+cfg['reserveBytes']
                if shutil.disk_usage(cfg['stageRoot']).free<required:
                    raise Paused('Insufficient staging capacity after preserving NAS reserve')
                started,last,received = time.monotonic(),0.0,0
                totalBase = read(base/'totals.json',{}).get('downloadBytes',0)
                totalSaved = 0
                with partial.open('ab',buffering=0) as output:
                    fcntl.flock(output,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    stream = client.transfercmd('RETR '+remote,rest=offset) if offset<expected else None
                    event(base,'FTP_CONNECTED',token=item['token'],remote=remote,interface=cfg['interface'],sourceIp=client.sock.getsockname()[0],socketDevice=client.sock.getsockopt(socket.SOL_SOCKET,socket.SO_BINDTODEVICE,32).rstrip(b'\0').decode(),offset=offset)
                    try:
                        manifest = allowedNow(base,item)
                        nextByteTime = time.monotonic()
                        while offset<expected:
                            block = stream.recv(min(256*1024,expected-offset))
                            if not block:
                                raise RuntimeError('FTP EOF before expected file size')
                            tick = time.monotonic()
                            if tick-last>=3:
                                manifest = allowedNow(base,item)
                                if shutil.disk_usage(cfg['stageRoot']).free<cfg['reserveBytes']:
                                    raise Paused('Yielding staging disk reserve to NAS')
                                os.fsync(output.fileno())
                                checkpoint(base,cfg,'downloading',item,downloadedBytes=offset,expectedBytes=expected,downloadMBps=received/max(tick-started,.001)/1e6,rateLimit=manifest.get('rateLimit',cfg['rateIdle']))
                                atomic(base/'totals.json',{'downloadBytes':totalBase+received})
                                totalSaved = received
                                last = tick
                            limit = max(65536,int(manifest.get('rateLimit',cfg['rateBusy'])))
                            scheduled = max(time.monotonic(),nextByteTime)
                            nextByteTime = scheduled+len(block)/limit
                            delay = max(0,scheduled-time.monotonic())
                            if delay:
                                time.sleep(delay)
                            view = memoryview(block)
                            while view:
                                written = output.write(view)
                                if not written:
                                    raise OSError('Short staging write')
                                view = view[written:]
                            offset += len(block)
                            received += len(block)
                        os.fsync(output.fileno())
                    finally:
                        if stream:
                            stream.close()
                        if received!=totalSaved:
                            atomic(base/'totals.json',{'downloadBytes':totalBase+received})
                if stream:
                    client.voidresp()
                if remoteIdentity(client,remote)!=identity:
                    partial.rename(partial.with_name(partial.name+'.sourceChanged.'+str(time.time_ns())))
                    raise RuntimeError('FTP identity changed during download; captured version retained')
                return remote
            except Paused:
                raise
            except (OSError,EOFError,ftplib.Error,RuntimeError) as exc:
                lastError = exc
            finally:
                if client:
                    client.close()
        raise RuntimeError(str(lastError or 'No FTP source'))

    def worker(base):
        cfg = read(base/'job.json',{})
        stage = Path(cfg['stageRoot'])
        stage.mkdir(parents=True,exist_ok=True)
        secret = runpy.run_path(cfg['configPath'])
        receipts = read(base/'receipts.json',{})
        checkpoint(base,cfg,'watching',error=None)
        while read(base/'job.json',{}).get('enabled',False):
            manifest = read(base/'manifest.json',{})
            files = manifest.get('files',[])
            didWork = False
            for item in files:
                token = item['token']
                receipt = receipts.get(token,{})
                if receipt.get('status') in ('landed_verified','existing_size_match') or receipt.get('retryAfter',0)>time.time():
                    continue
                try:
                    relative = validateItem(item)
                    allowedNow(base,item)
                    if item['expectedBytes']>cfg['maxFileBytes']:
                        raise Paused('File exceeds this host staging admission limit')
                    target = root/relative
                    if cfg['local']:
                        exists = target.is_file() and target.stat().st_size==item['expectedBytes']
                    else:
                        exists = receiver(base,cfg,item,'probe')['exists']
                    if exists:
                        receipts[token] = {'status':'existing_size_match','updatedAt':now(),'name':item['name'],'bytes':item['expectedBytes'],'note':'Existing file detected; no new CRC/SHA claim'}
                        atomic(base/'receipts.json',receipts)
                        continue
                    partial = stage/(token+'.partial')
                    checkpoint(base,cfg,'connecting',item,expectedBytes=item['expectedBytes'],downloadedBytes=partial.stat().st_size if partial.exists() else 0,error=None,downloadMBps=0)
                    source = downloadOne(base,cfg,secret,item,partial)
                    checkpoint(base,cfg,'validating',item,downloadedBytes=item['expectedBytes'],downloadMBps=0)
                    try:
                        with zipfile.ZipFile(partial) as archive:
                            bad = archive.testzip()
                            if bad is not None:
                                raise zipfile.BadZipFile('CRC failure in '+bad)
                    except (zipfile.BadZipFile,zlib.error,EOFError) as exc:
                        partial.rename(partial.with_name(partial.name+'.invalidZip.'+str(time.time_ns())))
                        raise RuntimeError('Invalid ZIP retained: '+str(exc))
                    checksum = digest(partial)
                    if cfg['local']:
                        installLocal(partial,target,item['expectedBytes'],checksum)
                    else:
                        offset = receiver(base,cfg,item,'prepare')['offset']
                        if not 0<=offset<=item['expectedBytes']:
                            raise RuntimeError('Invalid relay resume offset')
                        checkpoint(base,cfg,'transferring',item,sentBytes=offset,downloadMBps=0)
                        with partial.open('rb',buffering=0) as sourceFile:
                            sourceFile.seek(offset)
                            with (base/'relay.stderr').open('ab') as errorFile:
                                process = subprocess.Popen(receiverCmd(base,cfg,item,'receive'),stdin=sourceFile,stdout=subprocess.DEVNULL,stderr=errorFile)
                                started = time.monotonic()
                                while process.poll() is None:
                                    time.sleep(2)
                                    checkpoint(base,cfg,'transferring',item,sentBytes=sourceFile.tell(),transferMBps=max(0,sourceFile.tell()-offset)/max(.001,time.monotonic()-started)/1e6)
                                    if time.monotonic()-started>21600:
                                        process.kill();process.wait()
                                        raise RuntimeError('Relay timeout; stage retained')
                                if process.returncode:
                                    raise RuntimeError('SSH relay failed; stage retained; see relay.stderr')
                        checkpoint(base,cfg,'verifying',item,transferMBps=0)
                        receiver(base,cfg,item,'install',checksum)
                        partial.unlink()
                    receipts[token] = {'status':'landed_verified','updatedAt':now(),'name':item['name'],'relativePath':relative,'bytes':item['expectedBytes'],'sha256':checksum,'source':source,'verification':'FTP SIZE/MDTM before+after, full ZIP CRC, SHA256 relay, atomic publish'}
                    atomic(base/'receipts.json',receipts)
                    event(base,'LANDED_VERIFIED',**receipts[token])
                    didWork = True
                except Paused as exc:
                    checkpoint(base,cfg,'yielding',item,error=str(exc),downloadMBps=0)
                    break
                except Exception as exc:
                    count = receipt.get('failures',0)+1
                    receipts[token] = {'status':'retry','updatedAt':now(),'name':item['name'],'failures':count,'error':str(exc)[-700:],'retryAfter':time.time()+min(900,60*count)}
                    atomic(base/'receipts.json',receipts)
                    checkpoint(base,cfg,'retrying',item,error=str(exc)[-700:],downloadMBps=0)
                    event(base,'RETRY',token=token,name=item['name'],error=str(exc)[-700:])
            checkpoint(base,cfg,'watching',queueFiles=len(files),downloadMBps=0,transferMBps=0)
            time.sleep(2 if didWork else 10)

    def probeHost(base):
        cfg = read(base/'job.json',{})
        interfaces = {}
        for directory in Path('/sys/class/net').iterdir():
            if directory.name=='lo':
                continue
            try:
                speed = int((directory/'speed').read_text())
            except (OSError,ValueError):
                speed = 0
            values = {}
            for key in ('rx_bytes','tx_bytes','rx_dropped','tx_dropped','rx_errors','tx_errors'):
                try:
                    values[key] = int((directory/'statistics'/key).read_text())
                except OSError:
                    pass
            interfaces[directory.name] = {'linkMbps':speed,**values}
        processes = {}
        for directory in Path('/proc').iterdir():
            if not directory.name.isdigit():
                continue
            try:
                args = (directory/'cmdline').read_bytes()
                if not any(x in args for x in (b'lftp\0',b'direct_worker.py',b'november_worker.py',b'mleParser.py',b'--nas-live-mode',b'--worker\0')):
                    continue
                # shell/python 采样代码含路径字串不计作相应任务。
                words = args.split(b'\0')
                if b'-c' in words:
                    continue
                io = {key:int(value) for key,value in (line.split(':') for line in (directory/'io').read_text().splitlines())}
                identity = (directory/'stat').read_text().split(') ',1)[1].split()[19]
                processes[directory.name+':'+identity] = {'kind':'octoberFtp' if b'lftp\0' in args else 'historicalFtp' if b'direct_worker.py' in args or b'november_worker.py' in args else 'parser' if b'mleParser.py' in args else 'nasCopy','wchar':io.get('wchar',0),'readBytes':io.get('read_bytes',0),'writeBytes':io.get('write_bytes',0)}
            except (OSError,ValueError,IndexError):
                continue
        legacy = Path('/data/zip/logs/november_second_port_20261109') if cfg.get('local') else Path('/home/tesla_pde/november_full_download_20261106')
        nasWorker = nasBase/'pipeline_worker' if cfg.get('local') else Path('/home/tesla_pde/nas_live_copy_20261109/pipeline_worker')
        historical = read(legacy/'runtime/state.json',{})
        historical['completedCount']=len(historical.get('completed',[]))
        historical.pop('completed',None)
        partials=[]
        for partial in Path(cfg.get('stageRoot',str(base))).glob('*.partial'):
            token=partial.name.split('.')[0]
            if not re.fullmatch('[0-9a-f]{24}',token):continue
            try:
                checkpointFile=partial.with_name(partial.name+'.checkpoint.json')
                partials.append({'token':token,'bytes':partial.stat().st_size,'checkpointEpoch':checkpointFile.stat().st_mtime if checkpointFile.exists() else None})
            except FileNotFoundError:pass
        return {'partials':partials,'sampleAt':time.time(),'host':cfg.get('host'),'workerAlive':bool(activePid(base,'worker')),'state':read(base/'state.json',{}),'totals':read(base/'totals.json',{}),'receipts':read(base/'receipts.json',{}),'interfaces':interfaces,'processes':processes,'availableBytes':shutil.disk_usage(cfg.get('stageRoot',str(base))).free,'reserveBytes':cfg.get('reserveBytes'),'maxFileBytes':cfg.get('maxFileBytes'),'nas':read(nasWorker/'state.json',{}),'historical':historical,'cpu':Path('/proc/stat').read_text().splitlines()[0],'load':os.getloadavg()}

    def syncHost(host,manifest=None,start=False):
        if host=='10.22.24.122':
            base = master/'localWorker'
            if manifest is not None:
                atomic(base/'manifest.json',manifest)
            if start:
                ensure(base)
            return probeHost(base)
        code = "import runpy,json,sys;from pathlib import Path;m=runpy.run_path('/home/tesla_pde/nas_live_copy_20261109/download.py')['LIVE_RECOVERY'];p=Path("+repr(remoteBase)+");d=json.load(sys.stdin);"
        if manifest is not None:
            code += "m.atomic(p/'manifest.json',d);"
        if start:
            code += "m.ensure(p);"
        code += "print(json.dumps(m.probeHost(p)))"
        result = subprocess.run(['ssh','-oBatchMode=yes','-oStrictHostKeyChecking=yes','-oConnectTimeout=8','tesla_pde@'+host,'python3 -B -c '+shlex.quote(code)],input=json.dumps(manifest),capture_output=True,text=True,timeout=25)
        if result.returncode:
            raise RuntimeError(result.stderr[-500:])
        return json.loads(result.stdout)

    def snapshot():
        html = (selfPath.parent/'zipDownloadDashboard.html').read_text()
        match = re.search(r'<script id="dashboard-data" type="application/json">(.*?)</script>',html,re.S)
        if not match:
            raise RuntimeError('Dashboard inventory is unavailable')
        value = json.loads(match.group(1))
        age = time.time()-dt.datetime.fromisoformat(value['generated_at']).timestamp()
        if age>180:
            raise Paused('Remote/local inventory is stale; no new assignments')
        return value

    def nasProtected(tasks,state):
        protected = set()
        for host in state.get('hosts',{}).values():
            for active in (host,host.get('delivery',{})):
                if active.get('phase') in ('copying','validating','transferring','verifying') and active.get('receiver_id'):
                    protected.add(active['receiver_id'])
        return protected

    def copyDecision(item,tasks,state,stamp):
        protected = nasProtected(tasks,state)
        name,expected = item['name'],item['expectedBytes']
        found = [task for task in tasks.values() if task.get('source_relative','').endswith('/'+name) and task.get('expected_bytes')==expected]
        for task in found:
            if task.get('receiver_id') in protected or task.get('status') in ('original_copying','legacy_inflight'):
                return 'nasActive'
            if task.get('staged_bytes',0)>=expected and task.get('status') not in ('invalid_zip','source_changed','landed_verified','landed_size_match'):
                return 'nasStaged'
            if task.get('source_present') and task.get('status') not in ('invalid_zip','source_changed'):
                first = task.get('first_seen_at')
                try:
                    waiting = stamp-dt.datetime.fromisoformat(first).timestamp()
                except (ValueError,TypeError):
                    waiting = 0
                if waiting<600:
                    return 'nasGrace'
        return None

    def buildPlan(cfg,data,seen,states):
        stamp = time.time()
        date = dt.datetime.now(timezone).date()
        minimum = (date-dt.timedelta(days=cfg.get('recentDays',3)-1)).isoformat()
        nasState = read(nasBase/'state.json',{})
        nasTasks = read(nasBase/'tasks.json',{})
        if stamp-dt.datetime.fromisoformat(nasState.get('updated_at','2000-01-01T00:00:00+00:00')).timestamp()>90 or nasState.get('error'):
            raise Paused('NAS coordinator is stale or unhealthy; preserve copy priority')
        retainedOn123 = verifiedNasRetentionKeys(nasTasks)
        candidates, counts = [],collections.Counter()
        active = {}
        receipts = {}
        for host,probe in states.items():
            current = probe.get('state',{})
            if current.get('token') and current.get('phase') in ('connecting','downloading','validating','transferring','verifying'):
                active[current['token']] = host
            receipts.update(probe.get('receipts',{}))
        retainedNames = {v.get('name') for v in seen.values() if not v.get('complete')}
        historical = set()
        for p in Path('/data/zip/logs/november_full_download_20261106').glob('*_manifest.json'):
            for item in read(p,{}).get('files',[]):
                historical.add(item.get('name'))
        for row in data['files']:
            name,day,status,a,b,local,paths,lastSeen = row
            if status not in ('missing','mismatch','conflict'):
                continue
            if day<minimum and name not in retainedNames:
                continue
            sizes = set(a+b)
            if len(sizes)!=1 or next(iter(sizes))<22:
                counts['remoteConflicts']+=1
                continue
            expected = next(iter(sizes))
            if (name, expected) in retainedOn123:
                counts['verifiedRetainedOn123']+=1
                continue
            site = sites.get(name.split('_')[0])
            if not site:
                counts['unmapped']+=1
                continue
            if name in historical:
                counts['historicalOwned']+=1
                continue
            canonical = '/'.join((site,day[:4],day[5:7],day[8:10],name))
            target = root/canonical
            relative = canonical
            if target.exists() and target.stat().st_size!=expected:
                variant = hashlib.sha256((canonical+'\0'+str(expected)).encode()).hexdigest()[:24]
                relative = '_remote_versions/'+variant+'/'+canonical
            token = tokenFor(relative,expected)
            item = {'token':token,'name':name,'day':day,'relativePath':relative,'expectedBytes':expected,'remotePaths':paths}
            validateItem(item)
            target = root/relative
            if target.is_file() and target.stat().st_size==expected:
                counts['alreadyLanded']+=1
                continue
            previous = seen.setdefault(token,{'firstSeen':stamp,'name':name,'size':expected,'lastInventory':None,'observations':0})
            if previous['lastInventory']!=data['started_at']:
                previous['lastInventory']=data['started_at']
                previous['observations']+=1
            previous['lastSeen']=stamp
            if receipts.get(token,{}).get('status')=='landed_verified':
                previous['complete']=True
                counts['verified']+=1
                continue
            reason = copyDecision(item,nasTasks,nasState,stamp)
            if reason:
                counts[reason]+=1
                continue
            if token not in active and (stamp-previous['firstSeen']<cfg.get('stableSeconds',120) or previous['observations']<2):
                counts['waitingStable']+=1
                continue
            item['firstSeen']=previous['firstSeen']
            candidates.append(item)
        candidates.sort(key=lambda item:(-int(item['day'].replace('-','')),item['firstSeen'],item['name']))
        assigned = {host:[] for host in cfg['hosts']}
        loads = {host:0 for host in cfg['hosts']}
        owners = read(master/'owners.json',{})
        # 先锁定当前读取/校验/回传；再为小盘保留小文件，余下按字节平衡。
        for item in candidates:
            host = active.get(item['token']) or owners.get(item['token'])
            probe = states.get(host,{})
            hostCfg = cfg['hosts'].get(host,{})
            if host and host in assigned and item['expectedBytes']<=hostCfg.get('maxFileBytes',0):
                assigned[host].append(item);loads[host]+=item['expectedBytes'];owners[item['token']]=host
            else:
                item['needsOwner']=True
        for item in sorted((x for x in candidates if x.get('needsOwner')),key=lambda x:(-int(x['day'].replace('-','')),x['expectedBytes']>256*1024**2,x['firstSeen'],x['name'])):
            eligible=[]
            for host,hostCfg in cfg['hosts'].items():
                probe = states.get(host,{})
                free = probe.get('availableBytes',0)
                if item['expectedBytes']<=hostCfg['maxFileBytes'] and free>hostCfg['reserveBytes']+item['expectedBytes']:
                    if host=='10.22.24.128' and loads[host]>0 and item['expectedBytes']>1024**2:
                        continue
                    eligible.append(host)
            if not eligible:
                counts['waitingCapacity']+=1
                continue
            if item['expectedBytes']<=256*1024**2 and '10.22.24.128' in eligible and loads['10.22.24.128']==0:
                host='10.22.24.128'
            else:
                host=min(eligible,key=lambda h:(loads[h]/cfg['hosts'][h]['rateIdle'],h))
            item.pop('needsOwner',None)
            owners[item['token']]=host;assigned[host].append(item);loads[host]+=item['expectedBytes']
        for host,items in assigned.items():
            if items:
                newest=max(item['day'] for item in items)
                counts['olderDateDeferred']+=sum(item['day']<newest for item in items)
                assigned[host]=[item for item in items if item['day']==newest]
        for items in assigned.values():
            items.sort(key=lambda item:(-int(item['day'].replace('-','')),item['firstSeen'],item['name']))
        smallHost='10.22.24.128'
        nasSmall=nasState.get('hosts',{}).get(smallHost,{})
        if smallHost in assigned and (nasSmall.get('assigned_files',0)>0 or nasSmall.get('phase') in ('copying','validating','transferring','verifying')):
            counts['smallHostYieldToNas']+=len(assigned[smallHost])
            assigned[smallHost]=[]
        counts['assignedFiles']=sum(len(v) for v in assigned.values())
        return assigned,owners,dict(counts),nasState

    def addRates(current,previous):
        elapsed = max(.001,current['sampleAt']-previous.get('sampleAt',current['sampleAt']))
        for name,iface in current.get('interfaces',{}).items():
            old = previous.get('interfaces',{}).get(name,{})
            for direction in ('rx','tx'):
                rate = max(0,iface.get(direction+'_bytes',0)-old.get(direction+'_bytes',iface.get(direction+'_bytes',0)))/elapsed
                iface[direction+'MBps']=rate/1e6
                iface[direction+'Pct']=rate*8/(iface['linkMbps']*1e6)*100 if iface.get('linkMbps',0)>0 else None
        categories = collections.defaultdict(float)
        for pid,proc in current.get('processes',{}).items():
            old = previous.get('processes',{}).get(pid)
            if old:
                categories[proc['kind']]+=max(0,proc['wchar']-old['wchar'])/elapsed/1e6
        current['processWriteMBps']=dict(categories)
        try:
            cpu=[int(x) for x in current['cpu'].split()[1:9]]
            old=[int(x) for x in previous['cpu'].split()[1:9]]
            total=sum(cpu)-sum(old)
            current['cpuBusyPct']=100*(1-((cpu[3]+cpu[4])-(old[3]+old[4]))/total) if total>0 else None
        except (KeyError,ValueError,IndexError):
            current['cpuBusyPct']=None
        current['liveDownloadMBps']=max(0,current.get('totals',{}).get('downloadBytes',0)-previous.get('totals',{}).get('downloadBytes',current.get('totals',{}).get('downloadBytes',0)))/elapsed/1e6
        return current

    def assessImpact(samples,beforeSamples=None):
        firstPayload=next((i for i,sample in enumerate(samples) if sum(host.get('liveDownloadMBps',0) for host in sample.get('hosts',{}).values())>.01),None)
        baseline=beforeSamples or (samples[1:firstPayload] if firstPayload is not None else samples[1:])
        concurrent=samples[firstPayload:] if firstPayload is not None else []
        def average(rows,key):
            return sum(sum(host.get('processWriteMBps',{}).get(key,0) for host in sample.get('hosts',{}).values()) for sample in rows)/max(1,len(rows))
        def copyActive(rows):
            values=[host.get('nas',{}).get('copy_mbps',0) for sample in rows for host in sample.get('hosts',{}).values() if host.get('nas',{}).get('phase')=='copying']
            return {'samples':len(values),'averageMBps':sum(values)/max(1,len(values))}
        result={'baselineSamples':len(baseline),'concurrentSamples':len(concurrent),'historicalBeforeMBps':average(baseline,'historicalFtp'),'historicalAfterMBps':average(concurrent,'historicalFtp'),'octoberBeforeMBps':average(baseline,'octoberFtp'),'octoberAfterMBps':average(concurrent,'octoberFtp'),'nasActiveBefore':copyActive(baseline),'nasActiveAfter':copyActive(concurrent),'conclusions':[]}
        result['baselineWindow']=[row['time'] for row in baseline]
        result['baselineDefinition']='Startup samples before sustained live payload, including control connections and empty-ZIP handling; not a randomized comparison.'
        result['liveAfterMBps']=sum(sum(host.get('liveDownloadMBps',0) for host in sample.get('hosts',{}).values()) for sample in concurrent)/max(1,len(concurrent))
        if len(baseline)<2 or len(concurrent)<5:
            result['conclusions'].append('Insufficient comparable before/after samples to assess shared upstream competition.')
        elif result['historicalBeforeMBps']>.1 and result['historicalAfterMBps']<.7*result['historicalBeforeMBps']:
            result['conclusions'].append('Historical FTP throughput is over 30% lower during live recovery. Shared FTP/network competition is possible; source/file/phase changes must be considered before causal attribution.')
        else:
            result['conclusions'].append('No sustained historical FTP decrease above the 30% comparison threshold in the sampled windows; transient competition is still possible.')
        result['nasPerHost']={}
        for host in sorted({h for row in baseline+concurrent for h in row.get('hosts',{})}):
            beforeRows=[{'hosts':{host:row['hosts'][host]}} for row in baseline if host in row.get('hosts',{})]
            afterRows=[{'hosts':{host:row['hosts'][host]}} for row in concurrent if host in row.get('hosts',{})]
            before,after=copyActive(beforeRows),copyActive(afterRows)
            comparison={'before':before,'after':after,'changePct':(after['averageMBps']/before['averageMBps']-1)*100 if before['averageMBps'] else None}
            result['nasPerHost'][host]=comparison
            if min(before['samples'],after['samples'])<3:
                result['conclusions'].append(host+': insufficient active NAS copy samples on both sides; no copy-speed attribution.')
            elif after['averageMBps']<.7*before['averageMBps']:
                result['conclusions'].append(host+': active NAS copy mean is over 30% lower; inspect NIC, disk, source and phase changes before causal attribution.')
            else:
                result['conclusions'].append(host+': active NAS copy mean is within the 30% comparison threshold; see the measured change percentage for smaller slowdowns.')
        return result

    def observation(base,cfg,states,nasState,counts):
        settings = read(base/'observation.json',{})
        if not settings or settings.get('complete'):
            return
        previous = read(base/'observationLast.json',{})
        timestamp = time.time()
        if timestamp-previous.get('timestamp',0)<55:
            return
        probes = {host:addRates(dict(probe),previous.get('hosts',{}).get(host,{})) for host,probe in states.items()}
        authorized=read(base/'receiverManifest.json',{}).get('files',{})
        nasTasks=read(nasBase/'tasks.json',{})
        for host,probe in probes.items():
            for partial in probe.get('partials',[]):
                item=authorized.get(partial['token'])
                if not item:continue
                target=root/item['relativePath']
                partial['name']=item['name']
                partial['localTargetSizeMatched']=target.is_file() and target.stat().st_size==item['expectedBytes']
                firstSeen=[task.get('first_seen_at') for task in nasTasks.values() if task.get('source_relative','').endswith('/'+item['name']) and task.get('expected_bytes')==item['expectedBytes'] and task.get('first_seen_at')]
                partial['nasFirstSeen']=min(firstSeen) if firstSeen else None
                partial['nasObservedAfterFtpCheckpoint']=bool(partial.get('checkpointEpoch') and firstSeen and dt.datetime.fromisoformat(min(firstSeen)).timestamp()>partial['checkpointEpoch'])
        parser = read('/data/zip/logs/mle_etl_20261101/progress.json',{})
        parser = {key:parser.get(key) for key in ('pid','status','stage','currentPackage','sessionInputBytes','sessionMleCompleted','decodeMBps','effectiveMBps','updatedAt','totals')}
        sample = {'remoteDaily':read(base/'state.json',{}).get('dailyReconciliation',{}),'timestamp':timestamp,'time':now(),'hosts':probes,'nas':nasState,'queue':counts,'parser':parser,'octoberCompleted':len(read('/data/zip/logs/hd_zip_download_october.state.json',{}).get('done',[]))}
        with (base/'observationSamples.jsonl').open('a') as output:
            output.write(json.dumps(sample,ensure_ascii=False)+'\n')
        atomic(base/'observationLast.json',sample)
        samples=[]
        for line in (base/'observationSamples.jsonl').read_text().splitlines():
            try:samples.append(json.loads(line))
            except ValueError:pass
        summary = {'startedAt':settings['startedAt'],'endsAt':settings['endsAt'],'updatedAt':now(),'elapsedSeconds':timestamp-settings['startedEpoch'],'sampleCount':len(samples),'complete':timestamp>=settings['endsEpoch'],'hosts':{},'findings':[],'note':'Before/after observational comparison. Rate changes alone do not establish causation; source arrivals, source deletion and validation phases are recorded separately.'}
        for host in cfg['hosts']:
            rows=[s['hosts'][host] for s in samples if host in s.get('hosts',{})]
            first,last = rows[0],rows[-1]
            interfaces={}
            for name in last.get('interfaces',{}):
                valid=[r['interfaces'].get(name,{}) for r in rows[1:]]
                interfaces[name]={'rxPeakPct':max((r.get('rxPct') or 0 for r in valid),default=0),'txPeakPct':max((r.get('txPct') or 0 for r in valid),default=0)}
            verified=[r for r in last.get('receipts',{}).values() if r.get('status')=='landed_verified']
            initial={k for k,v in first.get('receipts',{}).items() if v.get('status')=='landed_verified'}
            new=[v for k,v in last.get('receipts',{}).items() if v.get('status')=='landed_verified' and k not in initial]
            summary['hosts'][host]={'workerAlive':last.get('workerAlive'),'newVerifiedFiles':len(new),'newVerifiedBytes':sum(r['bytes'] for r in new),'allVerifiedFiles':len(verified),'minAvailableBytes':min(r.get('availableBytes',0) for r in rows),'liveDownloadAverageMBps':sum(r.get('liveDownloadMBps',0) for r in rows[1:])/max(1,len(rows)-1),'interfaces':interfaces,'latestPhase':last.get('state',{}).get('phase'),'retries':sum(v.get('failures',0) for v in last.get('receipts',{}).values()),'runtimeFailureDelta':max(0,sum(v.get('failures',0) for v in last.get('receipts',{}).values())-sum(v.get('failures',0) for v in first.get('receipts',{}).values())),'cpuPeakPct':max((r.get('cpuBusyPct') or 0 for r in rows),default=0),'historicalWriteAverageMBps':sum(r.get('processWriteMBps',{}).get('historicalFtp',0) for r in rows[1:])/max(1,len(rows)-1),'octoberWriteAverageMBps':sum(r.get('processWriteMBps',{}).get('octoberFtp',0) for r in rows[1:])/max(1,len(rows)-1)}
            retained=last.get('partials',[])
            summary['hosts'][host]['partialBytes']=sum(v['bytes'] for v in retained)
            summary['hosts'][host]['partialsNowLocallyCoveredBySize']=[v for v in retained if v.get('localTargetSizeMatched')]
            summary['hosts'][host]['lateNasObservedPartials']=[v for v in retained if v.get('nasObservedAfterFtpCheckpoint')]
            summary['hosts'][host]['historicalCompletedBefore']=first.get('historical',{}).get('completedCount')
            summary['hosts'][host]['historicalCompletedAfter']=last.get('historical',{}).get('completedCount')
            if summary['hosts'][host]['partialsNowLocallyCoveredBySize']:
                summary['findings'].append({'host':host,'type':'overlapPartialRetained','detail':'FTP partials remain for local size-matching targets. Inspect NAS observation timestamps; size equality alone does not justify deleting partials.'})
            if any(max(v.values())>=85 for v in interfaces.values()):
                summary['findings'].append({'host':host,'type':'linkPressure','detail':'At least one sampled interval reached 85% link utilization; inspect coincident copy progress.'})
            if last.get('availableBytes',0)<cfg['hosts'][host]['reserveBytes']:
                summary['findings'].append({'host':host,'type':'stagingPressure','detail':'Below NAS reserve; live FTP must yield.'})
        if len(samples)>1:
            first,last=samples[0],samples[-1]
            summary['nasDailyBefore']=first['nas'].get('daily_queue',{})
            summary['nasDailyAfter']=last['nas'].get('daily_queue',{})
            summary['octoberCompletedDelta']=last['octoberCompleted']-first['octoberCompleted']
            summary['parserMleCompletedDelta']=(last['parser'].get('sessionMleCompleted') or 0)-(first['parser'].get('sessionMleCompleted') or 0)
        summary['remoteDailyBefore']=samples[0].get('remoteDaily',{})
        summary['remoteDailyAfter']=samples[-1].get('remoteDaily',{})
        summary['sampleMaxGapSeconds']=max((b['timestamp']-a['timestamp'] for a,b in zip(samples,samples[1:])),default=0)
        summary['impactComparison']=assessImpact(samples,read(base/'baselineSamples.json',[]))
        summary['nasCoverageNote']='NAS daily landed counters may include files published by concurrent live FTP recovery; use worker receipts to attribute new live downloads.'
        summary['tasksContinueAfterObservation']=True
        if summary['sampleMaxGapSeconds']>120:
            summary['findings'].append({'type':'samplingGap','detail':'A sample gap exceeded 120 seconds; results cover recorded intervals only.'})
        if not summary['findings']:
            summary['findings'].append({'type':'noSampledLinkOrReservePressure','detail':'No sampled link saturation or NAS disk reserve breach. This alone does not prove there is no shared upstream competition.'})
        atomic(base/'observationReport.json',summary)
        lines=['# Three-hour workload observation', '', 'Status: '+('Complete' if summary['complete'] else 'In progress'), 'Window: '+settings['startedAt']+' to '+settings['endsAt'], 'Samples: '+str(len(samples)), '', '| Host | New verified files | New verified GB | Live FTP avg MB/s | Historical avg MB/s | Min staging free GB |', '|---|---:|---:|---:|---:|---:|']
        for host,result in summary['hosts'].items():
            lines.append('| '+host+' | '+str(result['newVerifiedFiles'])+' | '+format(result['newVerifiedBytes']/1e9,'.3f')+' | '+format(result['liveDownloadAverageMBps'],'.3f')+' | '+format(result['historicalWriteAverageMBps'],'.3f')+' | '+format(result['minAvailableBytes']/1e9,'.2f')+' |')
        lines+=['',summary['note'],'']+[json.dumps(finding,ensure_ascii=False) for finding in summary['findings']]+['']+summary['impactComparison']['conclusions']
        (base/'observationReport.md').write_text('\n'.join(lines)+'\n')
        if summary['complete']:
            settings['complete']=True;settings['finishedAt']=now();atomic(base/'observation.json',settings)
            event(base,'OBSERVATION_COMPLETE',report=str(base/'observationReport.json'))

    def coordinator(base):
        cfg=read(base/'job.json',{})
        seen=read(base/'seen.json',{})
        states=read(base/'hostProbes.json',{})
        lastEnsure=0.0
        while read(base/'job.json',{}).get('enabled',False):
            try:
                cfg=read(base/'job.json',{})
                planningError = None
                try:
                    data=snapshot()
                    assigned,owners,counts,nasState=buildPlan(cfg,data,seen,states)
                except (Paused,OSError,ValueError) as exc:
                    planningError = str(exc)[-500:]
                    data={'generated_at':None}
                    assigned={host:[] for host in cfg['hosts']}
                    owners=read(base/'owners.json',{})
                    counts={'planningPaused':1}
                    nasState=read(nasBase/'state.json',{})
                receiverManifest=read(base/'receiverManifest.json',{'files':{}})
                for host,items in assigned.items():
                    for item in items:
                        receiverManifest['files'].setdefault(item['token'],item)
                atomic(base/'receiverManifest.json',receiverManifest)
                atomic(base/'seen.json',seen);atomic(base/'owners.json',owners)
                busy=nasState.get('pending_count',0)>0
                ensureDue=time.monotonic()-lastEnsure>30
                results={}
                def publish(host):
                    hostCfg=cfg['hosts'][host]
                    rate=hostCfg['rateBusy'] if busy else hostCfg['rateIdle']
                    old=states.get(host,{})
                    pressure=any(max(v.get('rxPct') or 0,v.get('txPct') or 0)>=80 for v in old.get('interfaces',{}).values())
                    if pressure:rate=min(rate,128000)
                    manifest={'updatedAt':now(),'host':host,'priority':'NAS copy > live FTP recovery > historical backfill','rateLimit':rate,'returnRateLimit':2000000 if busy else 10000000,'files':assigned[host]}
                    atomic(base/(host.rsplit('.',1)[1]+'Manifest.json'),manifest)
                    probe=syncHost(host,manifest,ensureDue)
                    return host,addRates(probe,states.get(host,{}))
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                    futures={pool.submit(publish,host):host for host in cfg['hosts']}
                    for future,host in futures.items():
                        try:
                            key,probe=future.result();results[key]=probe
                        except Exception as exc:
                            results[host]={**states.get(host,{}),'probeError':str(exc)[-500:],'workerAlive':False}
                states=results
                if ensureDue:lastEnsure=time.monotonic()
                atomic(base/'hostProbes.json',states)
                daily={}
                for row in data.get('files',[]):
                    if row[1]<(dt.datetime.now(timezone).date()-dt.timedelta(days=cfg.get('recentDays',3)-1)).isoformat() or not row[3]+row[4]:continue
                    day=daily.setdefault(row[1],{'remoteA':0,'remoteB':0,'remoteUnique':0,'localSizeMatched':0,'missingOrMismatch':0,'remoteConflicts':0,'remoteBytes':0,'localMatchedBytes':0})
                    day['remoteA']+=bool(row[3]);day['remoteB']+=bool(row[4]);day['remoteUnique']+=1
                    sizes=set(row[3]+row[4])
                    if len(sizes)!=1:day['remoteConflicts']+=1;continue
                    expected=next(iter(sizes));day['remoteBytes']+=expected
                    if row[2]=='matched':day['localSizeMatched']+=1;day['localMatchedBytes']+=expected
                    else:day['missingOrMismatch']+=1
                state={'dailyReconciliation':daily,'updatedAt':now(),'pid':os.getpid(),'phase':'watching','inventoryAt':data['generated_at'],'counts':counts,'hosts':{host:{'assignedFiles':len(assigned[host]),'assignedBytes':sum(x['expectedBytes'] for x in assigned[host]),'state':probe.get('state',{}),'alive':probe.get('workerAlive',False),'probeError':probe.get('probeError'),'availableBytes':probe.get('availableBytes')} for host,probe in states.items()},'nasPending':nasState.get('pending_count'),'error':planningError}
                atomic(base/'state.json',state)
                settings=read(base/'observation.json',{})
                if not settings and all(probe.get('workerAlive') for probe in states.values()):
                    start=time.time();atomic(base/'observation.json',{'startedAt':now(),'startedEpoch':start,'endsEpoch':start+10800,'endsAt':dt.datetime.fromtimestamp(start+10800,timezone).isoformat(timespec='seconds'),'complete':False})
                observation(base,cfg,states,nasState,counts)
            except Exception as exc:
                old=read(base/'state.json',{})
                atomic(base/'state.json',{**old,'updatedAt':now(),'phase':'yielding' if isinstance(exc,Paused) else 'retrying','error':str(exc)[-700:]})
                event(base,'COORDINATOR_RETRY',error=str(exc)[-700:])
            time.sleep(15)

    def main(argv):
        parser=argparse.ArgumentParser(description='Three-host live hourly ZIP recovery; NAS copy retains priority')
        parser.add_argument('role',choices=('coordinator','worker','ensure','proxy','status'))
        parser.add_argument('--base',type=Path,default=master)
        args=parser.parse_args(argv)
        base=args.base.resolve()
        if args.role=='status':
            print(json.dumps({'tasks':read(base/'state.json',{}),'observation':read(base/'observationReport.json',{})},ensure_ascii=False))
            return 0
        if args.role=='proxy':
            proxy(base);return 0
        base.mkdir(parents=True,exist_ok=True)
        if args.role=='ensure':
            ensure(base);return 0
        with (base/(args.role+'.lock')).open('a') as lock:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:return 0
            (base/(args.role+'.pid')).write_text(str(os.getpid()))
            if args.role=='coordinator':coordinator(base)
            else:worker(base)
        return 0

    module=ModuleType('download.liveRecovery')
    module.__dict__.update({key:value for key,value in locals().items() if key!='module'})
    return module


# 模块边界使用独立闭包，防止两个原脚本的同名函数和全局常量互相覆盖。
COPY = _buildCopyModule()
DIRECT_DOWNLOAD = _buildDirectDownloadModule()
DASHBOARD = _buildDashboardModule()

# 兼容已部署接收端及只读采集代码的 runpy.run_path() 访问。
# 导出不会改变模块内部作用域，也不会在导入时启动复制、下载或 HTTP 服务。
for _module in (COPY, DIRECT_DOWNLOAD, DASHBOARD):
    for _key, _value in vars(_module).items():
        if _key not in {"main", "__name__", "__doc__", "__file__", "__package__", "__loader__", "__spec__"}:
            globals()[_key] = _value

LIVE_RECOVERY = _buildLiveRecoveryModule()
dispatchLiveRecoveryReceiver = LIVE_RECOVERY.receiverDispatch

# ==================== 统一命令行入口 ====================
def _transferMain() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--src', type=Path, default=DEFAULT_SRC)
    ap.add_argument('--dst', type=Path, default=DEFAULT_DST)
    ap.add_argument('--log', type=Path, default=DEFAULT_LOG)
    ap.add_argument('--state', type=Path, default=DEFAULT_STATE)
    ap.add_argument('--pid', type=Path, default=DEFAULT_PID)
    ap.add_argument('--days', type=int, default=DISCOVERY_DAYS)
    ap.add_argument('--interval', type=float, default=POLL_SECONDS)
    ap.add_argument('--check-every', type=float, default=10.0)
    ap.add_argument('--oct-log', type=Path, default=DEFAULT_OCT_LOG)
    ap.add_argument('--oct-state', type=Path, default=DEFAULT_OCT_STATE)
    ap.add_argument('--oct-segments', type=int, default=4)
    ap.add_argument('--sync-src', type=Path, default=DEFAULT_SYNC_SRC)
    ap.add_argument('--sync-dst', type=Path, default=DEFAULT_SYNC_DST)
    ap.add_argument('--sync-log', type=Path, default=DEFAULT_SYNC_LOG)
    ap.add_argument('--sync-pid', type=Path, default=DEFAULT_SYNC_PID)
    ap.add_argument('--sync-target-source', default=DEFAULT_SYNC_TARGET_SOURCE)
    ap.add_argument('--sync-config-dir', type=Path, default=None, help='Directory containing readable sync_config.py')
    mode = ap.add_mutually_exclusive_group()
    ap.add_argument('--nas-live-base', type=Path, default=Path('/data/zip/logs/nas_live_copy_20261109'))
    mode.add_argument('--nas-live-mode', choices=('coordinator', 'worker', 'ensure', 'proxy', 'storage123', 'sink'))
    mode.add_argument('--keepalive', action='store_true')
    mode.add_argument('--worker', action='store_true')
    mode.add_argument('--catchup-today', action='store_true')
    mode.add_argument('--download-october', action='store_true')
    mode.add_argument('--sync-keepalive', action='store_true')
    mode.add_argument('--once', action='store_true')
    args = ap.parse_args()
    if args.nas_live_mode:
        if args.nas_live_mode=='sink':
            import shlex
            words=shlex.split(os.environ.get('NAS_COPY_REQUEST') or os.environ.get('SSH_ORIGINAL_COMMAND',''))
            print(json.dumps(COPY.dispatchNasReceiver(words,args.nas_live_base)),flush=True);return 0
        COPY.nasNamespace()['entry'](args.nas_live_mode, args.nas_live_base)
        return 0
    _ensureDirs(args.dst)
    if args.sync_keepalive:
        if shutil.which('rsync') is None:
            print('rsync not found in PATH', file=sys.stderr)
            return 2
        COPY.runSyncKeepalive(source=args.sync_src, target=args.sync_dst, log_path=args.sync_log, pid_path=args.sync_pid, expected_target_source=args.sync_target_source, check_every=args.check_every)
        return 0
    if args.download_october:
        try:
            if shutil.which('lftp') is None:
                raise RuntimeError('lftp not found in PATH')
            summary = DIRECT_DOWNLOAD.runDownloadOctober(args.dst, args.oct_log, args.oct_state, workers_segments=args.oct_segments, sync_config_dir=args.sync_config_dir)
        except Exception as err:
            try:
                log(args.oct_log, f'download_october abort err={err}')
            except Exception:
                print(f'download_october abort err={err}', file=sys.stderr)
            return 2
        return 1 if summary.get('fail') else 0
    if args.catchup_today:
        if not args.src.is_dir():
            print(f'src missing: {args.src}', file=sys.stderr)
            return 2
        summary = COPY.runCatchupToday(args.src, args.dst, args.log)
        return 1 if summary.get('failed') else 0
    if args.keepalive:
        worker_args = ['--src', str(args.src), '--dst', str(args.dst), '--log', str(args.log), '--state', str(args.state), '--pid', str(args.pid), '--days', str(args.days), '--interval', str(args.interval)]
        COPY.runKeepalive(script=Path(__file__).resolve(), worker_args=worker_args, log_path=args.log, pid_path=args.pid, check_every=args.check_every)
        return 0
    if args.once:
        if not args.src.is_dir():
            print(f'src missing: {args.src}', file=sys.stderr)
            return 2
        state = loadState(args.state)
        log(args.log, f'once_start pid={os.getpid()} days={args.days}')
        n = COPY.runWatchCycle(args.src, args.dst, args.days, args.log, state)
        saveState(args.state, state)
        log(args.log, f'once_done copied={n}')
        return 0
    return COPY.runWorker(args)

def main(argv=None):
    """按显式模块名或旧参数分派，保持现有任务入口兼容。"""
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0]=='liveRecovery':
        return LIVE_RECOVERY.main(args[1:])
    if args and args[0]=='dashboardQuery':
        return dashboardQueryMain(args[1:])
    if args and args[0]=='structuredQuery':
        return structuredQueryMain(args[1:])
    legacy_copy = Path(sys.argv[0]).name == "hd_zip_land_copy.py"
    selected = None
    if args and args[0] in {"copy", "direct", "dashboard"}:
        selected = args.pop(0)
    if selected is None and args in (["-h"], ["--help"]):
        parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
        parser.add_argument("module", nargs="?", choices=("copy", "direct", "dashboard"), help="选择文件内的功能模块")
        parser.print_help()
        return 0
    dashboard_flags = {"--render-only", "--serve", "--ensure-serving", "--nas-scan", "--local-monitor-once"}
    if selected is None:
        if any(arg in dashboard_flags or arg.startswith("--bind") or arg.startswith("--port") for arg in args):
            selected = "dashboard"
        elif legacy_copy or args:
            selected = "copy"
        else:
            selected = "dashboard"
    if selected == "direct" and "--download-october" not in args and not any(a in {"-h", "--help"} for a in args):
        args.insert(0, "--download-october")
    old_argv = sys.argv
    try:
        sys.argv = [old_argv[0], *args]
        if selected == "dashboard":
            return DASHBOARD.main() or 0
        return _transferMain()
    finally:
        sys.argv = old_argv


if __name__ == "__main__":
    raise SystemExit(main())
