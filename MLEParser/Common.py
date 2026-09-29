"""ETL 通用流程：path / unpack / decode / store，以及 mle 排队、chunk、状态调度。"""

from __future__ import annotations

import errno
import functools
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from io import BytesIO
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

TESLAWEB_ROOT = Path("/home/tesla_product/TeslaWeb/TeslaWeb")
if str(TESLAWEB_ROOT) not in sys.path:
    sys.path.insert(0, str(TESLAWEB_ROOT))

try:
    from GeneralFunc.TeslaWebConfig import getLogSFCParserMysqlConfig  # type: ignore  # noqa: E402
    _MYSQL_CONFIG_IMPORT_ERROR: BaseException | None = None
except Exception as exc:  # monitor --no-sync must remain available without site config
    _MYSQL_CONFIG_IMPORT_ERROR = exc

    def getLogSFCParserMysqlConfig() -> dict[str, Any]:
        raise RuntimeError(f"MySQL config unavailable: {type(_MYSQL_CONFIG_IMPORT_ERROR).__name__}")

HERE = Path(__file__).resolve().parent
MLA_BIN = HERE / "mlaTool" / "mla"
MYSQL_DATABASE = "TeslaDatabase"
QUEUE_DB = HERE / "etl_queue.sqlite"
SPOOL_DIR = HERE / "spool"
WORKER_LOG = HERE / "mleparser.log"
PROGRESS_JSON = HERE / "progress.json"
DEFAULT_CHUNK = 8
ZIP_PACKAGE_ROOT = Path("/mnt/HDZipPackage")
DEFAULT_SCAN_ROOT = ZIP_PACKAGE_ROOT / "fxhc_1h_zip"
FACTORY_FOLDERS = (
    "byd_1h_zip",
    "fxfs_1h_zip",
    "fxg_1h_zip",
    "fxhc_1h_zip",
    "fxht_1h_zip",
    "fxlh_1h_zip",
    "fxmg_1h_zip",
    "fxsj_1h_zip",
    "fxtj_1h_zip",
    "ty_1h_zip",
    "wia3_1h_zip",
    "widt_1h_zip",
    "wistron_1h_zip",
    "wistron2_1h_zip",
)

STATUS_TO_UNPACK = "toUnpack"
STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_STORED = "stored"
STATUS_FAILED = "failed"

TZ_SHANGHAI = timezone(timedelta(hours=8))
L1_ARCHIVE_EXT = r"(?:zip|7z|7za|rar|tar(?:\.(?:gz|bz2|xz))?|tgz|tbz2|txz)"
L1_HOURLY = re.compile(
    r"^(?P<cm>[A-Za-z0-9]+)_TestData_(?P<logType>[A-Za-z0-9]+)_"
    r"(?P<windowStart>\d{10})_(?P<windowEnd>\d{10})\." + L1_ARCHIVE_EXT + r"$",
    re.IGNORECASE,
)
L2_BOARD = re.compile(
    r"^(?P<cm>[^_]+)_(?P<site>[^_]+)_(?P<productPn>.+)_(?P<serialNumber>\d{10,})"
    r"_(?P<passFail>[PF])_(?P<station>[A-Za-z0-9-]+)_(?P<testedAt>\d{8}T\d{6}Z)",
)
# MLE L2 zip station token only (IOT/BAT/IST/…). Drop SFC assembly names and FLT- prefix.
TEST_STATIONS = frozenset({
    "IOT", "IO2", "BAT", "IST", "AST", "FLA", "FLB", "FLC",
    "FCT", "FC1", "FC2", "FPF", "FPT", "PDT", "CIS", "NVL",
    "DG3", "DG4", "DG5", "GN5", "BIT", "EFT", "ICT", "OQA",
    "CST", "DCT", "HST", "MCU", "BCK", "XLT", "FLASH_BAT",
})
ARCHIVE_NAME_RE = re.compile(
    r"\.(?:zip|7z|7za|rar|cab|iso|tar(?:\.(?:gz|bz2|xz))?|tgz|tbz2|txz|gz|bz2|xz)$",
    re.IGNORECASE,
)
DUMP_ARCHIVE_RE = re.compile(
    r"(?i)(?:sosreport|sos_report|existing_dump|node_crash_dump|private_map|\.sha256)",
)

MAX_DEPTH = 8
MAX_MEMBER_BYTES = 512 * 1024 * 1024
MAX_RATIO = 200
SPOOL_LIMIT = 32 * 1024 * 1024
SOURCE_FILE_NAME_WIDTH = 512
SEVEN_ZIP_TIMEOUT = 1800
TRANSIENT_ERRNO = {
    errno.ENOENT,
    errno.EIO,
    errno.EAGAIN,
    getattr(errno, "ESTALE", 116),
}


class ZipGuardError(RuntimeError):
    pass


def mysqlConfig() -> dict[str, Any]:
    cfg = dict(getLogSFCParserMysqlConfig())
    cfg["database"] = MYSQL_DATABASE
    return cfg


def mysqlConnect(autocommit: bool = False):
    import pymysql

    cfg = mysqlConfig()
    return pymysql.connect(
        host=cfg["ip"],
        user=cfg["user"],
        password=cfg["password"],
        port=int(cfg["port"]),
        database=cfg["database"],
        charset="utf8mb4",
        autocommit=autocommit,
    )


def nowIso() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256Bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def sha256File(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def asInt(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def asFloat(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def asBoolInt(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (int, float)):
        return 1 if value else 0
    text = str(value).strip().lower()
    if text in {"true", "yes", "1"}:
        return 1
    if text in {"false", "no", "0"}:
        return 0
    return None


def joinList(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, list):
        return ",".join("" if item is None else str(item) for item in value)
    return str(value)


def cleanSentinel(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.replace("\x00", "").strip()
        if stripped in {"", "NA", "N/A", "..."}:
            return None
        return stripped
    return value


def chunked(items: Sequence[Any], size: int) -> Iterator[list[Any]]:
    size = max(1, int(size))
    for index in range(0, len(items), size):
        yield list(items[index : index + size])


# --- path ---

def zuluToShanghai(stamp: str) -> str | None:
    try:
        utc = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return utc.astimezone(TZ_SHANGHAI).isoformat()


def parseBoardName(name: str) -> dict[str, str | None]:
    stem = name.rsplit("/", 1)[-1]
    if stem.lower().endswith(".zip"): 
        stem = stem[:-4]
    match = L2_BOARD.match(stem)
    if not match:
        return {
            "cm": None, "site": None, "productPn": None, "serialNumber": None,
            "passFail": None, "station": None, "testedAt": None, "testedAtLocal": None, "raw": stem,
        }
    parts = match.groupdict()
    return {
        "cm": parts["cm"],
        "site": parts["site"],
        "productPn": parts["productPn"],
        "serialNumber": parts["serialNumber"],
        "passFail": parts["passFail"],
        "station": parts["station"],
        "testedAt": parts["testedAt"],
        "testedAtLocal": zuluToShanghai(parts["testedAt"]),
        "raw": stem,
    }


def normalizeTestStation(raw: str | None) -> str | None:
    """Keep IOT/BAT/IST/FCT/… only. FLT-IOT → IOT; DIS_ASSY / 690_BINDING → None."""
    if raw is None:
        return None
    text = str(raw).strip().upper().replace(" ", "")
    if not text:
        return None
    text = text.replace("_", "-")
    if text.startswith("FLT-"):
        text = text[4:]
    compact = text.replace("-", "_")
    if compact in TEST_STATIONS:
        return compact
    return None


def stationFromPath(path: str | None) -> str | None:
    """Parse L2 board zip name the same way as parseBoardName, then whitelist."""
    parsed = parseLogicalPath(path or "")
    return normalizeTestStation((parsed.get("board") or {}).get("station"))


def createdTimeFromPath(path: str | None) -> datetime | None:
    """L2 zip testedAt (…_P_IOT_20260908T090552Z) as Shanghai naive datetime.

    Same L2 filename token as station, not Oplus PBR_BuiltDate and not
    the L1 hourly window (FXMG_TestData_GC12_2026090806_2026090807).
    """
    stamp = ((parseLogicalPath(path or "").get("board") or {}).get("testedAt"))
    if not stamp:
        return None
    try:
        utc = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return utc.astimezone(TZ_SHANGHAI).replace(tzinfo=None)


def normalizeNestedPath(text: str | None) -> str:
    """嵌套包层级一律用 /，兼容历史 logicalPath 里的 !。"""
    return str(text or "").replace("\\", "/").replace("!", "/")


def nestPrefix(logical: str) -> str:
    text = normalizeNestedPath(logical).rstrip("/")
    return f"{text}/" if text else ""


def parseLogicalPath(logical: str) -> dict[str, Any]:
    text = normalizeNestedPath(logical)
    parts = [part for part in text.split("/") if part]
    hourly = None
    hourlyIdx: int | None = None
    for index, part in enumerate(parts):
        match = L1_HOURLY.match(part)
        if match:
            hourly = match.groupdict()
            hourlyIdx = index
            break
    searchFrom = (hourlyIdx + 1) if hourlyIdx is not None else 0
    boardSrc = None
    for part in parts[searchFrom:]:
        parsed = parseBoardName(part)
        if parsed.get("serialNumber"):
            boardSrc = part
            break
    if boardSrc is None:
        boardSrc = parts[searchFrom] if len(parts) > searchFrom else (parts[0] if parts else logical)
    return {
        "hourly": hourly,
        "board": parseBoardName(boardSrc),
        "mleName": (parts[-1] if parts else logical),
        "logical": text or logical,
    }


def sourceFileNameFromJob(sourcePath: str | None, logicalPath: str | None) -> str:
    """小时包相对 HDZipPackage 的路径 + 嵌套成员，写入 sourceFileName。"""
    src = str(sourcePath or "").replace("\\", "/").strip()
    logical = normalizeNestedPath(logicalPath).strip()
    if not src:
        return stripZipPackageRoot(logical)
    zipName = Path(src).name
    if logical.startswith(zipName + "/"):
        name = src.rstrip("/") + logical[len(zipName):]
    elif logical == zipName or not logical:
        name = src
    elif logical.startswith("/"):
        name = logical
    else:
        name = f"{src.rstrip('/')}/{logical.lstrip('/')}"
    name = stripZipPackageRoot(name)
    if len(name) > SOURCE_FILE_NAME_WIDTH:
        raise ValueError(f"sourceFileName exceeds {SOURCE_FILE_NAME_WIDTH}: {len(name)} {name}")
    return name


def stripZipPackageRoot(path: str | None) -> str:
    """Drop /mnt/HDZipPackage from stored paths; keep fxhc_1h_zip/..."""
    text = normalizeNestedPath(path).strip()
    if not text:
        return ""
    root = str(ZIP_PACKAGE_ROOT).replace("\\", "/").rstrip("/")
    if text == root or text == root + "/":
        return ""
    prefix = root + "/"
    if text.startswith(prefix):
        return text[len(prefix):]
    if text.lower().startswith(prefix.lower()):
        return text[len(prefix):]
    return text


def shanghaiToday() -> date:
    return datetime.now(TZ_SHANGHAI).date()


def parseSinceDate(text: str | None) -> date:
    if not text or text.strip().lower() in {"today", "今日"}:
        return shanghaiToday()
    return datetime.strptime(text.strip(), "%Y-%m-%d").date()


def iterHourlyZips(
    since: date,
    until: date | None = None,
    logTypePrefix: str = "",
    factories: Sequence[str] = FACTORY_FOLDERS,
) -> Iterator[Path]:
    until = until or shanghaiToday()
    prefix = (logTypePrefix or "").upper()
    day = since
    while day <= until:
        rel = Path(f"{day:%Y}") / f"{day:%m}" / f"{day:%d}"
        for factory in factories:
            folder = ZIP_PACKAGE_ROOT / factory / rel
            if not folder.is_dir():
                continue
            try:
                names = sorted(folder.iterdir())
            except OSError:
                continue
            for path in names:
                if not path.is_file():
                    continue
                if ".part." in path.name or path.name.endswith(".part"):
                    continue
                match = L1_HOURLY.match(path.name)
                if not match:
                    continue
                if prefix and not match.group("logType").upper().startswith(prefix):
                    continue
                try:
                    if path.stat().st_size <= 0:
                        continue
                except OSError:
                    continue
                yield path
        day += timedelta(days=1)


def findScriptPids(scriptName: str, excludePid: int | None = None) -> list[int]:
    hits: list[int] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if excludePid is not None and pid == excludePid:
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        names = [Path(part.decode("utf-8", "replace")).name for part in raw.split(b"\0") if part]
        if scriptName == "MLEParser.py":
            if "MLEParser.py" in names and "MLEParserMonitor.py" not in names:
                # sidecar backfills must not occupy the worker lock
                if b"--backfill-" in raw:
                    continue
                hits.append(pid)
        elif scriptName in names:
            hits.append(pid)
    return hits


def workerPidAlive() -> int | None:
    pids = findScriptPids("MLEParser.py")
    return pids[0] if pids else None


def acquireWorkerLock() -> None:
    alive = workerPidAlive()
    if alive and alive != os.getpid():
        raise SystemExit(f"worker already running pid={alive}")


def releaseWorkerLock() -> None:
    return


def parseIso(stamp: str | None) -> datetime | None:
    if not stamp:
        return None
    try:
        value = datetime.fromisoformat(stamp)
    except ValueError:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value


def durationSec(startedAt: str | None, endedAt: str | None = None) -> float | None:
    start = parseIso(startedAt)
    if start is None:
        return None
    end = parseIso(endedAt) if endedAt else datetime.now(timezone.utc)
    if end is None:
        end = datetime.now(timezone.utc)
    return max(0.0, (end - start).total_seconds())


def formatDuration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = int(seconds)
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h{minutes:02d}m{secs:02d}s"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


# --- unpack ---

def isArchiveFileName(name: str) -> bool:
    base = name.replace("\\", "/").rsplit("/", 1)[-1]
    return ARCHIVE_NAME_RE.search(base) is not None


def archiveKind(name: str) -> str | None:
    if not isArchiveFileName(name):
        return None
    base = name.replace("\\", "/").rsplit("/", 1)[-1].lower()
    return "zip" if base.endswith(".zip") else "seven"


def isDumpArchiveName(name: str) -> bool:
    base = name.replace("\\", "/").rsplit("/", 1)[-1]
    return DUMP_ARCHIVE_RE.search(base) is not None


def _skipNested(logical: str, exc: BaseException) -> None:
    text = str(exc).replace("\n", " ")[:240]
    print(f"[unpack] skip nested {logical}: {text}", flush=True)


def _walkNested(logical: str, producer: Callable[[], Iterable[tuple[str, bytes]]]) -> Iterator[tuple[str, bytes]]:
    try:
        yield from producer()
    except (ZipGuardError, zipfile.BadZipFile, OSError, subprocess.TimeoutExpired) as exc:
        _skipNested(logical, exc)


def detectArchiveMagic(head: bytes) -> str | None:
    if head.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")):
        return "zip"
    if head.startswith(b"7z\xbc\xaf\x27\x1c"):
        return "seven"
    if head.startswith(b"Rar!\x1a\x07"):
        return "seven"
    if head.startswith(b"\x1f\x8b"):
        return "seven"
    if head.startswith(b"BZh"):
        return "seven"
    if head.startswith(b"\xfd7zXZ\x00"):
        return "seven"
    if head.startswith(b"MSCF"):
        return "seven"
    if len(head) >= 262 and head[257:262] == b"ustar":
        return "seven"
    return None


def _normalizeMemberName(raw: str) -> str | None:
    name = raw.replace("\\", "/")
    parts = [part for part in name.split("/") if part and part != "."]
    if any(part == ".." for part in parts):
        return None
    return "/".join(parts)


def _checkMember(info: zipfile.ZipInfo) -> None:
    uncompressed = info.file_size
    compressed = info.compress_size or 1
    if uncompressed > MAX_MEMBER_BYTES:
        raise ZipGuardError(f"member too large: {info.filename}")
    if uncompressed / compressed > MAX_RATIO and uncompressed > 1024 * 1024:
        raise ZipGuardError(f"zip bomb ratio: {info.filename}")


@functools.lru_cache(maxsize=1)
def _sevenZipBin() -> str:
    for name in ("7z", "7za"):
        path = shutil.which(name)
        if path:
            return path
    raise ZipGuardError("7z/7za not found")


def _tempArchivePath(dirPath: Path, name: str) -> Path:
    base = Path(name.replace("\\", "/")).name or "archive.bin"
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", base)[:120] or "archive.bin"
    return dirPath / safe


def _run7zExtract(archive: Path, outDir: Path) -> None:
    outDir.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [_sevenZipBin(), "x", "-aoa", "-y", f"-o{outDir}", "--", str(archive)],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=SEVEN_ZIP_TIMEOUT,
    )
    extracted = any(outDir.rglob("*"))
    if result.returncode > 1 and not extracted:
        err = (result.stderr or result.stdout).decode("utf-8", "replace")[:500]
        raise ZipGuardError(f"7z extract failed {archive.name}: {err}")
    if result.returncode > 1:
        err = (result.stderr or result.stdout).decode("utf-8", "replace")[:200]
        print(f"[unpack] 7z warning {archive.name}: {err}", flush=True)


def _walkExtractedTree(root: Path, prefix: str, depth: int) -> Iterator[tuple[str, bytes]]:
    if depth > MAX_DEPTH:
        _skipNested(prefix, ZipGuardError(f"zip nest deeper than {MAX_DEPTH}"))
        return
    rootResolved = root.resolve()
    files = sorted(path for path in root.rglob("*") if path.is_file())
    for file in files:
        try:
            resolved = file.resolve()
        except OSError:
            continue
        if rootResolved not in resolved.parents and resolved != rootResolved:
            continue
        rel = resolved.relative_to(rootResolved).as_posix()
        norm = _normalizeMemberName(rel)
        if not norm:
            continue
        logical = f"{prefix}{norm}" if prefix else norm
        try:
            size = resolved.stat().st_size
        except OSError as exc:
            _skipNested(logical, exc)
            continue
        if size > MAX_MEMBER_BYTES:
            _skipNested(logical, ZipGuardError(f"member too large: {logical}"))
            continue
        lower = norm.lower()
        if isDumpArchiveName(norm):
            continue
        kind = archiveKind(norm)
        if lower.endswith(".mle"):
            try:
                yield logical, resolved.read_bytes()
            except OSError as exc:
                _skipNested(logical, exc)
            continue
        if not kind:
            try:
                with resolved.open("rb") as handle:
                    head = handle.read(512)
            except OSError as exc:
                _skipNested(logical, exc)
                continue
            kind = detectArchiveMagic(head)
            if not kind:
                continue
        if kind == "zip":
            try:
                with zipfile.ZipFile(resolved) as nested:
                    yield from _walkZip(nested, nestPrefix(logical), depth + 1)
                continue
            except zipfile.BadZipFile:
                pass
            except (ZipGuardError, OSError) as exc:
                _skipNested(logical, exc)
                continue
        yield from _walkNested(
            logical,
            lambda resolved=resolved, logical=logical, depth=depth: _extract7zAndWalk(
                resolved, nestPrefix(logical), depth + 1
            ),
        )


def _extract7zAndWalk(archive: Path, prefix: str, depth: int) -> Iterator[tuple[str, bytes]]:
    if depth > MAX_DEPTH:
        _skipNested(prefix, ZipGuardError(f"zip nest deeper than {MAX_DEPTH}"))
        return
    with tempfile.TemporaryDirectory(prefix="mle_7z_") as tmp:
        outDir = Path(tmp) / "out"
        _run7zExtract(archive, outDir)
        yield from _walkExtractedTree(outDir, prefix, depth)


def _walkArchiveBytes(payload: bytes, name: str, prefix: str, depth: int) -> Iterator[tuple[str, bytes]]:
    if depth > MAX_DEPTH:
        _skipNested(prefix, ZipGuardError(f"zip nest deeper than {MAX_DEPTH}"))
        return
    if len(payload) > MAX_MEMBER_BYTES:
        raise ZipGuardError(f"read size exceeded: {name}")
    kind = archiveKind(name) or detectArchiveMagic(payload)
    if kind == "zip":
        try:
            with zipfile.ZipFile(BytesIO(payload)) as nested:
                yield from _walkZip(nested, prefix, depth)
            return
        except zipfile.BadZipFile:
            pass
    with tempfile.TemporaryDirectory(prefix="mle_arc_") as tmp:
        arc = _tempArchivePath(Path(tmp), name)
        arc.write_bytes(payload)
        yield from _extract7zAndWalk(arc, prefix, depth)


def _walkZip(zf: zipfile.ZipFile, prefix: str, depth: int) -> Iterator[tuple[str, bytes]]:
    if depth > MAX_DEPTH:
        _skipNested(prefix, ZipGuardError(f"zip nest deeper than {MAX_DEPTH}"))
        return
    for info in zf.infolist():
        if info.is_dir():
            continue
        norm = _normalizeMemberName(info.filename)
        if not norm:
            continue
        logical = f"{prefix}{norm}" if prefix else norm
        lower = norm.lower()
        isMle = lower.endswith(".mle")
        if isDumpArchiveName(norm):
            continue
        kind = archiveKind(norm)
        try:
            if not kind and not isMle:
                with zf.open(info, "r") as member:
                    head = member.read(512)
                kind = detectArchiveMagic(head)
                if not kind:
                    continue
            _checkMember(info)
            with zf.open(info, "r") as member:
                payload = member.read()
        except (ZipGuardError, OSError) as exc:
            _skipNested(logical, exc)
            continue
        if len(payload) > MAX_MEMBER_BYTES:
            _skipNested(logical, ZipGuardError(f"read size exceeded: {logical}"))
            continue
        if isMle and not kind:
            yield logical, payload
            continue
        nestedPrefix = nestPrefix(logical)
        if kind == "zip":
            try:
                with zipfile.ZipFile(BytesIO(payload)) as nested:
                    yield from _walkZip(nested, nestedPrefix, depth + 1)
                continue
            except zipfile.BadZipFile:
                pass
            except (ZipGuardError, OSError) as exc:
                _skipNested(logical, exc)
                continue
        yield from _walkNested(
            logical,
            lambda payload=payload, norm=norm, nestedPrefix=nestedPrefix, depth=depth: (
                _walkArchiveBytes(payload, norm, nestedPrefix, depth + 1)
            ),
        )


def _unpackOnce(path: Path) -> Iterator[tuple[str, bytes]]:
    prefix = nestPrefix(path.name)
    kind = archiveKind(path.name)
    if kind == "zip":
        try:
            with zipfile.ZipFile(path) as outer:
                yield from _walkZip(outer, prefix, 1)
            return
        except zipfile.BadZipFile:
            pass
    yield from _extract7zAndWalk(path, prefix, 1)


def unpackZip(zipPath: Path) -> Iterator[tuple[str, bytes]]:
    """解开小时包及其嵌套 zip/7z/tar/gz 等，产出 .mle。内层坏包跳过，不连坐整小时包。"""
    path = Path(zipPath)
    last: BaseException | None = None
    for attempt in range(4):
        try:
            yield from _unpackOnce(path)
            return
        except OSError as exc:
            last = exc
            if exc.errno not in TRANSIENT_ERRNO or attempt == 3:
                raise
            time.sleep(1.5 * (attempt + 1))
    if last:
        raise last


# --- decode ---

def decodeMleFile(mlePath: Path, timeout: int = 180) -> bytes:
    result = subprocess.run(
        [str(MLA_BIN), "-r", "json2", "-stdout", str(mlePath)],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"MLA exited {result.returncode}: {result.stderr.decode('utf-8', errors='replace')[:2000]}"
        )
    return result.stdout


def firstDocument(payload: bytes) -> dict[str, Any]:
    stripped = payload.lstrip()
    if stripped.startswith(b"["):
        data = json.loads(payload)
        if not data:
            raise RuntimeError("MLA returned an empty JSON array")
        return data[0]
    return json.loads(payload)


def decodeMleBytes(payload: bytes, timeout: int = 180) -> dict[str, Any]:
    with tempfile.NamedTemporaryFile(suffix=".mle", delete=True) as handle:
        handle.write(payload)
        handle.flush()
        raw = decodeMleFile(Path(handle.name), timeout=timeout)
    return firstDocument(raw)


def loadJsonFile(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        if not data:
            raise RuntimeError("empty JSON array")
        return data[0]
    return data


# --- store ---

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quoteIdent(name: str) -> str:
    if not IDENT_RE.match(name or ""):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return f"`{name}`"


def quoteSqlString(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def ensureSchema(ddl: str) -> None:
    conn = mysqlConnect()
    try:
        with conn.cursor() as cur:
            for stmt in ddl.split(";"):
                sql = stmt.strip()
                if sql:
                    cur.execute(sql)
        conn.commit()
    finally:
        conn.close()


def upsertRow(cur, table: str, cols: list[str], row: dict[str, Any]) -> int:
    placeholders = ", ".join(["%s"] * len(cols))
    colSql = ", ".join(quoteIdent(c) for c in cols)
    values = [row.get(c) for c in cols]
    assign = ", ".join(f"{quoteIdent(c)}=VALUES({quoteIdent(c)})" for c in cols)
    sql = (
        f"INSERT INTO {quoteIdent(table)} ({colSql}) VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {assign}, id=LAST_INSERT_ID(id)"
    )
    cur.execute(sql, values)
    return int(cur.lastrowid)


def executemany(cur, table: str, cols: list[str], rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0
    placeholders = ", ".join(["%s"] * len(cols))
    colSql = ", ".join(quoteIdent(c) for c in cols)
    assign = ", ".join(f"{quoteIdent(c)}=VALUES({quoteIdent(c)})" for c in cols)
    sql = (
        f"INSERT INTO {quoteIdent(table)} ({colSql}) VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {assign}"
    )
    cur.executemany(sql, [[row.get(c) for c in cols] for row in rows])
    return int(cur.rowcount or 0)


# --- JSON 对象字段监控：目录 + 标量自动加列（业务路径映射由调用方注入） ---

@dataclass(frozen=True)
class FieldWatchSpec:
    pathSuffix: str
    table: str | None
    mode: str
    skipKeys: frozenset[str] = field(default_factory=frozenset)
    keyMap: dict[str, str] = field(default_factory=dict)


def jsonKeyToColumn(key: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9]+", "_", str(key)).strip("_")
    if not cleaned:
        cleaned = "field"
    if cleaned[0].isdigit():
        cleaned = "f" + cleaned
    if "_" in cleaned:
        parts = cleaned.split("_")
        cleaned = parts[0].lower() + "".join(p[:1].upper() + p[1:] for p in parts[1:] if p)
    else:
        cleaned = cleaned[0].lower() + cleaned[1:]
    cleaned = cleaned[:64]
    if not IDENT_RE.match(cleaned):
        cleaned = "f_" + re.sub(r"[^A-Za-z0-9_]", "", cleaned)[:62]
    return cleaned or "field"


def _inferMysqlType(sampleType: str | None, maxStrLen: int) -> str:
    kind = sampleType or "str"
    if kind == "bool":
        return "TINYINT NULL"
    if kind == "int":
        return "BIGINT NULL"
    if kind in {"float", "int,float"}:
        return "DOUBLE NULL"
    if kind == "json":
        return "JSON NULL"
    if maxStrLen > 512:
        return "TEXT NULL"
    width = max(32, min(512, ((max(maxStrLen, 1) + 31) // 32) * 32))
    return f"VARCHAR({width}) NULL"


def _jsonValueKind(value: Any) -> tuple[str, str | None, int]:
    if value is None:
        return "scalar", "null", 0
    if isinstance(value, bool):
        return "scalar", "bool", 0
    if isinstance(value, int):
        return "scalar", "int", 0
    if isinstance(value, float):
        return "scalar", "float", 0
    if isinstance(value, str):
        return "scalar", "str", len(value)
    if isinstance(value, dict):
        return "object", "dict", 0
    if isinstance(value, list):
        return "array", "list", 0
    return "scalar", type(value).__name__, 0


def _scalarHasStoredValue(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str) and not value.strip():
        return False
    return True


def _sampleHasStoredValue(sampleType: str | None, maxStrLen: int) -> bool:
    if sampleType in (None, "null"):
        return False
    if sampleType == "str" and int(maxStrLen or 0) <= 0:
        return False
    return True


def _coerceWatchValue(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, str)):
        return value
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return str(value)


class EtlFieldWatch:
    """扫 JSON 对象、登记 etlJsonField、对已映射表的新标量 ALTER ADD COLUMN。"""

    def __init__(self, queueDb: Path = QUEUE_DB):
        self.queueDb = queueDb
        self.specs: tuple[FieldWatchSpec, ...] = ()
        self._columns: dict[str, set[str]] = {}
        self._pending: dict[tuple[str, str], dict[str, Any]] = {}
        # Catalog creation/migration is lazy in MLEParserMonitor.observeJsonDetect.
        # This keeps monitor --no-sync imports read-only.

    def setSpecs(self, specs: Sequence[FieldWatchSpec]) -> None:
        self.specs = tuple(specs)

    def _specForPath(self, path: str) -> FieldWatchSpec | None:
        for spec in self.specs:
            if path == spec.pathSuffix or path.endswith(spec.pathSuffix):
                return spec
        return None

    def observeReport(
        self,
        report: dict[str, Any],
        *,
        notify: bool = True,
        sourceName: str | None = None,
        product: str | None = None,
        sourceZip: str | None = None,
        sourceMle: str | None = None,
    ) -> list[dict[str, Any]]:
        alerts: list[dict[str, Any]] = []
        try:
            import MLEParserMonitor as _monitor
            seen, alerts = _monitor.observeJsonDetect(
                report,
                self.specs,
                self.queueDb,
                product=product,
                sourceZip=sourceZip,
                sourceMle=sourceMle,
                sourceName=sourceName,
            )
        except Exception as exc:
            print(f"[detect] observe failed, fallback walk: {exc}", flush=True)
            seen = {}
            self._walk(report, "$", seen)
            alerts = []
        for rec in seen.values():
            spec = self._specForPath(str(rec.get("parentPath") or ""))
            if spec is None or spec.mode != "scalar_columns":
                continue
            if rec.get("fieldName") in spec.skipKeys:
                continue
            mappedColumn = spec.keyMap.get(rec["fieldName"]) or jsonKeyToColumn(rec["fieldName"])
            if not spec.table or not mappedColumn:
                continue
            kind = rec.get("valueKind")
            if kind == "scalar":
                if not _sampleHasStoredValue(rec.get("sampleType"), int(rec.get("maxStrLen") or 0)):
                    continue
                sampleType = rec.get("sampleType")
                maxStrLen = rec.get("maxStrLen") or 0
            elif kind in {"object", "array", "objectArray"}:
                sampleType = "json"
                maxStrLen = rec.get("maxStrLen") or 0
            else:
                continue
            self._pending[(spec.table, mappedColumn)] = {
                "sampleType": sampleType,
                "maxStrLen": maxStrLen,
                "jsonPath": rec.get("jsonPath"),
            }
        if notify and alerts:
            try:
                import MLEParserMonitor as _monitor
                _monitor.notifyDetectAlerts(alerts, product=product, sourceName=sourceName, queueDb=self.queueDb)
            except Exception as exc:
                print(f"[detect] notify failed: {exc}", flush=True)
        return alerts

    def _walk(self, obj: Any, path: str, seen: dict[str, dict[str, Any]], depth: int = 0) -> None:
        if depth > 8:
            return
        eavEnds = (
            "SensorData", "SensorSummary", "SensorInfo", "Dies",
            "NvLinkLinkInfo", "NvLinkErrorCounterInfo", "PerLinkInfo",
            "CounterData", "Units",
        )
        stripped = path.rstrip("[]")
        if any(stripped.endswith("." + name) or stripped.endswith(name) for name in eavEnds) and stripped.count(".") >= 2:
            return
        if isinstance(obj, dict):
            for key, value in obj.items():
                child = f"{path}.{key}" if path != "$" else f"$.{key}"
                kind, sample, slen = _jsonValueKind(value)
                prev = seen.get(child)
                if prev is None:
                    seen[child] = {
                        "jsonPath": child, "parentPath": path, "fieldName": key,
                        "valueKind": kind, "sampleType": sample, "maxStrLen": slen,
                    }
                else:
                    prev["maxStrLen"] = max(prev["maxStrLen"], slen)
                    if prev["sampleType"] in (None, "null") and sample not in (None, "null"):
                        prev["sampleType"] = sample
                if isinstance(value, dict):
                    self._walk(value, child, seen, depth + 1)
                elif isinstance(value, list) and value and isinstance(value[0], dict):
                    for item in value[:40]:
                        if isinstance(item, dict):
                            self._walk(item, child + "[]", seen, depth + 1)
        elif isinstance(obj, list):
            for item in obj[:40]:
                self._walk(item, path if path.endswith("[]") else path + "[]", seen, depth + 1)

    def noteScalarColumn(
        self,
        table: str,
        column: str,
        value: Any,
        *,
        comment: str | None = None,
        jsonPath: str | None = None,
        jsonColumn: bool = False,
    ) -> None:
        """Register a scalar for ALTER ADD COLUMN; used when JSON walk skips EAV nests like Dies."""
        if not table or not column or not IDENT_RE.match(column) or value is None:
            return
        if jsonColumn or isinstance(value, (dict, list)):
            text = json.dumps(value, ensure_ascii=False, separators=(",", ":")) if isinstance(value, (dict, list)) else str(value)
            sample, slen = "json", len(text)
        elif isinstance(value, bool):
            sample, slen = "bool", 0
        elif isinstance(value, int):
            sample, slen = "int", 0
        elif isinstance(value, float):
            sample, slen = "float", 0
        else:
            text = str(value)
            sample, slen = "str", len(text)
        prev = self._pending.get((table, column))
        if prev is not None:
            prev["maxStrLen"] = max(int(prev.get("maxStrLen") or 0), slen)
            if sample == "json":
                prev["sampleType"] = "json"
            if comment and not prev.get("comment"):
                prev["comment"] = comment
            return
        self._pending[(table, column)] = {
            "sampleType": sample,
            "maxStrLen": slen,
            "jsonPath": jsonPath or f"$.Tests[].Results.SensorSummary.Dies.{column}",
            "comment": comment,
        }

    def collect(self, specSuffix: str, obj: dict[str, Any] | None) -> dict[str, Any]:
        if not isinstance(obj, dict):
            return {}
        spec = next((item for item in self.specs if item.pathSuffix == specSuffix), None)
        if spec is None:
            return {}
        out: dict[str, Any] = {}
        for key, value in obj.items():
            if key in spec.skipKeys:
                continue
            kind, _, _ = _jsonValueKind(value)
            jsonColumn = False
            if kind == "scalar":
                if not _scalarHasStoredValue(value):
                    continue
            elif kind in {"object", "array"}:
                if not value:
                    continue
                jsonColumn = True
            else:
                continue
            column = spec.keyMap.get(key) or jsonKeyToColumn(key)
            stored = _coerceWatchValue(value)
            out[column] = stored
            if spec.table:
                self.noteScalarColumn(
                    spec.table,
                    column,
                    value if jsonColumn else stored,
                    jsonPath=f"$.{spec.pathSuffix}.{key}",
                    jsonColumn=jsonColumn,
                )
        return out

    def existingColumns(self, table: str) -> set[str]:
        cached = self._columns.get(table)
        if cached is not None:
            return cached
        conn = mysqlConnect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COLUMN_NAME FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s
                    """,
                    (table,),
                )
                names = {row[0] for row in cur.fetchall()}
        finally:
            conn.close()
        self._columns[table] = names
        return names

    def ensureProductColumns(self, tables: dict[str, str]) -> list[str]:
        added: list[str] = []
        byTable: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        for (logical, column), meta in self._pending.items():
            byTable[logical][column] = meta
        conn = mysqlConnect()
        try:
            with conn.cursor() as cur:
                cur.execute("SET SESSION innodb_lock_wait_timeout = 180")
                for logical, columns in byTable.items():
                    table = tables.get(logical)
                    if not table:
                        continue
                    existing = self.existingColumns(table)
                    pending = [
                        (column, meta)
                        for column, meta in columns.items()
                        if column not in existing
                        and column != "boardInfo"
                        and IDENT_RE.match(column)
                    ]
                    if not pending:
                        continue
                    parts = []
                    for column, meta in pending:
                        clause = (
                            f"ADD COLUMN {quoteIdent(column)} "
                            f"{_inferMysqlType(meta.get('sampleType'), int(meta.get('maxStrLen') or 0))}"
                        )
                        comment = str(meta.get("comment") or "").strip()
                        if comment:
                            clause += f" COMMENT {quoteSqlString(comment)}"
                        parts.append(clause)
                    clause = ", ".join(parts)
                    try:
                        cur.execute(
                            f"ALTER TABLE {quoteIdent(table)} {clause}, ALGORITHM=INSTANT"
                        )
                    except Exception:
                        cur.execute(f"ALTER TABLE {quoteIdent(table)} {clause}")
                    existing.update(column for column, _ in pending)
                    self._columns[table] = existing
                    added.extend(f"{table}.{column}" for column, _ in pending)
                    print(
                        f"[schema-watch] {table}: add {', '.join(c for c, _ in pending)}",
                        flush=True,
                    )
            conn.commit()
        finally:
            conn.close()
        # One product/file at a time: do not leak this file's new columns onto the next product.
        self._pending.clear()
        return added

    def insertColumns(self, table: str, preferred: list[str], rows: list[dict[str, Any]]) -> list[str]:
        existing = self.existingColumns(table)
        needed: set[str] = set()
        for row in rows:
            needed.update(key for key in row if not str(key).startswith("_") and key != "id")
        ordered = [col for col in preferred if col in existing]
        extra = sorted(
            col for col in needed
            if col in existing and col not in ordered and IDENT_RE.match(col)
        )
        return ordered + extra


fieldWatch = EtlFieldWatch()


# --- scheduler ---

class EtlScheduler:
    """解压后 mle 排队、chunk 调度、状态机。"""

    def __init__(
        self,
        queueDb: Path = QUEUE_DB,
        spoolDir: Path = SPOOL_DIR,
        chunkSize: int = DEFAULT_CHUNK,
        readOnly: bool = False,
    ):
        self.queueDb = queueDb
        self.spoolDir = spoolDir
        self.chunkSize = chunkSize
        self.readOnly = readOnly
        if readOnly:
            self.conn = sqlite3.connect(f"file:{queueDb}?mode=ro", uri=True, timeout=30)
        else:
            self.spoolDir.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(str(queueDb), timeout=30)
        self.conn.row_factory = sqlite3.Row
        if readOnly:
            return
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS etlJob (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              kind TEXT NOT NULL,
              sourcePath TEXT NOT NULL,
              logicalPath TEXT,
              spoolPath TEXT,
              sha256 TEXT UNIQUE,
              status TEXT NOT NULL,
              error TEXT,
              extra TEXT,
              createdAt TEXT NOT NULL,
              updatedAt TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS etlJobRef (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              zipJobId INTEGER NOT NULL,
              mleJobId INTEGER NOT NULL,
              sourcePath TEXT NOT NULL,
              logicalPath TEXT NOT NULL,
              sha256 TEXT,
              shared INTEGER NOT NULL DEFAULT 0,
              createdAt TEXT NOT NULL,
              UNIQUE(zipJobId, logicalPath)
            )
            """
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_etlJobRef_mle ON etlJobRef(mleJobId)"
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_etlJobRef_zip ON etlJobRef(zipJobId)"
        )
        self.conn.execute(
            "UPDATE etlJob SET logicalPath=REPLACE(logicalPath, '!', '/') "
            "WHERE logicalPath IS NOT NULL AND instr(logicalPath, '!') > 0"
        )
        self.conn.commit()

    @staticmethod
    def _extraObject(raw: Any) -> dict[str, Any]:
        if isinstance(raw, dict):
            return dict(raw)
        if not raw:
            return {}
        try:
            value = json.loads(str(raw))
            return value if isinstance(value, dict) else {}
        except (TypeError, ValueError):
            return {}

    @staticmethod
    def _mergeObject(target: dict[str, Any], patch: dict[str, Any]) -> None:
        for key, value in patch.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                EtlScheduler._mergeObject(target[key], value)
            else:
                target[key] = value

    def _existingJob(
        self,
        kind: str,
        sourcePath: str,
        digest: str | None = None,
        logicalPath: str | None = None,
    ) -> sqlite3.Row | None:
        if digest:
            row = self.conn.execute(
                "SELECT * FROM etlJob WHERE sha256=?", (digest,)
            ).fetchone()
            if row:
                return row
        if logicalPath:
            logicalPath = normalizeNestedPath(logicalPath)
            return self.conn.execute(
                "SELECT * FROM etlJob WHERE kind=? AND sourcePath=? AND logicalPath=? "
                "ORDER BY id DESC LIMIT 1",
                (kind, sourcePath, logicalPath),
            ).fetchone()
        return self.conn.execute(
            "SELECT * FROM etlJob WHERE kind=? AND sourcePath=? ORDER BY id DESC LIMIT 1",
            (kind, sourcePath),
        ).fetchone()

    def updateMonitor(self, jobId: int, patch: dict[str, Any]) -> None:
        if self.readOnly:
            return
        row = self.conn.execute("SELECT extra FROM etlJob WHERE id=?", (jobId,)).fetchone()
        if row is None:
            return
        extra = self._extraObject(row["extra"])
        monitor = extra.setdefault("monitor", {})
        if not isinstance(monitor, dict):
            monitor = {}
            extra["monitor"] = monitor
        self._mergeObject(monitor, patch)
        monitor["snapshotAt"] = nowIso()
        self.conn.execute(
            "UPDATE etlJob SET extra=?, updatedAt=? WHERE id=?",
            (json.dumps(extra, ensure_ascii=False, default=str), nowIso(), jobId),
        )
        self.conn.commit()

    def _linkReference(
        self,
        mleJobId: int,
        sourcePath: str,
        logicalPath: str | None,
        digest: str | None,
        extra: dict[str, Any] | None,
        *,
        shared: bool,
    ) -> None:
        parent = (extra or {}).get("parentZipId")
        if not parent or not logicalPath:
            return
        self.conn.execute(
            """
            INSERT INTO etlJobRef (
              zipJobId, mleJobId, sourcePath, logicalPath, sha256, shared, createdAt
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(zipJobId, logicalPath) DO UPDATE SET
              mleJobId=excluded.mleJobId,
              sha256=excluded.sha256,
              shared=MAX(etlJobRef.shared, excluded.shared)
            """,
            (int(parent), mleJobId, sourcePath, logicalPath, digest, 1 if shared else 0, nowIso()),
        )

    def enqueue(
        self,
        kind: str,
        sourcePath: str,
        logicalPath: str | None = None,
        spoolPath: str | None = None,
        digest: str | None = None,
        extra: dict[str, Any] | None = None,
        status: str = STATUS_PENDING,
        error: str | None = None,
    ) -> int | None:
        stamp = nowIso()
        if logicalPath is not None:
            logicalPath = normalizeNestedPath(logicalPath)
        row = self._existingJob(kind, sourcePath, digest, logicalPath)
        if row:
            isShared = bool(
                digest
                and (
                    str(row["sourcePath"] or "") != sourcePath
                    or normalizeNestedPath(row["logicalPath"] or "") != (logicalPath or "")
                )
            )
            self._linkReference(int(row["id"]), sourcePath, logicalPath, digest, extra, shared=isShared)
            self.conn.commit()
            if row["status"] == STATUS_STORED:
                return None
            if row["status"] == STATUS_FAILED:
                self.setStatus(row["id"], status, error=None)
            return int(row["id"])
        cur = self.conn.execute(
            """
            INSERT INTO etlJob (kind, sourcePath, logicalPath, spoolPath, sha256, status, error, extra, createdAt, updatedAt)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind, sourcePath, logicalPath, spoolPath, digest, status, error,
                json.dumps(extra, ensure_ascii=False) if extra else None, stamp, stamp,
            ),
        )
        jobId = int(cur.lastrowid)
        self._linkReference(jobId, sourcePath, logicalPath, digest, extra, shared=False)
        self.conn.commit()
        return jobId

    def setStatus(self, jobId: int, status: str, error: str | None = None) -> None:
        row = self.conn.execute("SELECT extra FROM etlJob WHERE id=?", (jobId,)).fetchone()
        extra = self._extraObject(row["extra"] if row else None)
        monitor = extra.setdefault("monitor", {})
        if not isinstance(monitor, dict):
            monitor = {}
            extra["monitor"] = monitor
        monitor["status"] = status
        monitor["statusAt"] = nowIso()
        if error:
            monitor["error"] = str(error)[:2000]
        elif status != STATUS_FAILED:
            monitor.pop("error", None)
        self.conn.execute(
            "UPDATE etlJob SET status=?, error=?, extra=?, updatedAt=? WHERE id=?",
            (
                status, error, json.dumps(extra, ensure_ascii=False, default=str),
                nowIso(), jobId,
            ),
        )
        self.conn.commit()

    def resetStaleRunning(self) -> int:
        """Worker 被杀掉时 running 任务回收，zip 回 toUnpack，mle/json 回 pending。"""
        rows = self.listJobs(STATUS_RUNNING)
        for row in rows:
            nxt = STATUS_TO_UNPACK if row["kind"] == "zip" else STATUS_PENDING
            self.setStatus(int(row["id"]), nxt)
        return len(rows)

    def markFailed(self, kind: str, sourcePath: str, error: BaseException | str, logicalPath: str | None = None) -> int | None:
        text = str(error)[:2000]
        row = self.conn.execute(
            "SELECT id FROM etlJob WHERE sourcePath=? ORDER BY id DESC LIMIT 1",
            (sourcePath,),
        ).fetchone()
        if row:
            self.setStatus(int(row["id"]), STATUS_FAILED, error=text)
            return int(row["id"])
        return self.enqueue(kind, sourcePath, logicalPath=logicalPath, status=STATUS_FAILED, error=text)

    def listJobs(self, status: str, kind: str | None = None) -> list[sqlite3.Row]:
        if kind:
            return list(self.conn.execute(
                "SELECT * FROM etlJob WHERE status=? AND kind=? ORDER BY id", (status, kind)
            ))
        return list(self.conn.execute("SELECT * FROM etlJob WHERE status=? ORDER BY id", (status,)))

    def pendingChunks(self, kind: str, status: str = STATUS_PENDING) -> Iterator[list[sqlite3.Row]]:
        yield from chunked(self.listJobs(status, kind), self.chunkSize)

    def snapshot(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        byStatus = {
            str(row["status"]): int(row["n"])
            for row in self.conn.execute("SELECT status, COUNT(*) AS n FROM etlJob GROUP BY status")
        }
        byKindStatus = [
            {"kind": row["kind"], "status": row["status"], "count": int(row["n"])}
            for row in self.conn.execute(
                "SELECT kind, status, COUNT(*) AS n FROM etlJob GROUP BY kind, status ORDER BY kind, status"
            )
        ]
        running = [
            {
                "id": int(row["id"]),
                "kind": row["kind"],
                "sourcePath": row["sourcePath"],
                "logicalPath": row["logicalPath"],
                "updatedAt": row["updatedAt"],
            }
            for row in self.conn.execute(
                "SELECT id, kind, sourcePath, logicalPath, updatedAt FROM etlJob WHERE status=? ORDER BY id",
                (STATUS_RUNNING,),
            )
        ]
        failed = [
            {
                "id": int(row["id"]),
                "kind": row["kind"],
                "sourcePath": row["sourcePath"],
                "logicalPath": row["logicalPath"],
                "error": row["error"],
                "updatedAt": row["updatedAt"],
            }
            for row in self.conn.execute(
                "SELECT id, kind, sourcePath, logicalPath, error, updatedAt "
                "FROM etlJob WHERE status=? ORDER BY updatedAt DESC LIMIT 8",
                (STATUS_FAILED,),
            )
        ]
        payload = {
            "updatedAt": nowIso(),
            "workerPid": workerPidAlive(),
            "byStatus": byStatus,
            "byKindStatus": byKindStatus,
            "running": running,
            "failedRecent": failed,
            "totals": {
                "jobs": sum(byStatus.values()),
                "done": byStatus.get(STATUS_STORED, 0),
                "failed": byStatus.get(STATUS_FAILED, 0),
                "active": byStatus.get(STATUS_RUNNING, 0)
                + byStatus.get(STATUS_PENDING, 0)
                + byStatus.get(STATUS_TO_UNPACK, 0),
            },
        }
        if extra:
            payload.update(extra)
        return payload

    def renderProgress(self, extra: dict[str, Any] | None = None, showFailed: bool = True) -> str:
        snap = extra.get("_snapshot") if extra and "_snapshot" in extra else self.snapshot(extra)
        totals = snap.get("totals") or {}
        kindStatus = " ".join(
            f"{row['kind']}.{row['status']}={row['count']}" for row in snap.get("byKindStatus") or []
        )
        lines = [
            f"updated={snap.get('updatedAt')} workerPid={snap.get('workerPid') or '-'}",
            f"status {kindStatus or '(empty)'}",
            (
                f"jobs={totals.get('jobs', 0)} active={totals.get('active', 0)} "
                f"stored={totals.get('done', 0)} failed={totals.get('failed', 0)}"
            ),
        ]
        for item in snap.get("running") or []:
            name = item.get("logicalPath") or item.get("sourcePath")
            lines.append(f"running {item.get('kind')} id={item.get('id')} {name}")
        if showFailed:
            for item in (snap.get("failedRecent") or [])[:3]:
                err = (item.get("error") or "").replace("\n", " ")[:180]
                name = item.get("logicalPath") or item.get("sourcePath")
                lines.append(f"failed {item.get('kind')} id={item.get('id')} {name} {err}")
        return "\n".join(lines)

    def ingestPaths(self, paths: Iterable[Path]) -> int:
        items = list(paths)
        count = 0
        for index, path in enumerate(items, 1):
            print(f"[ingest] {index}/{len(items)} {path}", flush=True)
            try:
                if self.ingestPath(path):
                    count += 1
            except OSError as exc:
                print(f"[ingest] skip {path}: {exc}", flush=True)
                self.markFailed("zip", str(path), exc)
            if index == 1 or index == len(items) or index % 5 == 0:
                print(self.renderProgress(), flush=True)
        return count

    def writeSpool(self, stem: str, payload: bytes) -> Path:
        safe = re.sub(r"[^A-Za-z0-9._-]", "_", stem)[:80] or uuid.uuid4().hex
        path = self.spoolDir / f"{safe}.mle"
        if not path.exists():
            path.write_bytes(payload)
        return path

    def ingestPath(self, path: Path) -> int | None:
        source = str(path)
        try:
            path = path.resolve()
            source = str(path)
            suffix = path.suffix.lower()
            if not path.is_file() or path.stat().st_size <= 0:
                print(f"[ingest] skip missing {source}", flush=True)
                kind = "zip" if isArchiveFileName(path.name) else suffix.lstrip(".") or "zip"
                return self.markFailed(kind, source, "missing or empty")
            if isArchiveFileName(path.name):
                size = path.stat().st_size
                extra = {
                    "fileSize": size,
                    "monitor": {
                        "stage": "zipQueued", "diskStatus": "complete",
                        "sourceBytes": size, "queuedAt": nowIso(),
                    },
                }
                return self.enqueue("zip", source, extra=extra, status=STATUS_TO_UNPACK)
            if suffix == ".mle":
                payload = path.read_bytes()
                digest = sha256Bytes(payload)
                spool = self.writeSpool(digest, payload)
                extra = {"monitor": {"stage": "spooled", "sourceBytes": len(payload)}}
                return self.enqueue(
                    "mle", source, logicalPath=path.name, spoolPath=str(spool),
                    digest=digest, extra=extra,
                )
            if suffix == ".json":
                extra = {"monitor": {"stage": "queued", "sourceBytes": path.stat().st_size}}
                return self.enqueue("json", source, logicalPath=path.name, extra=extra)
            return None
        except OSError as exc:
            print(f"[ingest] skip {source}: {exc}", flush=True)
            kind = "zip" if isArchiveFileName(source) else "mle"
            return self.markFailed(kind, source, exc)

    def ingestTree(self, root: Path) -> int:
        if root.is_file():
            return 1 if self.ingestPath(root) else 0
        count = 0
        for path in sorted(root.rglob("*")):
            if path.is_file() and (
                path.suffix.lower() in {".mle", ".json"} or isArchiveFileName(path.name)
            ):
                if self.ingestPath(path):
                    count += 1
        return count

    def run(
        self,
        processJob: Callable[[dict[str, Any]], None],
        unpackFn: Callable[[Path], Iterable[tuple[str, bytes]]] | None = None,
    ) -> dict[str, int]:
        unpackFn = unpackFn or unpackZip
        stats = {"unpacked": 0, "stored": 0, "failed": 0, "chunks": 0}
        zipJobs = self.listJobs(STATUS_TO_UNPACK, "zip")
        for index, job in enumerate(zipJobs, 1):
            print(f"[unpack] {index}/{len(zipJobs)} {job['sourcePath']}", flush=True)
            self.setStatus(job["id"], STATUS_RUNNING)
            unpackStarted = time.monotonic()
            unpackedHere = 0
            queuedHere = 0
            sharedHere = 0
            self.updateMonitor(job["id"], {"stage": "unpack", "unpackStartedAt": nowIso()})
            try:
                for logical, payload in unpackFn(Path(job["sourcePath"])):
                    digest = sha256Bytes(payload)
                    existing = self._existingJob("mle", job["sourcePath"], digest, logical)
                    if existing is None:
                        spool = self.writeSpool(digest, payload)
                        spoolPath = str(spool)
                        queuedHere += 1
                    else:
                        spoolPath = str(existing["spoolPath"] or "") or None
                        isShared = (
                            str(existing["sourcePath"] or "") != str(job["sourcePath"])
                            or normalizeNestedPath(existing["logicalPath"] or "")
                            != normalizeNestedPath(logical)
                        )
                        sharedHere += int(isShared)
                    self.enqueue(
                        "mle", job["sourcePath"], logicalPath=logical,
                        spoolPath=spoolPath, digest=digest,
                        extra={
                            "parentZipId": job["id"],
                            "monitor": {
                                "stage": "spooled", "sourceBytes": len(payload),
                                "sourceZip": job["sourcePath"], "sourceMle": logical,
                            },
                        },
                    )
                    unpackedHere += 1
                    stats["unpacked"] += 1
                    if unpackedHere % 20 == 0:
                        self.updateMonitor(job["id"], {
                            "physicalMleCount": unpackedHere,
                            "queuedMleCount": queuedHere,
                            "sharedMleCount": sharedHere,
                        })
                        print(f"[unpack] mles={unpackedHere} {logical}", flush=True)
                self.updateMonitor(job["id"], {
                    "stage": "unpackDone",
                    "physicalMleCount": unpackedHere,
                    "queuedMleCount": queuedHere,
                    "sharedMleCount": sharedHere,
                    "unpackElapsedSec": round(time.monotonic() - unpackStarted, 6),
                    "unpackSuccess": True,
                })
                self.setStatus(job["id"], STATUS_STORED)
                print(
                    f"[unpack] stored {index}/{len(zipJobs)} mles=+{unpackedHere} "
                    f"new={queuedHere} shared={sharedHere} {job['sourcePath']}",
                    flush=True,
                )
            except Exception as exc:
                self.updateMonitor(job["id"], {
                    "stage": "unpackFailed", "unpackSuccess": False,
                    "physicalMleCount": unpackedHere, "queuedMleCount": queuedHere,
                    "sharedMleCount": sharedHere,
                    "unpackElapsedSec": round(time.monotonic() - unpackStarted, 6),
                    "error": str(exc)[:2000],
                })
                self.setStatus(job["id"], STATUS_FAILED, str(exc)[:2000])
                stats["failed"] += 1
                print(f"[unpack] failed {index}/{len(zipJobs)} {job['sourcePath']} {exc}", flush=True)
            if index == 1 or index == len(zipJobs) or index % 5 == 0:
                print(self.renderProgress(showFailed=False), flush=True)
        for kind in ("mle", "json"):
            for chunk in self.pendingChunks(kind):
                stats["chunks"] += 1
                for job in chunk:
                    self._runOne(job, processJob, stats)
        print(self.renderProgress(), flush=True)
        return stats

    def _runOne(self, job: sqlite3.Row, processJob: Callable[[dict[str, Any]], None], stats: dict[str, int]) -> None:
        self.setStatus(job["id"], STATUS_RUNNING)
        overallStarted = time.monotonic()
        self.updateMonitor(job["id"], {"stage": "starting", "processingStartedAt": nowIso()})
        payload = dict(job)
        payload["_queueDb"] = str(self.queueDb)
        if payload.get("extra"):
            try:
                payload["extra"] = json.loads(payload["extra"])
            except json.JSONDecodeError:
                payload["extra"] = {}
        try:
            processJob(payload)
            self.updateMonitor(job["id"], {
                "stage": "stored", "processingSuccess": True,
                "processingElapsedSec": round(time.monotonic() - overallStarted, 6),
            })
            self.setStatus(job["id"], STATUS_STORED)
            stats["stored"] += 1
        except Exception as exc:
            self.updateMonitor(job["id"], {
                "stage": "failed", "processingSuccess": False,
                "processingElapsedSec": round(time.monotonic() - overallStarted, 6),
                "error": str(exc)[:2000],
            })
            self.setStatus(job["id"], STATUS_FAILED, str(exc)[:2000])
            stats["failed"] += 1
        total = stats["stored"] + stats["failed"]
        if total == 1 or total % 10 == 0:
            print(
                f"[store] stored={stats['stored']} failed={stats['failed']} "
                f"{job['kind']} {job['logicalPath'] or job['sourcePath']}",
                flush=True,
            )
            print(self.renderProgress(), flush=True)


def updateJobMonitor(
    jobId: int | None,
    patch: dict[str, Any],
    queueDb: Path | str = QUEUE_DB,
) -> None:
    """Merge a worker phase snapshot into etlJob.extra.monitor without a sidecar file."""
    if not jobId:
        return
    conn = sqlite3.connect(str(queueDb), timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT extra FROM etlJob WHERE id=?", (int(jobId),)).fetchone()
        if row is None:
            return
        extra = EtlScheduler._extraObject(row["extra"])
        monitor = extra.setdefault("monitor", {})
        if not isinstance(monitor, dict):
            monitor = {}
            extra["monitor"] = monitor
        EtlScheduler._mergeObject(monitor, patch)
        monitor["snapshotAt"] = nowIso()
        conn.execute(
            "UPDATE etlJob SET extra=?, updatedAt=? WHERE id=?",
            (json.dumps(extra, ensure_ascii=False, default=str), nowIso(), int(jobId)),
        )
        conn.commit()
    finally:
        conn.close()
