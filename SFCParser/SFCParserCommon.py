#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==========================================================
SFCParserCommon.py
SFC ETL shared infrastructure (refactor V1.0)
==========================================================

Final structure (per refactor spec):
    - Exceptions (unified hierarchy)
    - Logger
    - ConfigManager
    - SecurityUtils / PathWhitelist
    - ConnectionPool (+ ConnectionManager backward-compat shell)
    - LockManager
    - CsvStreamReader
    - BatchWriter
    - MergeEngine
    - RetryEngine
    - MetricsCollector
    - TableManager
    - DateTimeCache / LRUDeduplicator
    - StreamingPipeline (PipelineContext / GroupBuffer / ChunkExecutor)
    - SfcEtlOrchestrator
    - SfcEtlBase

Dependency rule:  Parser -> SfcEtlBase -> Common -> DB / FS  (one-way)

Notes:
    - Business logic is NOT modified. Any field-name tables that look
      business-flavored (time columns, historyKey fields, iteration defaults)
      are kept as parametrizable defaults so that Parsers inject the actual
      business intent. Common itself does not contain branching business code.
    - Backward compatibility: legacy names (CsvStreamer, LoadDataExecutor,
      RetryPolicy, TableLockManager, AdaptiveConfig, AdaptiveChunkSizer,
      MergeStrategy, FlowContext, ConnectionManager, etc.) are preserved as
      aliases of the new names. External modules (e.g. sfcPerformanceMonitor)
      continue to work unchanged.

Dependencies: pymysql, python-dateutil
==========================================================
"""

# ============================================================
# Imports
# ============================================================

import os
import re
import csv
import time
import uuid
import queue
import random
import hashlib
import logging
import datetime
import threading
import traceback
from abc import ABC, abstractmethod
from collections import defaultdict, OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import (
    Optional, List, Dict, Any, Tuple, Iterator, Union, Callable, Set,
)

import pymysql
from dateutil.parser import parse as dateParse


# ============================================================
# Module-private logger backbone (Logger facade is the public API)
# ============================================================

_baseLogger = logging.getLogger("SFCParserCommon")


# ============================================================
# Section A: Unified Exception Hierarchy (Spec #15)
# ============================================================

class SfcEtlError(Exception):
    """Base class for all SFC ETL errors."""


class ConfigurationError(SfcEtlError):
    """Invalid or missing configuration."""


class CsvReadError(SfcEtlError):
    """CSV open/decode/stream failure."""


class ValidationError(SfcEtlError):
    """Row/data validation failure (kept for diagnostics; not raised in main flow)."""


class DatabaseError(SfcEtlError):
    """Database connectivity / DDL / DML failure (infrastructure boundary)."""


class MergeError(SfcEtlError):
    """Staging→target merge failure."""


class RetryExhaustedError(SfcEtlError):
    """Raised when RetryEngine exhausts attempts (wraps last cause)."""

    def __init__(self, message: str, cause: Optional[BaseException] = None):
        super().__init__(message)
        self.__cause__ = cause


# ============================================================
# Section B: Logger (Spec §Logger)
# ============================================================

class Logger:
    """
    Unified logging facade.

    Use `Logger.info / warn / error / exception` everywhere in business code.
    Internally delegates to a stdlib logger so `*args` lazy-format keeps working.
    A `getLogger(name)` helper lets each Parser keep its own logger name.
    """

    _default = _baseLogger
    _byName: Dict[str, logging.Logger] = {}
    _lock = threading.Lock()

    @classmethod
    def getLogger(cls, name: Optional[str] = None) -> logging.Logger:
        if not name:
            return cls._default
        with cls._lock:
            lg = cls._byName.get(name)
            if lg is None:
                lg = logging.getLogger(name)
                cls._byName[name] = lg
            return lg

    @staticmethod
    def info(msg, *args, **kwargs):
        _baseLogger.info(msg, *args, **kwargs)

    @staticmethod
    def warn(msg, *args, **kwargs):
        _baseLogger.warning(msg, *args, **kwargs)

    # Alias to match stdlib spelling (Spec says info/warn/error/exception; we
    # also accept `warning` to ease incremental migration).
    warning = warn

    @staticmethod
    def error(msg, *args, **kwargs):
        _baseLogger.error(msg, *args, **kwargs)

    @staticmethod
    def exception(msg, *args, **kwargs):
        _baseLogger.exception(msg, *args, **kwargs)

    @staticmethod
    def debug(msg, *args, **kwargs):
        _baseLogger.debug(msg, *args, **kwargs)


# Module-level shorthand (kept so older code paths inside Common continue to
# work; new code should use `Logger.xxx`). This is NOT a third logger — it
# resolves to the same backbone instance.
logger = _baseLogger


# ============================================================
# Section C: SecurityUtils + PathWhitelist (Spec §Safety #10)
# ============================================================

class SecurityUtils:
    """SQL injection defense + path sanitization (all static)."""

    @staticmethod
    def sanitizeTableName(name: str) -> str:
        if not name:
            raise ValueError("Empty table name")
        safe = re.sub(r'[^a-zA-Z0-9_]', '_', name)[:64]
        if not safe:
            raise ValueError("Invalid table name after sanitize")
        return safe

    @staticmethod
    def quoteIdentifier(name: str) -> str:
        return f"`{SecurityUtils.sanitizeTableName(name)}`"

    @staticmethod
    def escapeSqlLiteral(value: str) -> str:
        if value is None:
            return ""
        return value.replace("\\", "\\\\").replace("'", "\\'")

    @staticmethod
    def sanitizeFilename(name: str) -> str:
        if not name:
            return "unknown"
        safe = re.sub(r'[^a-zA-Z0-9_\-\.]', '_', name)
        if safe.startswith('.'):
            safe = f"safe_{safe}"
        return safe[:255]


class PathWhitelist:
    """LOAD DATA INFILE path whitelist."""

    def __init__(self, allowedDirs: List[str]):
        self.allowedDirs = [os.path.realpath(d) for d in allowedDirs]

    def isAllowed(self, filePath: str) -> bool:
        try:
            realPath = os.path.realpath(filePath)
            return any(
                realPath.startswith(allowed + os.sep) or realPath == allowed
                for allowed in self.allowedDirs
            )
        except Exception:
            return False

    def validate(self, filePath: str) -> str:
        if not self.isAllowed(filePath):
            raise ConfigurationError(f"Path not in whitelist: {filePath}")
        return os.path.realpath(filePath)


# ============================================================
# Section D: ConfigManager (Spec §ConfigManager)
# ============================================================

DEFAULT_TARGET_DATABASE = "TeslaDatabase"


def resolveMysqlConfig() -> Dict:
    """Resolve MySQL config from the project-wide helper (delegated)."""
    from GeneralFunc.TeslaWebConfig import getLogSFCParserMysqlConfig
    return getLogSFCParserMysqlConfig()


def buildRawConnConfig(
    mysqlConfig: Dict,
    database: str = DEFAULT_TARGET_DATABASE,
) -> Dict:
    """Build a pymysql.connect(**cfg) ready dict."""
    return {
        "host": mysqlConfig.get("ip"),
        "port": int(mysqlConfig.get("port", 3306)),
        "user": mysqlConfig.get("user"),
        "password": mysqlConfig.get("password"),
        "database": database,
        "charset": "utf8mb4",
        "local_infile": True,
        "autocommit": False,
        "connect_timeout": 60,
        "read_timeout": int(os.environ.get("SFC_DB_READ_TIMEOUT_SEC", "3600")),
        "write_timeout": int(os.environ.get("SFC_DB_WRITE_TIMEOUT_SEC", "3600")),
    }


class ConfigManager:
    """
    Unified configuration facade.

    Covers: MySQL / CSV / LOAD DATA / Chunk / Retry / Path / Runtime.
    Contains NO SQL and NO business logic — only knobs.
    """

    # ---------- MySQL ----------
    DEFAULT_DATABASE = DEFAULT_TARGET_DATABASE

    @staticmethod
    def mysql(mysqlConfig: Dict, database: str = DEFAULT_TARGET_DATABASE) -> Dict:
        return buildRawConnConfig(mysqlConfig, database)

    @staticmethod
    def resolveMysqlConfig() -> Dict:
        return resolveMysqlConfig()

    # ---------- CSV ----------
    CSV_DEFAULT_ENCODINGS: Tuple[str, ...] = ('utf-8-sig', 'utf-8', 'latin-1')
    CSV_SKIP_ROWS: int = 2  # SFC standard: skip first 2 rows; row 2 is header

    # ---------- LOAD DATA ----------
    # NOTE: The following table maps the LOAD DATA SET-clause variables to the
    # actual target columns that need NULL/zero-date normalization. It is the
    # *union* over Process/Material/Order/FA — each Parser only emits the
    # subset it needs. This keeps Common free of per-parser branching.
    LOAD_VAR_TO_COL: Dict[str, str] = {
        "@startTime":          "startTime",
        "@endTime":            "endTime",
        "@cDate":              "cDate",
        "@productionFailTime": "productionFailTime",
        "@faStartTime":        "faStartTime",
        "@faEndTime":          "faEndTime",
    }
    # Columns whose empty / zero-date values should be normalized to NULL in
    # the batch-insert fallback path. Mirrors LOAD_VAR_TO_COL targets.
    DATETIME_NULLABLE_COLUMNS: Tuple[str, ...] = (
        "startTime", "endTime", "cDate",
        "productionFailTime", "faStartTime", "faEndTime",
    )

    # ---------- Chunk ----------
    CHUNK_TARGET_SECONDS: float = 10.0
    CHUNK_MIN_SIZE: int = int(os.environ.get("SFC_CHUNK_MIN_SIZE", "50000"))
    CHUNK_MAX_SIZE: int = int(os.environ.get("SFC_CHUNK_MAX_SIZE", "1000000"))

    # ---------- Retry ----------
    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_BASE_DELAY: float = 0.5
    RETRY_MAX_DELAY: float = 30.0

    # ---------- Path ----------
    DEFAULT_TEMP_DIR: str = "/tmp/sfc_etl"

    # ---------- Runtime ----------
    @staticmethod
    def envBool(name: str, default: bool = False) -> bool:
        raw = os.environ.get(name)
        if raw is None:
            return default
        return raw.strip() == "1" or raw.strip().lower() == "true"

    @staticmethod
    def envInt(name: str, default: int) -> int:
        try:
            return int(os.environ.get(name, default))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def envStr(name: str, default: str) -> str:
        return os.environ.get(name, default)

    # ---------- Adaptive chunk-size helpers (legacy AdaptiveConfig API) ----
    @staticmethod
    def chunkSize(
        fileSizeBytes: int,
        flowType: Optional[str] = None,
        loadLevel: Optional[str] = None,
    ) -> int:
        sizer = AdaptiveChunkSizer(fileSizeBytes, flowType or "process")
        return sizer.initialChunkSize(loadLevel)

    @staticmethod
    def maxWorkers(loadLevel: str = "medium") -> int:
        return {"low": 4, "medium": 2, "high": 1}.get(loadLevel, 2)

    @staticmethod
    def detectLoadLevel(
        threadsRunning: Optional[int] = None,
        rowLockWaits: Optional[int] = None,
    ) -> str:
        if threadsRunning is None and rowLockWaits is None:
            return "medium"
        if (threadsRunning and threadsRunning >= 24) or \
                (rowLockWaits and rowLockWaits >= 5):
            return "high"
        if (threadsRunning and threadsRunning >= 12) or \
                (rowLockWaits and rowLockWaits >= 1):
            return "medium"
        return "low"


# Backward-compatible alias
AdaptiveConfig = ConfigManager


class AdaptiveChunkSizer:
    """
    Dynamic chunk size calculator (file size / flow type / DB load / feedback).
    Pure infrastructure — no business decisions here.
    """

    FLOW_INFLATION_FACTOR = {
        "process": 1.0, "material": 0.5, "fa": 1.0, "order": 1.0,
    }
    LOAD_FACTOR = {"low": 1.0, "medium": 0.7, "high": 0.4}

    def __init__(
        self,
        fileSize: int,
        flowType: str = "process",
        target_chunk_seconds: float = ConfigManager.CHUNK_TARGET_SECONDS,
        min_size: int = ConfigManager.CHUNK_MIN_SIZE,
        max_size: int = ConfigManager.CHUNK_MAX_SIZE,
    ):
        self.fileSize = fileSize
        self.flowType = flowType
        self.target_chunk_seconds = target_chunk_seconds
        self.min_size = min_size
        self.max_size = max_size
        self._currentSize: Optional[int] = None

    def initialChunkSize(self, loadLevel: Optional[str] = None) -> int:
        override = os.environ.get("SFC_CHUNK_INITIAL_SIZE", "").strip()
        if override.isdigit():
            base = int(override)
        elif self.fileSize <= 200 * 1024 * 1024:
            base = 100_000
        elif self.fileSize <= 2 * 1024 * 1024 * 1024:
            base = 300_000
        else:
            base = 500_000

        if not override.isdigit():
            base = int(base * self.FLOW_INFLATION_FACTOR.get(self.flowType, 1.0))
        if loadLevel:
            base = int(base * self.LOAD_FACTOR.get(loadLevel, 1.0))

        size = max(self.min_size, min(self.max_size, base))
        self._currentSize = size
        return size

    def feedback(
        self,
        chunkRows: int,
        durationMs: int,
        loadLevel: Optional[str] = None,
    ) -> int:
        if chunkRows <= 0 or durationMs <= 0:
            return self._currentSize or self.initialChunkSize(loadLevel)

        actualSec = durationMs / 1000.0
        target = self.target_chunk_seconds
        current = self._currentSize or self.initialChunkSize(loadLevel)

        if actualSec < target * 0.5:
            newSize = min(self.max_size, int(current * 1.5))
        elif actualSec > target * 2:
            newSize = max(self.min_size, int(current * 0.6))
        else:
            newSize = current

        if loadLevel:
            newSize = int(newSize * self.LOAD_FACTOR.get(loadLevel, 1.0))
            newSize = max(self.min_size, min(self.max_size, newSize))

        self._currentSize = newSize
        return newSize

    def currentSize(self) -> int:
        return self._currentSize or self.initialChunkSize()


# ============================================================
# Section E: ConnectionPool (+ legacy ConnectionManager shell)
# ============================================================

@dataclass
class _PooledConnection:
    conn: Any
    createdAt: float
    lastUsedAt: float
    useCount: int = 0


class ConnectionPool:
    """
    Self-contained PyMySQL connection pool (stdlib only).

    Responsibilities (Spec §ConnectionPool):
        - acquire / release  (context manager)
        - ping / health check
        - dynamic scaling (initial=4, hard_max=32, growth_step=2)
        - DB-load aware: skip growth under high load
        - idle reclamation by background cleaner thread
    """

    HARD_MAX = 32
    INITIAL_MAX = 4
    GROWTH_STEP = 2
    MIN_IDLE = 1

    def __init__(
        self,
        mysqlConfig: Dict,
        database: str = DEFAULT_TARGET_DATABASE,
        idle_timeout: float = 300.0,
        acquire_timeout: float = 30.0,
        validation_interval: float = 30.0,
        hard_max: int = HARD_MAX,
        initial_max: int = INITIAL_MAX,
    ):
        self.config = buildRawConnConfig(mysqlConfig, database)
        self.idle_timeout = idle_timeout
        self.acquire_timeout = acquire_timeout
        self.validation_interval = validation_interval
        self.hard_max = hard_max
        self.currentMax = initial_max

        self._idleQueue: "queue.Queue[_PooledConnection]" = queue.Queue()
        self._allConnections: Set[int] = set()
        self._lock = threading.RLock()
        self._closed = False

        self._stats = {
            "created": 0, "closed": 0, "acquired": 0, "released": 0,
            "validated": 0, "invalidated": 0, "waitCount": 0,
            "growthEvents": 0,
        }
        self._loadLevelProvider: Optional[Callable[[], str]] = None

        self._cleanerStop = threading.Event()
        self._cleaner = threading.Thread(
            target=self._cleanerLoop, daemon=True, name="ConnPoolCleaner",
        )
        self._cleaner.start()

    # ---------- public API ----------

    @contextmanager
    def acquire(self, timeout: Optional[float] = None):
        if self._closed:
            raise DatabaseError("ConnectionPool is closed")
        timeout = timeout if timeout is not None else self.acquire_timeout
        pooled = self._acquire(timeout)
        try:
            yield pooled.conn
        except BaseException:
            # A connection that failed during use must never return to the
            # idle queue; otherwise every following task reuses a dead socket.
            self._discard(pooled)
            pooled = None
            raise
        finally:
            if pooled is not None:
                self._release(pooled)

    @contextmanager
    def transaction(self, timeout: Optional[float] = None):
        with self.acquire(timeout) as conn:
            cursor = conn.cursor()
            try:
                yield conn, cursor
                conn.commit()
            except Exception as e:
                try:
                    conn.rollback()
                except Exception:
                    pass
                Logger.error("Transaction rolled back: %s", e)
                raise
            finally:
                try:
                    cursor.close()
                except Exception:
                    pass

    @contextmanager
    def beginUnsafeMode(self, conn):
        """Disable FK/unique checks for bulk load; restore on exit."""
        cursor = None
        try:
            cursor = conn.cursor()
            cursor.execute("SET SESSION foreign_key_checks=0")
            cursor.execute("SET SESSION unique_checks=0")
            yield cursor
        finally:
            if cursor:
                try:
                    cursor.execute("SET SESSION foreign_key_checks=1")
                    cursor.execute("SET SESSION unique_checks=1")
                except Exception:
                    pass
                try:
                    cursor.close()
                except Exception:
                    pass

    def setLoadLevelProvider(self, provider: Callable[[], str]):
        self._loadLevelProvider = provider

    def healthCheck(self) -> bool:
        """One-shot ping using a transient connection."""
        try:
            with self.acquire(timeout=5) as conn:
                conn.ping(reconnect=False)
            return True
        except Exception as e:
            Logger.warn("ConnectionPool healthCheck failed: %s", e)
            return False

    def stats(self) -> Dict:
        with self._lock:
            return {
                **self._stats,
                "currentMax": self.currentMax,
                "totalAlive": len(self._allConnections),
                "idle": self._idleQueue.qsize(),
                "inUse": len(self._allConnections) - self._idleQueue.qsize(),
            }

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._cleanerStop.set()
        try:
            self._cleaner.join(timeout=5)
        except Exception:
            pass
        while True:
            try:
                pooled = self._idleQueue.get_nowait()
                self._closeConn(pooled.conn)
            except queue.Empty:
                break

    # ---------- internals ----------

    def _acquire(self, timeout: float) -> _PooledConnection:
        deadline = time.time() + timeout
        contention = False

        while True:
            if self._closed:
                raise DatabaseError("ConnectionPool is closed")

            try:
                pooled = self._idleQueue.get_nowait()
                if self._validate(pooled):
                    with self._lock:
                        self._stats["acquired"] += 1
                    pooled.lastUsedAt = time.time()
                    pooled.useCount += 1
                    return pooled
                self._discard(pooled)
                continue
            except queue.Empty:
                pass

            with self._lock:
                if len(self._allConnections) < self.currentMax:
                    pooled = self._createNew()
                    self._stats["acquired"] += 1
                    return pooled

            if not contention:
                contention = True
                with self._lock:
                    self._stats["waitCount"] += 1
                self._maybeGrow()

            remaining = deadline - time.time()
            if remaining <= 0:
                raise DatabaseError(
                    f"acquire connection timeout ({timeout}s), stats={self.stats()}"
                )

            try:
                pooled = self._idleQueue.get(timeout=min(remaining, 1.0))
                if self._validate(pooled):
                    with self._lock:
                        self._stats["acquired"] += 1
                    pooled.lastUsedAt = time.time()
                    pooled.useCount += 1
                    return pooled
                self._discard(pooled)
            except queue.Empty:
                continue

    def _release(self, pooled: _PooledConnection):
        if self._closed:
            self._closeConn(pooled.conn)
            return
        try:
            try:
                pooled.conn.rollback()
            except Exception:
                pass
            pooled.lastUsedAt = time.time()
            self._idleQueue.put(pooled)
            with self._lock:
                self._stats["released"] += 1
        except Exception as e:
            Logger.warn("release connection failed, dropping: %s", e)
            self._discard(pooled)

    def _validate(self, pooled: _PooledConnection) -> bool:
        try:
            if time.time() - pooled.lastUsedAt < self.validation_interval:
                return True
            pooled.conn.ping(reconnect=False)
            with self._lock:
                self._stats["validated"] += 1
            return True
        except Exception:
            with self._lock:
                self._stats["invalidated"] += 1
            return False

    def _createNew(self) -> _PooledConnection:
        try:
            conn = pymysql.connect(**self.config)
        except Exception as e:
            raise DatabaseError(f"Failed to create DB connection: {e}") from e
        pooled = _PooledConnection(
            conn=conn, createdAt=time.time(),
            lastUsedAt=time.time(), useCount=1,
        )
        self._allConnections.add(id(conn))
        self._stats["created"] += 1
        return pooled

    def _discard(self, pooled: _PooledConnection):
        self._closeConn(pooled.conn)

    def _closeConn(self, conn):
        try:
            conn.close()
        except Exception:
            pass
        with self._lock:
            self._allConnections.discard(id(conn))
            self._stats["closed"] += 1

    def _maybeGrow(self):
        with self._lock:
            if self.currentMax >= self.hard_max:
                return
            if self._loadLevelProvider:
                try:
                    if self._loadLevelProvider() == "high":
                        return
                except Exception:
                    pass
            self.currentMax = min(self.hard_max, self.currentMax + self.GROWTH_STEP)
            self._stats["growthEvents"] += 1
            Logger.info("ConnectionPool grew to %s", self.currentMax)

    def _cleanerLoop(self):
        while not self._cleanerStop.wait(timeout=30):
            try:
                self._reapIdle()
            except Exception as e:
                Logger.warn("connection pool cleaner error: %s", e)

    def _reapIdle(self):
        now = time.time()
        survivors: List[_PooledConnection] = []
        while True:
            try:
                p = self._idleQueue.get_nowait()
                survivors.append(p)
            except queue.Empty:
                break

        kept: List[_PooledConnection] = []
        for p in survivors:
            idleSec = now - p.lastUsedAt
            if idleSec > self.idle_timeout and len(kept) >= self.MIN_IDLE:
                self._closeConn(p.conn)
            else:
                kept.append(p)

        for p in kept:
            self._idleQueue.put(p)


class ConnectionManager:
    """
    Backward-compatible thin shell over ConnectionPool.

    Required by external module `sfcPerformanceMonitor.py` which:
        - constructs ConnectionManager(cfg, database=...)
        - reads .config
        - uses .getConnection() context manager
        - reaches into ._ensurePool() for the underlying pool

    We keep this class intact and add `.acquire()` as a delegate to make any
    `cleanupOrphanTables(connMgr, ...)` legacy call paths safe (the cleanup
    helper expects an object with `.acquire()`).
    """

    def __init__(self, mysqlConfig: Dict, database: str = DEFAULT_TARGET_DATABASE):
        self.config = buildRawConnConfig(mysqlConfig, database)
        self._pool: Optional[ConnectionPool] = None
        self._mysqlConfig = mysqlConfig
        self._database = database

    def _ensurePool(self) -> ConnectionPool:
        if self._pool is None:
            self._pool = ConnectionPool(self._mysqlConfig, self._database)
        return self._pool

    def attachPool(self, pool: ConnectionPool):
        self._pool = pool

    @contextmanager
    def getConnection(self):
        pool = self._ensurePool()
        with pool.acquire() as conn:
            yield conn

    @contextmanager
    def beginTransaction(self):
        pool = self._ensurePool()
        with pool.transaction() as (conn, cursor):
            yield conn, cursor

    @contextmanager
    def beginUnsafeMode(self, conn):
        pool = self._ensurePool()
        with pool.beginUnsafeMode(conn) as cursor:
            yield cursor

    # Defensive: some legacy paths call cleanupOrphanTables(connMgr,...) which
    # internally does `with handle.acquire() as conn`. Delegate to the pool.
    @contextmanager
    def acquire(self, timeout: Optional[float] = None):
        pool = self._ensurePool()
        with pool.acquire(timeout=timeout) as conn:
            yield conn

    def close(self):
        if self._pool:
            self._pool.close()
            self._pool = None


# ============================================================
# Section F: Temp resources + DLQ (Spec §Lifecycle #14)
# ============================================================

class TempResourceManager:
    """Temporary table / CSV resource bookkeeping. Thread-safe."""

    def __init__(self, tempDir: str = ConfigManager.DEFAULT_TEMP_DIR):
        self.tempDir = tempDir
        self.badRowDir = os.path.join(tempDir, "bad_rows")
        self.dlqDir = os.path.join(tempDir, "dlq")
        for d in (self.tempDir, self.badRowDir, self.dlqDir):
            os.makedirs(d, exist_ok=True)
        self.tempCsvFiles: List[str] = []
        self.tempTableNames: List[str] = []
        self._lock = threading.Lock()

    def makeTempTableName(self, baseTableName: str) -> str:
        name = f"tmp_{baseTableName}_{threading.get_ident()}_{time.time_ns()}"
        with self._lock:
            self.tempTableNames.append(name)
        return name

    def makeTempCsvPath(self, prefix: str = "data") -> str:
        path = os.path.join(self.tempDir, f"{prefix}_{time.time_ns()}.csv")
        with self._lock:
            self.tempCsvFiles.append(path)
        return path

    def cleanupCsv(self, path: str) -> bool:
        try:
            if os.path.exists(path):
                os.remove(path)
            with self._lock:
                if path in self.tempCsvFiles:
                    self.tempCsvFiles.remove(path)
            return True
        except Exception as e:
            Logger.warn("Cleanup CSV failed: %s, err=%s", path, e)
            return False

    def cleanupTable(self, conn, tableName: str) -> bool:
        try:
            cursor = conn.cursor()
            tableQ = SecurityUtils.quoteIdentifier(tableName)
            cursor.execute(f"DROP TABLE IF EXISTS {tableQ}")
            conn.commit()
            cursor.close()
            with self._lock:
                if tableName in self.tempTableNames:
                    self.tempTableNames.remove(tableName)
            return True
        except Exception as e:
            Logger.warn("Cleanup table failed: %s, err=%s", tableName, e)
            return False

    def cleanupAll(self, pool):
        """`pool` can be ConnectionPool or ConnectionManager (both expose .acquire())."""
        with self._lock:
            csvList = list(self.tempCsvFiles)
            tblList = list(self.tempTableNames)

        for path in csvList:
            self.cleanupCsv(path)

        if tblList:
            try:
                with pool.acquire() as conn:
                    for tbl in tblList:
                        self.cleanupTable(conn, tbl)
            except Exception as e:
                Logger.warn("cleanupAll failed: %s", e)

    def cleanupOrphanTables(self, pool, maxAgeMinutes: int = 60) -> int:
        # A table's create/update timestamp does not prove that it is idle.
        # Long Material merges can legitimately reuse the same staging table
        # for hours, while another parser process also calls this global
        # cleanup at startup.  Automatic age-only cleanup can therefore drop
        # an active staging table.  Keep it disabled unless an operator
        # explicitly enables it during a maintenance window.
        if not ConfigManager.envBool(
            "SFC_ORPHAN_TABLE_CLEANUP_ENABLED", False,
        ):
            return 0
        sql = """
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = DATABASE()
              AND table_name LIKE %s
              AND COALESCE(update_time, create_time) < (NOW() - INTERVAL %s MINUTE)
        """
        dropped = 0
        try:
            with pool.acquire() as conn:
                cursor = conn.cursor()
                cursor.execute(sql, ("tmp\\_%", maxAgeMinutes))
                tables = [row[0] for row in cursor.fetchall()]
                for tbl in tables:
                    try:
                        cursor.execute(
                            f"DROP TABLE IF EXISTS "
                            f"{SecurityUtils.quoteIdentifier(tbl)}"
                        )
                        dropped += 1
                    except Exception:
                        pass
                conn.commit()
                cursor.close()
        except Exception as e:
            Logger.warn("cleanupOrphanTables failed: %s", e)
        return dropped


class DeadLetterQueue:
    """Bad-row isolation + retry-row persistence."""

    def __init__(self, badRowDir: str, dlqDir: str):
        self.badRowDir = badRowDir
        self.dlqDir = dlqDir
        self.lock = threading.Lock()
        self.currentSourceFile: Optional[str] = None

    def setCurrentSourceFile(self, filename: str):
        self.currentSourceFile = filename

    def writeBadRows(self, rows: List[Dict], reason: str = "unknown"):
        if not rows:
            return
        timestamp = time.strftime("%Y%m%d_%H%M%S")
        badFile = os.path.join(
            self.badRowDir, f"bad_rows_{timestamp}_{time.time_ns()}.csv"
        )
        try:
            fieldnames = list(rows[0].keys())
            with open(badFile, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                for row in rows:
                    writer.writerow(self._serializeRow(row, fieldnames))
            Logger.warn(
                "Bad rows written: %s (%s rows, reason=%s)",
                badFile, len(rows), reason,
            )
        except Exception as e:
            Logger.error("Failed to write bad rows: %s", e)

        if self.currentSourceFile:
            self.appendRetryRows(rows)

    def getRetryRowsPath(self, sourceFilename: str) -> str:
        safeName = SecurityUtils.sanitizeFilename(sourceFilename)
        return os.path.join(self.badRowDir, f"retry_rows_{safeName}.csv")

    def appendRetryRows(self, rows: List[Dict]):
        if not rows or not self.currentSourceFile:
            return
        retryPath = self.getRetryRowsPath(self.currentSourceFile)
        with self.lock:
            fieldnames = None
            if os.path.exists(retryPath) and os.path.getsize(retryPath) > 0:
                try:
                    with open(retryPath, "r", newline="", encoding="utf-8") as f:
                        fieldnames = next(csv.reader(f), None)
                except Exception:
                    fieldnames = None
            if not fieldnames:
                fieldnames = list(rows[0].keys())

            writeHeader = not (
                os.path.exists(retryPath) and os.path.getsize(retryPath) > 0
            )
            with open(retryPath, "a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f, fieldnames=fieldnames, extrasaction="ignore"
                )
                if writeHeader:
                    writer.writeheader()
                for row in rows:
                    writer.writerow(self._serializeRow(row, fieldnames))

    def loadRetryRows(self, sourceFilename: str) -> List[Dict]:
        retryPath = self.getRetryRowsPath(sourceFilename)
        if not os.path.exists(retryPath) or os.path.getsize(retryPath) == 0:
            return []
        rows = []
        with self.lock:
            with open(retryPath, "r", newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    rows.append(dict(row))
        return rows

    def clearRetryRows(self, sourceFilename: str):
        retryPath = self.getRetryRowsPath(sourceFilename)
        with self.lock:
            if os.path.exists(retryPath):
                try:
                    os.remove(retryPath)
                except Exception as e:
                    Logger.warn("Failed to clear retry rows: %s", e)

    @staticmethod
    def _serializeRow(row: Dict, fieldnames: List[str]) -> Dict:
        result = {}
        for key in fieldnames:
            value = row.get(key)
            if isinstance(value, datetime.datetime):
                result[key] = value.strftime("%Y-%m-%d %H:%M:%S")
            elif value is None:
                result[key] = ""
            else:
                result[key] = value
        return result

    def serializeRow(self, row: Dict, fieldnames: List[str]) -> Dict:
        return self._serializeRow(row, fieldnames)

    def getBacklogStats(self) -> Dict:
        stats = {"badRowFiles": 0, "retryFiles": 0}
        try:
            for f in os.listdir(self.badRowDir):
                if f.startswith("bad_rows_"):
                    stats["badRowFiles"] += 1
                elif f.startswith("retry_rows_"):
                    stats["retryFiles"] += 1
        except Exception:
            pass
        return stats


# ============================================================
# Section G: Table helpers / TableManager
# ============================================================

def buildTablePool(connectionPool: ConnectionPool):
    """AlChemyTablePool for dynamic table creation (DDL only)."""
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool
    from utilities.tablePool import AlChemyTablePool

    cfg = connectionPool.config

    def pymysqlCreator():
        return pymysql.connect(**cfg)

    pool = AlChemyTablePool(
        ip=cfg["host"], port=cfg["port"],
        user=cfg["user"], password=cfg["password"],
    )
    if getattr(pool, "engine", None) is not None:
        try:
            pool.engine.dispose()
        except Exception:
            pass
    pool.engine = create_engine(
        "mysql+pymysql://", creator=pymysqlCreator,
        poolclass=NullPool, echo=False,
    )
    return pool


# Backward-compatible alias
buildAlchemyTablePool = buildTablePool


def tableExists(connectionPool: ConnectionPool, tableName: str) -> bool:
    with connectionPool.acquire() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = DATABASE() AND table_name = %s
                LIMIT 1
                """,
                (tableName,),
            )
            return cursor.fetchone() is not None
        finally:
            cursor.close()


def ensureTableNative(connectionPool: ConnectionPool, sqlalchemy_table) -> None:
    if tableExists(connectionPool, sqlalchemy_table.name):
        return
    from sqlalchemy.schema import CreateTable
    from sqlalchemy.dialects.mysql import dialect as mysql_dialect

    ddl = str(CreateTable(sqlalchemy_table).compile(dialect=mysql_dialect()))
    with connectionPool.transaction() as (conn, cursor):
        cursor.execute(ddl)
    if not tableExists(connectionPool, sqlalchemy_table.name):
        cfg = connectionPool.config
        raise DatabaseError(
            f"Failed to create table {sqlalchemy_table.name} in database {cfg['database']}"
        )


def ensureSourceVersionColumns(
    connectionPool: ConnectionPool, tableName: str,
) -> None:
    """Add durable source-order metadata without changing business keys."""
    tableQ = SecurityUtils.quoteIdentifier(tableName)
    required = {
        "sourceFileTimeNs": "BIGINT NULL",
        "sourceFileTieBreak": "VARCHAR(2048) NULL",
    }
    with connectionPool.acquire() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(f"SHOW COLUMNS FROM {tableQ}")
            existing = {row[0] for row in cursor.fetchall()}
            for columnName, columnType in required.items():
                if columnName in existing:
                    continue
                cursor.execute(
                    f"ALTER TABLE {tableQ} ADD COLUMN "
                    f"{SecurityUtils.quoteIdentifier(columnName)} {columnType}"
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()


# Backward-compatible alias
ensureSqlalchemyTable = ensureTableNative


def createDataSourceFileStatus(
    fileName, filePath=None, fileSize=None,
    mysqlConfig: Optional[Dict] = None,
    database: str = DEFAULT_TARGET_DATABASE,
):
    """Delegate to sfcPerformanceMonitor (lazy import; external module)."""
    from sfcPerformanceMonitor import createDataSourceFileStatus as create
    return create(
        fileName, filePath=filePath, fileSize=fileSize,
        mysqlConfig=mysqlConfig, database=database,
    )


class TableManager:
    """
    Centralized table-naming facade (Spec §TableManager).

    Provides *generic string templates* only — actual business inputs
    (year/week from NVSN, product from NVPN, etc.) are computed by Parsers and
    passed in. This keeps Common business-free while still forbidding raw
    `f"y{year}w{week}_material"` scattered across Parsers.
    """

    # --- Generic helpers ---

    @staticmethod
    def resolveTable(tableName: str) -> str:
        """Sanitize an arbitrary table name."""
        return SecurityUtils.sanitizeTableName(tableName)

    @staticmethod
    def compose(prefix: str, suffix: str, sep: str = "_") -> str:
        """Compose `<prefix><sep><suffix>` then sanitize."""
        name = f"{prefix}{sep}{suffix}" if prefix and suffix else (prefix or suffix)
        return SecurityUtils.sanitizeTableName(name)

    @staticmethod
    def weeklyTable(year: str, week: str, suffix: str) -> str:
        """`y{YY}w{WW}_{suffix}` — pure string template."""
        return SecurityUtils.sanitizeTableName(f"y{year}w{week}_{suffix}")

    @staticmethod
    def productTable(product: str, suffix: str) -> str:
        """`{product}_{suffix}` — pure string template."""
        return SecurityUtils.sanitizeTableName(f"{product}_{suffix}")


# ============================================================
# Section H: LockManager (Spec §LockManager)
# ============================================================

class LockManager:
    """
    Process-local lock registry.

    Responsibilities:
        - Table Lock   (per target table; serialize same-table writes)
        - File Lock    (per filename; idempotent run guard if needed)
        - Runtime Lock (per arbitrary key)

    No business locks live here — Parsers do not extend this class.
    """

    DEFAULT_LOCK_TIMEOUT = 300.0

    def __init__(self):
        self._tableLocks: Dict[str, threading.RLock] = {}
        self._fileLocks: Dict[str, threading.RLock] = {}
        self._runtimeLocks: Dict[str, threading.RLock] = {}
        self._dictLock = threading.Lock()
        self._stats = {
            "acquireCount": 0, "timeoutCount": 0, "currentHolders": 0,
        }
        self._statsLock = threading.Lock()

    def _resolveRegistry(self, kind: str) -> Dict[str, threading.RLock]:
        return {
            "table": self._tableLocks,
            "file":  self._fileLocks,
            "runtime": self._runtimeLocks,
        }.get(kind, self._tableLocks)

    def _getLock(self, kind: str, name: str) -> threading.RLock:
        registry = self._resolveRegistry(kind)
        with self._dictLock:
            lk = registry.get(name)
            if lk is None:
                lk = threading.RLock()
                registry[name] = lk
            return lk

    @contextmanager
    def lock(self, tableName: str, timeout: float = DEFAULT_LOCK_TIMEOUT):
        """Convenience: table-scope lock (preserves legacy signature)."""
        with self._lockGeneric("table", tableName, timeout):
            yield

    @contextmanager
    def fileLock(self, filename: str, timeout: float = DEFAULT_LOCK_TIMEOUT):
        with self._lockGeneric("file", filename, timeout):
            yield

    @contextmanager
    def runtimeLock(self, key: str, timeout: float = DEFAULT_LOCK_TIMEOUT):
        with self._lockGeneric("runtime", key, timeout):
            yield

    @contextmanager
    def _lockGeneric(self, kind: str, name: str, timeout: float):
        lk = self._getLock(kind, name)
        startWait = time.time()
        acquired = lk.acquire(timeout=timeout)
        if not acquired:
            with self._statsLock:
                self._stats["timeoutCount"] += 1
            raise TimeoutError(
                f"acquire {kind} lock timeout: name={name}, timeout={timeout}s"
            )
        with self._statsLock:
            self._stats["acquireCount"] += 1
            self._stats["currentHolders"] += 1
        try:
            waitMs = int((time.time() - startWait) * 1000)
            if waitMs > 1000:
                Logger.info("Lock[%s:%s] acquired after wait %sms", kind, name, waitMs)
            yield
        finally:
            try:
                lk.release()
            except Exception:
                pass
            with self._statsLock:
                self._stats["currentHolders"] -= 1

    def stats(self) -> Dict:
        with self._statsLock:
            return {
                **self._stats,
                "totalTables": len(self._tableLocks),
                "totalFiles": len(self._fileLocks),
                "totalRuntime": len(self._runtimeLocks),
            }


# Backward-compatible alias
TableLockManager = LockManager


# ============================================================
# Section I: RetryEngine + BackpressureController
# ============================================================

class RetryEngine:
    """Exponential backoff retry. Single source of truth (Spec §RetryEngine)."""

    DEFAULT_RETRYABLE = (
        pymysql.err.OperationalError,
        pymysql.err.InternalError,
        ConnectionError,
        TimeoutError,
    )

    def __init__(
        self,
        max_attempts: int = ConfigManager.RETRY_MAX_ATTEMPTS,
        base_delay: float = ConfigManager.RETRY_BASE_DELAY,
        max_delay: float = ConfigManager.RETRY_MAX_DELAY,
        jitter: bool = True,
        retryable_exceptions: Tuple = DEFAULT_RETRYABLE,
        retryable_predicate: Optional[Callable[[Exception], bool]] = None,
    ):
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.jitter = jitter
        self.retryable_exceptions = retryable_exceptions
        self.retryable_predicate = retryable_predicate
        self.retryCount = 0  # exposed for MetricsCollector

    def execute(self, func: Callable, *args, **kwargs) -> Any:
        lastExc: Optional[BaseException] = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                lastExc = e
                if not self._isRetryable(e):
                    raise
                if attempt >= self.max_attempts:
                    Logger.error(
                        "RetryEngine exhausted after %s attempts: %s",
                        attempt, e,
                    )
                    # Preserve original exception chain via __cause__.
                    raise
                self.retryCount += 1
                delay = self._computeDelay(attempt)
                Logger.warn(
                    "RetryEngine attempt %s/%s failed: %s: %s, retrying in %.2fs",
                    attempt, self.max_attempts, type(e).__name__, e, delay,
                )
                time.sleep(delay)
        # Unreachable in practice; satisfies type checker.
        if lastExc:
            raise lastExc
        raise RetryExhaustedError("RetryEngine completed without success")

    def _isRetryable(self, exc: Exception) -> bool:
        if self.retryable_predicate:
            try:
                if self.retryable_predicate(exc):
                    return True
            except Exception:
                pass
        return isinstance(exc, self.retryable_exceptions)

    def _computeDelay(self, attempt: int) -> float:
        delay = min(self.max_delay, self.base_delay * (2 ** (attempt - 1)))
        if self.jitter:
            delay = delay * (0.5 + random.random() * 0.5)
        return delay


# Backward-compatible alias
RetryPolicy = RetryEngine


def normalizeNvpn(nvpn: Optional[str]) -> Optional[str]:
    """Normalize numeric NVPN separators while preserving other content."""
    if nvpn is None:
        return None
    return re.sub(r"(?<=\d)_(?=\d)", "-", nvpn)


def isValidNvpn(nvpn: Optional[str]) -> bool:
    """Return True when NVPN contains at least three hyphen-delimited parts."""
    normalized = normalizeNvpn(nvpn)
    return bool(normalized and len(normalized.split("-")) >= 3)


def resolveNvpn(
    nvpn: Optional[str], planningNvpn: Optional[str] = None,
) -> Optional[str]:
    """Prefer a valid source NVPN, then fall back to a valid planning NVPN."""
    normalized = normalizeNvpn(nvpn)
    if isValidNvpn(normalized):
        return normalized
    normalizedPlanning = normalizeNvpn(planningNvpn)
    if isValidNvpn(normalizedPlanning):
        return normalizedPlanning
    return None


class BackpressureController:
    """DB-load aware backoff signal."""

    DEFAULT_CHECK_INTERVAL = 5.0
    HIGH_THREADS_RUNNING = 24
    MEDIUM_THREADS_RUNNING = 12
    HIGH_LOCK_WAITS_DELTA = 5
    MEDIUM_LOCK_WAITS_DELTA = 1

    def __init__(
        self,
        connectionPool: ConnectionPool,
        check_interval_seconds: float = DEFAULT_CHECK_INTERVAL,
    ):
        self.pool = connectionPool
        self.check_interval = check_interval_seconds

        self._lock = threading.Lock()
        self._lastCheck = 0.0
        self._lastLoadLevel = "medium"
        self._lastLockWaits = 0
        self._lastThreadsRunning = 0

    def currentLoadLevel(self) -> str:
        self._maybeRefresh()
        return self._lastLoadLevel

    def shouldThrottle(self) -> bool:
        return self.currentLoadLevel() == "high"

    def suggestDelaySeconds(self) -> float:
        level = self.currentLoadLevel()
        return {"low": 0.0, "medium": 0.0, "high": 2.0}.get(level, 0.0)

    def _maybeRefresh(self):
        now = time.time()
        if now - self._lastCheck < self.check_interval:
            return
        try:
            with self.pool.acquire(timeout=5) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SHOW GLOBAL STATUS WHERE Variable_name IN "
                    "('Threads_running', 'Innodb_row_lock_waits')"
                )
                stats = {row[0]: int(row[1]) for row in cursor.fetchall()}
                cursor.close()

            threadsRunning = stats.get("Threads_running", 0)
            lockWaits = stats.get("Innodb_row_lock_waits", 0)
            lockWaitsDelta = max(0, lockWaits - self._lastLockWaits)

            with self._lock:
                self._lastThreadsRunning = threadsRunning
                self._lastLockWaits = lockWaits
                self._lastCheck = now
                self._lastLoadLevel = self._classify(threadsRunning, lockWaitsDelta)
        except Exception as e:
            Logger.debug("BackpressureController refresh failed: %s", e)
            with self._lock:
                self._lastCheck = now

    def _classify(self, threadsRunning: int, lockWaitsDelta: int) -> str:
        if threadsRunning >= self.HIGH_THREADS_RUNNING or \
                lockWaitsDelta >= self.HIGH_LOCK_WAITS_DELTA:
            return "high"
        if threadsRunning >= self.MEDIUM_THREADS_RUNNING or \
                lockWaitsDelta >= self.MEDIUM_LOCK_WAITS_DELTA:
            return "medium"
        return "low"

    def stats(self) -> Dict:
        with self._lock:
            return {
                "loadLevel": self._lastLoadLevel,
                "threadsRunning": self._lastThreadsRunning,
                "lockWaits": self._lastLockWaits,
                "lastCheck": self._lastCheck,
            }


# ============================================================
# Section J: CsvStreamReader (Spec §CsvStreamReader)
# ============================================================

class CsvStreamReader:
    """
    CSV streaming reader. SFC standard:
        - skip first 2 rows
        - row 2 is the header (returned by readHeader)
    Pure I/O; no validate / transform / load.
    """

    DEFAULT_ENCODINGS = ConfigManager.CSV_DEFAULT_ENCODINGS

    def __init__(
        self,
        filePath: str,
        skipRows: int = ConfigManager.CSV_SKIP_ROWS,
        encoding: Optional[str] = None,
    ):
        if not os.path.exists(filePath):
            raise CsvReadError(f"CSV not found: {filePath}")
        self.filePath = filePath
        self.skipRows = skipRows
        self.encoding = encoding

    def _openWithFallback(self):
        if self.encoding:
            f = open(self.filePath, 'r', newline='', encoding=self.encoding)
            return f, self.encoding
        lastErr = None
        for enc in self.DEFAULT_ENCODINGS:
            f = None
            try:
                f = open(self.filePath, 'r', newline='', encoding=enc)
                f.read(1024)
                f.seek(0)
                return f, enc
            except (UnicodeDecodeError, UnicodeError) as e:
                lastErr = e
                if f is not None:
                    try:
                        f.close()
                    except Exception:
                        pass
                continue
        raise CsvReadError(
            f"Failed to open {self.filePath} with any encoding: {lastErr}"
        )

    def readHeader(self) -> List[str]:
        try:
            f, _ = self._openWithFallback()
        except Exception as e:
            Logger.error("Failed to read header from %s: %s", self.filePath, e)
            return []
        try:
            reader = csv.reader(f)
            rowCount = 0
            for row in reader:
                rowCount += 1
                if rowCount == 2:
                    return row
            Logger.error("No header at row 2 in %s", self.filePath)
            return []
        finally:
            try:
                f.close()
            except Exception:
                pass

    def streamRows(self, fieldNames: List[str]) -> Iterator[Dict]:
        try:
            f, _ = self._openWithFallback()
        except Exception as e:
            Logger.error("Failed to open %s: %s", self.filePath, e)
            raise

        rowIdx = 0
        try:
            def _iterLinesSanitizingNul():
                """
                Yield CSV lines after removing NUL (\x00) from affected data rows.
                Keep preamble/header lines intact (legacy SFC: first 2 lines).
                """
                physicalLine = 0
                nulLineCount = 0
                try:
                    for rawLine in f:
                        physicalLine += 1
                        if physicalLine <= self.skipRows:
                            yield rawLine
                            continue
                        if "\x00" not in rawLine:
                            yield rawLine
                            continue
                        nulLineCount += 1
                        yield rawLine.replace("\x00", "")
                finally:
                    if nulLineCount:
                        Logger.warn(
                            "Removed NUL characters while preserving %s CSV lines: %s",
                            nulLineCount, self.filePath,
                        )

            reader = csv.reader(_iterLinesSanitizingNul())
            repairedRows = 0
            repairedFaRows = 0
            pendingValues = None

            def _asDict(values: List[str]) -> Dict:
                row = {
                    name: values[idx] if idx < len(values) else None
                    for idx, name in enumerate(fieldNames)
                }
                if len(values) > len(fieldNames):
                    row["additional"] = values[len(fieldNames):]
                return row

            while True:
                if pendingValues is None:
                    try:
                        values = next(reader)
                    except StopIteration:
                        break
                else:
                    values = pendingValues
                    pendingValues = None

                rowIdx += 1
                if rowIdx <= self.skipRows:
                    continue

                # WIN2 Material occasionally emits an unquoted newline between
                # VENDOR and LOCATION.  csv.reader then returns a 10-column
                # prefix followed by a 12-column suffix instead of one
                # 21-column record.  Repair only this exact, unambiguous shape;
                # every other short/long row keeps the legacy behavior.
                if len(fieldNames) == 21 and len(values) == 10:
                    try:
                        following = next(reader)
                    except StopIteration:
                        following = None
                    if following is not None:
                        if len(following) == 12:
                            repaired = (
                                values[:-1]
                                + [values[-1] + following[0]]
                                + following[1:]
                            )
                            if len(repaired) == len(fieldNames):
                                values = repaired
                                repairedRows += 1
                            else:
                                pendingValues = following
                        else:
                            pendingValues = following

                # WIA3 FA can omit the empty DUTY field without retaining its
                # comma. In that exact 29-column shape, both DUTY and
                # FA_START_TIME contain timestamps because every later value
                # shifted left by one column. Restore the missing empty field.
                if (
                    len(fieldNames) == 30
                    and len(values) == 29
                    and fieldNames[10:13]
                    == ["DUTY", "FA_START_TIME", "FA_END_TIME"]
                    and re.match(r"^\d{4}-\d{2}-\d{2} ", values[10])
                    and re.match(r"^\d{4}-\d{2}-\d{2} ", values[11])
                    and values[-1] == "EOL"
                ):
                    values.insert(10, "")
                    repairedFaRows += 1

                yield _asDict(values)

            if repairedRows:
                Logger.warn(
                    "Repaired %s split CSV logical rows (10+12 -> 21): %s",
                    repairedRows, self.filePath,
                )
            if repairedFaRows:
                Logger.warn(
                    "Repaired %s FA rows with omitted empty DUTY field: %s",
                    repairedFaRows, self.filePath,
                )
        except Exception as e:
            Logger.error(
                "streamRows failed at row %s of %s: %s",
                rowIdx, self.filePath, e,
            )
            raise CsvReadError(str(e)) from e
        finally:
            try:
                f.close()
            except Exception:
                pass


# Backward-compatible alias
CsvStreamer = CsvStreamReader


# ============================================================
# Section K: DateTimeCache + LRUDeduplicator (perf utils)
# ============================================================

class DateTimeCache:
    """DateTime parse cache (strptime fast path + true LRU)."""

    FAST_FORMATS = (
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y/%m/%d %H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d",
        "%Y/%m/%d",
    )

    INVALID_PATTERNS = frozenset({
        "0000-00-00 00:00:00", "0000-00-00",
        "0000/00/00", "0000/00/00 00:00:00",
        "", "N/A", "n/a", "NULL", "null",
    })

    def __init__(self, maxSize: int = 500_000):
        self.maxSize = maxSize
        self.cache: "OrderedDict[str, Optional[datetime.datetime]]" = OrderedDict()
        self.lock = threading.RLock()
        self._hits = 0
        self._misses = 0
        self._fastHits = 0
        self._fallbackHits = 0
        self._failures = 0

    def parse(self, dtStr: Optional[str]) -> Optional[datetime.datetime]:
        if not dtStr:
            return None
        if dtStr in self.INVALID_PATTERNS:
            return None

        with self.lock:
            if dtStr in self.cache:
                cached = self.cache[dtStr]
                self.cache.move_to_end(dtStr)
                self._hits += 1
                return cached

        parsed = self._parseFast(dtStr)
        if parsed is None:
            parsed = self._parseFallback(dtStr)

        with self.lock:
            self._misses += 1
            if len(self.cache) >= self.maxSize:
                self.cache.popitem(last=False)
            self.cache[dtStr] = parsed
        return parsed

    def _parseFast(self, dtStr: str) -> Optional[datetime.datetime]:
        normalized = dtStr.strip()
        if "/" in normalized and "-" not in normalized:
            normalized = normalized.replace("/", "-")
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
                try:
                    result = datetime.datetime.strptime(normalized, fmt)
                    with self.lock:
                        self._fastHits += 1
                    return result
                except ValueError:
                    continue
        else:
            for fmt in self.FAST_FORMATS:
                try:
                    result = datetime.datetime.strptime(normalized, fmt)
                    with self.lock:
                        self._fastHits += 1
                    return result
                except ValueError:
                    continue
        return None

    def _parseFallback(self, dtStr: str) -> Optional[datetime.datetime]:
        try:
            result = dateParse(dtStr)
            with self.lock:
                self._fallbackHits += 1
            return result
        except Exception:
            with self.lock:
                self._failures += 1
            return None

    def stats(self) -> Dict:
        with self.lock:
            total = self._hits + self._misses
            return {
                "size": len(self.cache),
                "maxSize": self.maxSize,
                "hits": self._hits,
                "misses": self._misses,
                "hitRate": self._hits / total if total > 0 else 0.0,
                "fastHits": self._fastHits,
                "fallbackHits": self._fallbackHits,
                "failures": self._failures,
            }


class LRUDeduplicator:
    """True LRU deduplicator (OrderedDict)."""

    def __init__(self, maxKeys: int = 2_000_000):
        self.maxKeys = maxKeys
        self.seen: "OrderedDict[Any, None]" = OrderedDict()
        self.lock = threading.Lock()
        self._duplicates = 0
        self._uniques = 0
        self._evictions = 0

    def isDuplicate(self, key) -> bool:
        with self.lock:
            if key in self.seen:
                self.seen.move_to_end(key)
                self._duplicates += 1
                return True
            if len(self.seen) >= self.maxKeys:
                self.seen.popitem(last=False)
                self._evictions += 1
            self.seen[key] = None
            self._uniques += 1
            return False

    def reset(self):
        with self.lock:
            self.seen.clear()
            self._duplicates = 0
            self._uniques = 0
            self._evictions = 0

    def size(self) -> int:
        with self.lock:
            return len(self.seen)

    def stats(self) -> Dict:
        with self.lock:
            total = self._duplicates + self._uniques
            return {
                "size": len(self.seen), "maxKeys": self.maxKeys,
                "uniques": self._uniques, "duplicates": self._duplicates,
                "evictions": self._evictions,
                "duplicateRate": self._duplicates / total if total > 0 else 0.0,
            }


def mergeLastNonNullRow(existing: Dict, incoming: Dict) -> Dict:
    """Apply a later row as a patch; only Python None preserves the old value."""
    merged = dict(existing)
    for fieldName, value in incoming.items():
        if value is not None:
            merged[fieldName] = value
    return merged


# ============================================================
# Section L: BatchWriter (Spec §BatchWriter)
# ============================================================

class BatchWriter:
    """
    Temp CSV + LOAD DATA INFILE + batch-insert fallback.

    Public methods:
        writeChunk(csvPath, rows, fields)      - write rows to a temp CSV
        loadTempTable(csvPath, table, sql)     - LOAD DATA INFILE
        loadByBatchInsert(...)                 - fallback path

    Legacy method names (`loadInfile`) preserved as aliases.
    """

    def __init__(
        self,
        connectionPool: ConnectionPool,
        pathWhitelist: PathWhitelist,
        retryEngine: Optional[RetryEngine] = None,
        minRetryBatch: int = 500,
    ):
        self.pool = connectionPool
        self.pathWhitelist = pathWhitelist
        self.retryEngine = retryEngine or RetryEngine()
        self.minRetryBatch = minRetryBatch

    # ---------- Temp CSV ----------

    @staticmethod
    def writeChunk(
        csvPath: str,
        rows: List[Dict],
        fields: Optional[Tuple[str, ...]] = None,
        defaults: Optional[Dict[str, Any]] = None,
        rowBufferSize: int = 50_000,
        encodeNoneAsNull: bool = False,
    ):
        """
        Write `rows` to `csvPath` in `fields` order. If `fields` is None,
        write each row's `.values()` directly (legacy compatibility).
        `defaults` provides per-field fallback when a row lacks that key.
        """
        if not rows:
            return
        defaults = defaults or {}
        with open(csvPath, 'w', newline='', encoding='utf-8',
                  buffering=16 * 1024 * 1024) as f:
            writer = csv.writer(f, lineterminator='\n')
            if fields is None:
                for row in rows:
                    writer.writerow(list(row.values()))
                return
            buffer: List[List[Any]] = []
            for row in rows:
                values = [
                    row.get(fld, defaults.get(fld, "")) for fld in fields
                ]
                if encodeNoneAsNull:
                    values = ["\\N" if value is None else value for value in values]
                buffer.append(values)
                if len(buffer) >= rowBufferSize:
                    writer.writerows(buffer)
                    buffer.clear()
            if buffer:
                writer.writerows(buffer)

    # ---------- LOAD DATA helpers ----------

    @staticmethod
    def buildLoadDataSetClause(loadDataFieldsSql: str) -> str:
        """
        Build the SET clause for LOAD DATA INFILE.
        Loops over the union of LOAD variables (declared in ConfigManager);
        emits NULL/zero-date normalization only for variables actually present
        in `loadDataFieldsSql`. Common stays business-free; each Parser only
        emits the subset it needs.
        """
        sets = []
        for var, col in ConfigManager.LOAD_VAR_TO_COL.items():
            if var in loadDataFieldsSql:
                sets.append(
                    f"{col} = NULLIF(NULLIF({var}, ''), '0000-00-00 00:00:00')"
                )
        if not sets:
            return ""
        return "SET\n            " + ",\n            ".join(sets)

    def loadTempTable(
        self, csvPath: str, tableName: str, loadDataFieldsSql: str,
    ) -> int:
        self.pathWhitelist.validate(csvPath)
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        csvPathSafe = SecurityUtils.escapeSqlLiteral(os.path.abspath(csvPath))
        setClause = self.buildLoadDataSetClause(loadDataFieldsSql)

        loadSql = f"""
        LOAD DATA LOCAL INFILE '{csvPathSafe}'
        INTO TABLE {tableQ}
        FIELDS TERMINATED BY ','
        OPTIONALLY ENCLOSED BY '"'
        LINES TERMINATED BY '\\n'
        IGNORE 0 LINES
        ({loadDataFieldsSql})
        {setClause}
        """

        def _doLoad():
            with self.pool.acquire() as conn:
                with self.pool.beginUnsafeMode(conn) as cursor:
                    try:
                        cursor.execute(loadSql)
                        rowCount = cursor.rowcount
                        conn.commit()
                        return rowCount
                    except Exception:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        raise

        return self.retryEngine.execute(_doLoad)

    # Backward-compatible alias
    loadInfile = loadTempTable

    def loadByBatchInsert(
        self, csvPath: str, tableName: str,
        columns: List[str], mergeUpdateSql: str, batchSize: int = 2000,
    ) -> int:
        self.pathWhitelist.validate(csvPath)
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        quotedCols = ", ".join(SecurityUtils.quoteIdentifier(c) for c in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        insertSql = f"""
        INSERT INTO {tableQ} ({quotedCols})
        VALUES ({placeholders})
        ON DUPLICATE KEY UPDATE {mergeUpdateSql}
        """

        datetime_cols = set(ConfigManager.DATETIME_NULLABLE_COLUMNS)

        def normalize(col: str, value):
            if value == "\\N":
                return None
            if col in datetime_cols:
                if value in (None, "", "0000-00-00 00:00:00"):
                    return None
            return value

        def _doInsert():
            inserted = 0
            with self.pool.acquire() as conn:
                with self.pool.beginUnsafeMode(conn) as cursor:
                    try:
                        batch = []
                        with open(csvPath, "r", newline="", encoding="utf-8") as f:
                            reader = csv.reader(f)
                            for raw in reader:
                                padded = list(raw) + [""] * (len(columns) - len(raw))
                                payload = tuple(
                                    normalize(c, padded[i])
                                    for i, c in enumerate(columns)
                                )
                                batch.append(payload)
                                if len(batch) >= batchSize:
                                    cursor.executemany(insertSql, batch)
                                    inserted += len(batch)
                                    batch.clear()
                            if batch:
                                cursor.executemany(insertSql, batch)
                                inserted += len(batch)
                        conn.commit()
                        Logger.warn(
                            "Batch insert fallback used: %s, rows=%s",
                            tableQ, inserted,
                        )
                        return inserted
                    except Exception:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        raise

        return self.retryEngine.execute(_doInsert)


# Backward-compatible alias
LoadDataExecutor = BatchWriter


# ============================================================
# Section M: MergeEngine (Spec §MergeEngine)
# ============================================================

@dataclass
class MergeResult:
    updatedRows: int = 0
    insertedRows: int = 0
    durationMs: int = 0

    @property
    def totalAffected(self) -> int:
        return self.updatedRows + self.insertedRows


class MergeEngine:
    """
    Unified staging→target merge.

    Two-phase strategy (preserves prior behavior exactly):
        1. UPDATE target f JOIN staging t ON <uniqueCols>
        2. INSERT target SELECT ... FROM staging t
           WHERE NOT EXISTS (SELECT 1 FROM target f WHERE <uniqueCols>)

    Fallback when no business unique key exists:
        INSERT ... SELECT ... FROM staging ON DUPLICATE KEY UPDATE <mergeUpdateSql>
    """

    def __init__(
        self,
        connectionPool: ConnectionPool,
        retryEngine: Optional[RetryEngine] = None,
    ):
        self.pool = connectionPool
        self.retryEngine = retryEngine or RetryEngine()

    def merge(
        self,
        stagingTable: str,
        targetTable: str,
        dataColumns: List[str],
        mergeUpdateSql: str,
        preserveNullUpdates: bool = False,
        enforceSourcePriority: bool = False,
    ) -> MergeResult:
        startTime = time.time()
        result = MergeResult()

        def _doMerge():
            with self.pool.acquire() as conn:
                with self.pool.beginUnsafeMode(conn) as cursor:
                    try:
                        uniqueCols = self._getBusinessUniqueKeyColumns(
                            cursor, targetTable
                        )
                        updateCols = self._extractUpdateColumns(mergeUpdateSql)
                        finalCols = self._getTableColumns(cursor, targetTable)
                        updateCols = [c for c in updateCols if c in finalCols]

                        if not uniqueCols:
                            uniqueCols = self._inferNaturalMergeKeyColumns(
                                targetTable, finalCols
                            )
                        if not uniqueCols:
                            return self._fallbackOnDuplicate(
                                cursor, stagingTable, targetTable,
                                dataColumns, mergeUpdateSql,
                            )

                        updated = 0
                        if updateCols:
                            updated = self._stageUpdate(
                                cursor, stagingTable, targetTable,
                                uniqueCols, updateCols,
                                preserveNullUpdates=preserveNullUpdates,
                                enforceSourcePriority=enforceSourcePriority,
                            )

                        inserted = self._stageInsertNotExists(
                            cursor, stagingTable, targetTable,
                            dataColumns, uniqueCols,
                        )

                        conn.commit()
                        return (updated, inserted)
                    except Exception:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        raise

        try:
            updated, inserted = self.retryEngine.execute(_doMerge)
            result.updatedRows = updated
            result.insertedRows = inserted
        except Exception as e:
            Logger.error("Merge failed: %s -> %s: %s", stagingTable, targetTable, e)
            raise MergeError(
                f"Merge failed: {stagingTable} -> {targetTable}: {e}"
            ) from e
        finally:
            result.durationMs = int((time.time() - startTime) * 1000)
        return result

    # ---------- internals ----------

    def _stageUpdate(
        self, cursor, stagingTable, targetTable, uniqueCols, updateCols,
        preserveNullUpdates: bool = False,
        enforceSourcePriority: bool = False,
    ):
        stagingQ = SecurityUtils.quoteIdentifier(stagingTable)
        targetQ = SecurityUtils.quoteIdentifier(targetTable)
        joinCond = " AND ".join(
            f"f.{SecurityUtils.quoteIdentifier(c)} <=> "
            f"t.{SecurityUtils.quoteIdentifier(c)}"
            for c in uniqueCols
        )
        if preserveNullUpdates:
            setSql = ", ".join(
                f"f.{SecurityUtils.quoteIdentifier(c)} = COALESCE("
                f"t.{SecurityUtils.quoteIdentifier(c)}, "
                f"f.{SecurityUtils.quoteIdentifier(c)})"
                for c in updateCols
            )
        else:
            setSql = ", ".join(
                f"f.{SecurityUtils.quoteIdentifier(c)} = "
                f"t.{SecurityUtils.quoteIdentifier(c)}"
                for c in updateCols
            )
        whereSql = ""
        if enforceSourcePriority:
            existingSourceTimeSql = """
            COALESCE(
                f.sourceFileTimeNs,
                CAST(
                    UNIX_TIMESTAMP(
                        STR_TO_DATE(
                            REGEXP_SUBSTR(f.csvFile, '[0-9]{8}T[0-9]{6}'),
                            '%Y%m%dT%H%i%s'
                        )
                    ) * 1000000000 AS UNSIGNED
                ),
                CAST(
                    UNIX_TIMESTAMP(
                        STR_TO_DATE(
                            REGEXP_SUBSTR(f.csvFile, '[0-9]{8}T[0-9]{4}'),
                            '%Y%m%dT%H%i'
                        )
                    ) * 1000000000 AS UNSIGNED
                ),
                0
            )
            """
            whereSql = f"""
            WHERE t.sourceFileTimeNs > ({existingSourceTimeSql})
               OR (
                    t.sourceFileTimeNs = ({existingSourceTimeSql})
                    AND t.sourceFileTieBreak >= COALESCE(
                        f.sourceFileTieBreak, f.csvFile, ''
                    )
               )
            """
        cursor.execute(f"""
        UPDATE {targetQ} f
        JOIN {stagingQ} t ON {joinCond}
        SET {setSql}
        {whereSql}
        """)
        return cursor.rowcount or 0

    def _stageInsertNotExists(self, cursor, stagingTable, targetTable,
                              dataColumns, uniqueCols):
        stagingQ = SecurityUtils.quoteIdentifier(stagingTable)
        targetQ = SecurityUtils.quoteIdentifier(targetTable)
        colsSql = ", ".join(SecurityUtils.quoteIdentifier(c) for c in dataColumns)
        selectColsSql = ", ".join(
            f"t.{SecurityUtils.quoteIdentifier(c)}" for c in dataColumns
        )
        notExistsCond = " AND ".join(
            f"f.{SecurityUtils.quoteIdentifier(c)} <=> "
            f"t.{SecurityUtils.quoteIdentifier(c)}"
            for c in uniqueCols
        )
        cursor.execute(f"""
        INSERT INTO {targetQ} ({colsSql})
        SELECT {selectColsSql}
        FROM {stagingQ} t
        WHERE NOT EXISTS (
            SELECT 1 FROM {targetQ} f WHERE {notExistsCond}
        )
        """)
        return cursor.rowcount or 0

    def _fallbackOnDuplicate(self, cursor, stagingTable, targetTable,
                             dataColumns, mergeUpdateSql):
        stagingQ = SecurityUtils.quoteIdentifier(stagingTable)
        targetQ = SecurityUtils.quoteIdentifier(targetTable)
        colsSql = ", ".join(SecurityUtils.quoteIdentifier(c) for c in dataColumns)
        cursor.execute(f"""
        INSERT INTO {targetQ} ({colsSql})
        SELECT {colsSql} FROM {stagingQ}
        ON DUPLICATE KEY UPDATE {mergeUpdateSql}
        """)
        affected = cursor.rowcount or 0
        return (0, affected)

    @staticmethod
    def _extractUpdateColumns(mergeUpdateSql: str) -> List[str]:
        cols = []
        for part in (mergeUpdateSql or "").split(","):
            left = part.split("=", 1)[0].strip().strip("`")
            if left:
                cols.append(left)
        return cols

    @staticmethod
    def _getTableColumns(cursor, tableName: str) -> Set[str]:
        cursor.execute(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = DATABASE() AND table_name = %s
            """,
            (tableName,),
        )
        return {row[0] for row in cursor.fetchall()}

    @staticmethod
    def _getBusinessUniqueKeyColumns(cursor, tableName: str) -> List[str]:
        cursor.execute(
            """
            SELECT index_name, column_name, seq_in_index
            FROM information_schema.statistics
            WHERE table_schema = DATABASE()
              AND table_name = %s
              AND non_unique = 0
            ORDER BY
              CASE WHEN index_name = 'PRIMARY' THEN 1 ELSE 0 END,
              index_name, seq_in_index
            """,
            (tableName,),
        )
        rows = cursor.fetchall()
        grouped: Dict[str, List[Tuple[int, str]]] = {}
        for idx, col, seq in rows:
            if idx == "PRIMARY":
                continue
            grouped.setdefault(idx, []).append((seq, col))
        if not grouped:
            return []
        first = sorted(grouped.keys())[0]
        return [c for _, c in sorted(grouped[first], key=lambda x: x[0])]

    @staticmethod
    def _inferNaturalMergeKeyColumns(
        tableName: str, finalCols: Set[str]
    ) -> List[str]:
        """
        Best-effort natural merge key inference for tables without DB UNIQUE index.

        Material legacy behavior uses this 7-field identity key for upsert logic:
        nvsn/startTime/componentPN/componentMPN/dateCode/lotCode/location.
        Keep this scoped to `*_material` tables only.
        """
        if not tableName.lower().endswith("_material"):
            return []
        materialNaturalKey = [
            "nvsn",
            "startTime",
            "componentPN",
            "componentMPN",
            "dateCode",
            "lotCode",
            "location",
        ]
        if all(c in finalCols for c in materialNaturalKey):
            return materialNaturalKey
        return []


# Backward-compatible alias
MergeStrategy = MergeEngine


# Legacy BatchWriter.mergeIntoTarget shim (kept for any external caller).
def _legacy_mergeIntoTarget(
    self: BatchWriter,
    tempTable: str, finalTable: str,
    dataColumns: List[str], mergeUpdateSql: str,
) -> int:
    if not hasattr(self, '_mergeEngine'):
        self._mergeEngine = MergeEngine(self.pool, self.retryEngine)
    result = self._mergeEngine.merge(
        tempTable, finalTable, dataColumns, mergeUpdateSql,
    )
    return result.totalAffected


BatchWriter.mergeIntoTarget = _legacy_mergeIntoTarget
BatchWriter.extractUpdateColumns = staticmethod(MergeEngine._extractUpdateColumns)
BatchWriter.getTableColumns = staticmethod(MergeEngine._getTableColumns)
BatchWriter.getBusinessUniqueKeyColumns = staticmethod(
    MergeEngine._getBusinessUniqueKeyColumns
)


# ============================================================
# Section N: MetricsCollector (Spec §MetricsCollector)
# ============================================================

class MetricsCollector:
    """
    Minimal pipeline metrics (Spec §MetricsCollector):
        rowsRead / rowsLoaded / rowsFailed / duration / retryCount

    Lightweight, thread-safe. PipelineContext.fileMetrics is preserved for
    backward compatibility of the file report output; MetricsCollector
    provides a parallel summary view.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.rowsRead = 0
        self.rowsLoaded = 0
        self.rowsFailed = 0
        self.retryCount = 0
        self._startedAt = time.time()
        self._endedAt: Optional[float] = None

    def incRead(self, n: int = 1):
        with self._lock:
            self.rowsRead += n

    def incLoaded(self, n: int = 1):
        with self._lock:
            self.rowsLoaded += n

    def incFailed(self, n: int = 1):
        with self._lock:
            self.rowsFailed += n

    def incRetry(self, n: int = 1):
        with self._lock:
            self.retryCount += n

    def finish(self):
        with self._lock:
            self._endedAt = time.time()

    @property
    def durationS(self) -> float:
        end = self._endedAt or time.time()
        return max(0.0, end - self._startedAt)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "rowsRead": self.rowsRead,
                "rowsLoaded": self.rowsLoaded,
                "rowsFailed": self.rowsFailed,
                "retryCount": self.retryCount,
                "durationS": self.durationS,
            }


# ============================================================
# Section O: Streaming pipeline data classes
# ============================================================

@dataclass
class ChunkResult:
    groupKey: str
    chunkIdx: int
    rowCount: int
    success: bool = False
    error: Optional[str] = None
    writeCsvMs: int = 0
    loadMs: int = 0
    mergeMs: int = 0
    mergeUpdated: int = 0
    mergeInserted: int = 0
    durationMs: int = 0


@dataclass
class GroupSummary:
    groupKey: str
    targetTable: str = ""
    totalChunks: int = 0
    successChunks: int = 0
    failedChunks: int = 0
    totalRows: int = 0
    insertedRows: int = 0
    updatedRows: int = 0
    dlqRows: int = 0
    recomputeKeys: int = 0
    recomputeUpdated: int = 0
    recomputeMs: int = 0
    historyKeys: Set[Tuple] = field(default_factory=set)


class PipelineContext:
    """Single-file streaming context."""

    def __init__(self, filePath: str, flowType: str):
        self.filePath = filePath
        self.filename = os.path.basename(filePath)
        self.flowType = flowType
        self.fileSize = os.path.getsize(filePath) if os.path.exists(filePath) else 0
        self.startedAt = datetime.datetime.now()
        self.runId = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"

        self.chunkSizer = AdaptiveChunkSizer(self.fileSize, flowType)
        self.chunkSize = self.chunkSizer.initialChunkSize()

        self.groupSummaries: Dict[str, GroupSummary] = {}
        self.chunkResults: List[ChunkResult] = []

        self.phaseMetrics: Dict[str, Dict] = {}
        self.warnings: List[str] = []
        self.lastFailure: Optional[str] = None
        self.aborted: bool = False

        # Legacy file-level metrics kept verbatim so report output is unchanged.
        self.fileMetrics: Dict[str, int] = {
            "totalRows": 0, "validRows": 0, "invalidRows": 0,
            "dedupRemoved": 0, "groupedRows": 0, "processedRows": 0,
            "failedRows": 0, "isolatedRows": 0, "rowConvertFailed": 0,
            "groupFailures": 0, "dlqRows": 0,
            "totalChunks": 0, "successChunks": 0, "failedChunks": 0,
        }

        # Parallel minimal metrics view (Spec §MetricsCollector)
        self.metrics = MetricsCollector()

    def getOrCreateSummary(self, groupKey: str) -> GroupSummary:
        s = self.groupSummaries.get(groupKey)
        if s is None:
            s = GroupSummary(groupKey=groupKey)
            self.groupSummaries[groupKey] = s
        return s

    def recordPhase(self, phaseName: str, **kwargs):
        self.phaseMetrics[phaseName] = {
            **kwargs, "ts": datetime.datetime.now().isoformat(),
        }

    def addWarning(self, msg: str):
        self.warnings.append(msg)
        Logger.warn("[%s] %s", self.filename, msg)

    def fail(self, phase: str, reason: str, abort: bool = True):
        self.lastFailure = f"{phase}: {reason}"
        if abort:
            self.aborted = True

    def markMetric(self, key: str, delta: int = 1):
        self.fileMetrics[key] = self.fileMetrics.get(key, 0) + delta

    def report(self) -> Dict:
        endedAt = datetime.datetime.now()
        groupReports = {}
        for gk, summary in self.groupSummaries.items():
            groupReports[gk] = {
                "targetTable": summary.targetTable,
                "totalChunks": summary.totalChunks,
                "successChunks": summary.successChunks,
                "failedChunks": summary.failedChunks,
                "totalRows": summary.totalRows,
                "insertedRows": summary.insertedRows,
                "updatedRows": summary.updatedRows,
                "dlqRows": summary.dlqRows,
                "recomputeKeys": summary.recomputeKeys,
                "recomputeUpdated": summary.recomputeUpdated,
                "recomputeMs": summary.recomputeMs,
            }

        success = (
            self.lastFailure is None
            and not self.aborted
            and self.fileMetrics.get("failedChunks", 0) == 0
        )
        self.metrics.finish()
        return {
            "filename": self.filename,
            "flowType": self.flowType,
            "fileSize": self.fileSize,
            "runId": self.runId,
            "startedAt": self.startedAt.isoformat(),
            "endedAt": endedAt.isoformat(),
            "durationS": (endedAt - self.startedAt).total_seconds(),
            "phaseMetrics": self.phaseMetrics,
            "fileMetrics": self.fileMetrics,
            "groups": groupReports,
            "warnings": self.warnings,
            "lastFailure": self.lastFailure,
            "success": success,
            # New: minimal metrics snapshot (does not replace fileMetrics).
            "metrics": self.metrics.snapshot(),
        }


# Backward-compatible alias
FlowContext = PipelineContext


class GroupBuffer:
    """Per-group row buffer; flushes when chunkSize is reached."""

    def __init__(
        self, groupKey: str, chunkSize: int,
        flushCallback: Callable[[str, List[Dict], int], ChunkResult],
    ):
        self.groupKey = groupKey
        self.chunkSize = chunkSize
        self.flushCallback = flushCallback
        self.buffer: List[Dict] = []
        self.chunkIdx = 0
        self.targetTable: Optional[str] = None
        self.tableEnsured: bool = False
        self.persistentStagingTable: Optional[str] = None
        self.totalRows = 0

    def append(self, row: Dict) -> Optional[ChunkResult]:
        self.buffer.append(row)
        self.totalRows += 1
        if len(self.buffer) >= self.chunkSize:
            return self.flush()
        return None

    def flush(self) -> Optional[ChunkResult]:
        if not self.buffer:
            return None
        rows = self.buffer
        self.buffer = []
        self.chunkIdx += 1
        return self.flushCallback(self.groupKey, rows, self.chunkIdx - 1)

    def updateChunkSize(self, newSize: int):
        self.chunkSize = max(1, newSize)


class ChunkExecutor:
    """Single chunk persist: writeCsv → ensureTable → LOAD → MERGE."""

    def __init__(
        self,
        connectionPool: ConnectionPool,
        loader: BatchWriter,
        mergeEngine: MergeEngine,
        tempMgr: TempResourceManager,
        lockMgr: LockManager,
        backpressure: Optional[BackpressureController] = None,
        ensureTargetTableFn: Optional[Callable[[str, List[Dict]], None]] = None,
        loadDataFieldsSql: str = "",
        tempCsvFields: Tuple = (),
        mergeUpdateFields: Tuple = (),
        writeTempCsvFn: Optional[Callable[[str, List[Dict]], None]] = None,
        preserveNullUpdates: bool = False,
        enforceSourcePriority: bool = False,
    ):
        self.pool = connectionPool
        self.loader = loader
        self.mergeEngine = mergeEngine
        self.tempMgr = tempMgr
        self.lockMgr = lockMgr
        self.backpressure = backpressure
        self.ensureTargetTableFn = ensureTargetTableFn
        self.loadDataFieldsSql = loadDataFieldsSql
        self.tempCsvFields = tempCsvFields
        self.mergeUpdateFields = mergeUpdateFields
        self.writeTempCsvFn = writeTempCsvFn or self._defaultWriteTempCsv
        self.preserveNullUpdates = preserveNullUpdates
        self.enforceSourcePriority = enforceSourcePriority

    def execute(
        self, groupKey: str, chunkIdx: int,
        rows: List[Dict], groupBuffer: GroupBuffer,
    ) -> ChunkResult:
        result = ChunkResult(
            groupKey=groupKey, chunkIdx=chunkIdx, rowCount=len(rows),
        )
        startTime = time.time()

        if groupBuffer.targetTable is None:
            raise RuntimeError(f"GroupBuffer[{groupKey}] missing targetTable")
        targetTable = groupBuffer.targetTable

        if not groupBuffer.tableEnsured:
            if self.ensureTargetTableFn:
                self.ensureTargetTableFn(targetTable, rows)
            groupBuffer.tableEnsured = True

        stagingTable = groupBuffer.persistentStagingTable
        if stagingTable is None:
            stagingTable = self.tempMgr.makeTempTableName(targetTable)
            self._createStagingTable(targetTable, stagingTable)
            groupBuffer.persistentStagingTable = stagingTable
        else:
            self._truncateStagingTable(stagingTable)

        t0 = time.time()
        tempCsv = self.tempMgr.makeTempCsvPath(prefix=f"{groupKey}_c{chunkIdx}")
        try:
            self.writeTempCsvFn(tempCsv, rows)
            result.writeCsvMs = int((time.time() - t0) * 1000)

            t0 = time.time()
            self._loadWithFallback(tempCsv, stagingTable, rows)
            result.loadMs = int((time.time() - t0) * 1000)

            t0 = time.time()
            with self.lockMgr.lock(targetTable):
                mergeResult = self.mergeEngine.merge(
                    stagingTable=stagingTable,
                    targetTable=targetTable,
                    dataColumns=list(self.tempCsvFields),
                    mergeUpdateSql=self._buildMergeUpdateSql(),
                    preserveNullUpdates=self.preserveNullUpdates,
                    enforceSourcePriority=self.enforceSourcePriority,
                )
            result.mergeMs = int((time.time() - t0) * 1000)
            result.mergeUpdated = mergeResult.updatedRows
            result.mergeInserted = mergeResult.insertedRows
            result.success = True
        except Exception as e:
            result.success = False
            result.error = f"{type(e).__name__}: {e}"
            Logger.error(
                "ChunkExecutor failed [group=%s, chunk=%s]: %s",
                groupKey, chunkIdx, e,
            )
            raise
        finally:
            try:
                self.tempMgr.cleanupCsv(tempCsv)
            except Exception:
                pass
            result.durationMs = int((time.time() - startTime) * 1000)

            if self.backpressure and result.success:
                delay = self.backpressure.suggestDelaySeconds()
                if delay > 0:
                    Logger.debug("Backpressure sleep %ss after chunk", delay)
                    time.sleep(delay)

        return result

    def _createStagingTable(self, targetTable: str, stagingTable: str):
        sourceQ = SecurityUtils.quoteIdentifier(targetTable)
        stagingQ = SecurityUtils.quoteIdentifier(stagingTable)
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {stagingQ}")
                cursor.execute(f"CREATE TABLE {stagingQ} LIKE {sourceQ}")
                conn.commit()
            except Exception as e:
                try:
                    conn.rollback()
                except Exception:
                    pass
                Logger.error(
                    "createStagingTable failed: %s from %s: %s",
                    stagingTable, targetTable, e,
                )
                raise DatabaseError(
                    f"createStagingTable failed: {stagingTable}: {e}"
                ) from e
            finally:
                cursor.close()

    def _truncateStagingTable(self, stagingTable: str):
        stagingQ = SecurityUtils.quoteIdentifier(stagingTable)
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(f"TRUNCATE TABLE {stagingQ}")
                conn.commit()
            except Exception as e:
                Logger.warn(
                    "TRUNCATE failed, fallback to DELETE: %s, err=%s",
                    stagingTable, e,
                )
                try:
                    cursor.execute(f"DELETE FROM {stagingQ}")
                    conn.commit()
                except Exception as e2:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise
            finally:
                cursor.close()

    def _loadWithFallback(self, csvPath: str, stagingTable: str,
                          rows: List[Dict]):
        try:
            self.loader.loadTempTable(csvPath, stagingTable, self.loadDataFieldsSql)
            return
        except Exception as e:
            Logger.warn(
                "LOAD DATA failed, trying batch insert: table=%s, err=%s",
                stagingTable, e,
            )
        try:
            self.loader.loadByBatchInsert(
                csvPath, stagingTable,
                list(self.tempCsvFields), self._buildMergeUpdateSql(),
            )
            return
        except Exception as e:
            Logger.error("Batch insert also failed for %s: %s", stagingTable, e)
            raise

    def _buildMergeUpdateSql(self) -> str:
        return ",\n            ".join(
            f"{f} = VALUES({f})" for f in self.mergeUpdateFields
        )

    @staticmethod
    def _defaultWriteTempCsv(path: str, rows: List[Dict]):
        BatchWriter.writeChunk(path, rows, fields=None)


class StreamingPipeline:
    """Single-file single-pass micro-batch streaming pipeline."""

    def __init__(
        self,
        ctx: PipelineContext,
        convertRowFn: Callable,
        validateRowFn: Callable,
        dedupKeyFn: Callable,
        computeGroupKeyFn: Callable,
        targetTableFn: Callable,
        ensureTargetTableFn: Callable,
        recomputeHistoryFn: Callable,
        writeTempCsvFn: Callable,
        tempCsvFields: Tuple,
        mergeUpdateFields: Tuple,
        loadDataFieldsSql: str,
        connectionPool: ConnectionPool,
        loader: BatchWriter,
        mergeEngine: MergeEngine,
        tempMgr: TempResourceManager,
        dlq: DeadLetterQueue,
        lockMgr: LockManager,
        dedup: LRUDeduplicator,
        backpressure: Optional[BackpressureController] = None,
        chunkFailureMode: str = "isolate",
        historyKeyFields: Tuple[str, ...] = ("nvsn", "station"),
        duplicatePolicy: str = "first",
        preserveNullUpdates: bool = False,
        sourceVersion: Optional[Tuple[int, str]] = None,
    ):
        self.ctx = ctx
        self.convertRowFn = convertRowFn
        self.validateRowFn = validateRowFn
        self.dedupKeyFn = dedupKeyFn
        self.computeGroupKeyFn = computeGroupKeyFn
        self.targetTableFn = targetTableFn
        self.ensureTargetTableFn = ensureTargetTableFn
        self.recomputeHistoryFn = recomputeHistoryFn
        self.writeTempCsvFn = writeTempCsvFn
        self.tempCsvFields = tempCsvFields
        self.mergeUpdateFields = mergeUpdateFields
        self.loadDataFieldsSql = loadDataFieldsSql
        self.pool = connectionPool
        self.loader = loader
        self.mergeEngine = mergeEngine
        self.tempMgr = tempMgr
        self.dlq = dlq
        self.lockMgr = lockMgr
        self.dedup = dedup
        self.backpressure = backpressure
        self.chunkFailureMode = chunkFailureMode
        self.duplicatePolicy = duplicatePolicy
        self.preserveNullUpdates = preserveNullUpdates
        self.sourceVersion = sourceVersion
        self._lastNonNullRows: "OrderedDict[Any, Dict]" = OrderedDict()
        # Hook-injected history-key field names (Parser-provided; default
        # preserves the prior Process behavior verbatim).
        self.historyKeyFields = tuple(historyKeyFields)

        self.groupBuffers: Dict[str, GroupBuffer] = {}
        self.chunkExecutor = ChunkExecutor(
            connectionPool=connectionPool, loader=loader,
            mergeEngine=mergeEngine, tempMgr=tempMgr,
            lockMgr=lockMgr, backpressure=backpressure,
            ensureTargetTableFn=ensureTargetTableFn,
            loadDataFieldsSql=loadDataFieldsSql,
            tempCsvFields=tempCsvFields,
            mergeUpdateFields=mergeUpdateFields,
            writeTempCsvFn=writeTempCsvFn,
            preserveNullUpdates=preserveNullUpdates,
            enforceSourcePriority=sourceVersion is not None,
        )

    def run(self):
        ctx = self.ctx
        streamStart = time.time()

        try:
            streamer = CsvStreamReader(ctx.filePath)
            fieldNames = streamer.readHeader()
            if not fieldNames:
                ctx.fail("openAndRead", "No header found", abort=True)
                return
            ctx.recordPhase(
                "openAndRead",
                durationMs=int((time.time() - streamStart) * 1000),
                columns=len(fieldNames), success=True,
            )
        except Exception as e:
            ctx.fail("openAndRead", str(e), abort=True)
            ctx.recordPhase("openAndRead", success=False, error=str(e))
            return

        streamPhaseStart = time.time()
        try:
            for rawRow in streamer.streamRows(fieldNames):
                ctx.markMetric("totalRows", 1)
                ctx.metrics.incRead(1)
                self._processOneRow(rawRow)
        except Exception as e:
            ctx.fail("stream", str(e), abort=True)
            Logger.error("[%s] streaming failed: %s", ctx.filename, e)
            Logger.error("%s", traceback.format_exc())

        if not ctx.aborted and self.duplicatePolicy == "last_non_null":
            self._emitLastNonNullRows()

        ctx.recordPhase(
            "stream",
            durationMs=int((time.time() - streamPhaseStart) * 1000),
            totalRows=ctx.fileMetrics.get("totalRows", 0),
            validRows=ctx.fileMetrics.get("validRows", 0),
            invalidRows=ctx.fileMetrics.get("invalidRows", 0),
            dedupRemoved=ctx.fileMetrics.get("dedupRemoved", 0),
            groupedRows=ctx.fileMetrics.get("groupedRows", 0),
            success=not ctx.aborted,
        )

        if not ctx.aborted:
            flushStart = time.time()
            self._flushAllRemaining()
            ctx.recordPhase(
                "flushRemaining",
                durationMs=int((time.time() - flushStart) * 1000),
                success=True,
            )

        if not ctx.aborted:
            self._runRecomputeHistory()

        self._cleanupStagingTables()

    def _processOneRow(self, rawRow: Dict):
        ctx = self.ctx
        try:
            result = self.convertRowFn(rawRow, ctx.filename)
        except Exception as e:
            ctx.markMetric("rowConvertFailed", 1)
            ctx.markMetric("invalidRows", 1)
            Logger.debug("convertRow failed: %s", e)
            return

        if result is None:
            ctx.markMetric("invalidRows", 1)
            return

        if isinstance(result, list):
            for r in result:
                self._handleConvertedRow(r)
        else:
            self._handleConvertedRow(result)

    def _handleConvertedRow(self, row: Dict):
        ctx = self.ctx
        if self.sourceVersion is not None:
            row["sourceFileTimeNs"] = self.sourceVersion[0]
            row["sourceFileTieBreak"] = self.sourceVersion[1]
        try:
            if not self.validateRowFn(row):
                ctx.markMetric("invalidRows", 1)
                return
        except Exception:
            ctx.markMetric("invalidRows", 1)
            return

        ctx.markMetric("validRows", 1)

        try:
            key = self.dedupKeyFn(row)
        except Exception:
            ctx.markMetric("invalidRows", 1)
            return

        if self.duplicatePolicy == "last_non_null":
            existing = self._lastNonNullRows.get(key)
            if existing is not None:
                ctx.markMetric("dedupRemoved", 1)
                if existing != row:
                    self._lastNonNullRows[key] = mergeLastNonNullRow(
                        existing, row,
                    )
                    ctx.markMetric("duplicateRowsMerged", 1)
                return
            self._lastNonNullRows[key] = dict(row)
            return

        if self.dedup.isDuplicate(key):
            ctx.markMetric("dedupRemoved", 1)
            return

        self._appendGroupedRow(row)

    def _emitLastNonNullRows(self):
        for row in self._lastNonNullRows.values():
            self._appendGroupedRow(row)
        self._lastNonNullRows.clear()

    def _appendGroupedRow(self, row: Dict):
        ctx = self.ctx
        try:
            groupKey = self.computeGroupKeyFn(row)
        except Exception as e:
            Logger.debug("computeGroupKey failed: %s", e)
            ctx.markMetric("invalidRows", 1)
            return

        if not groupKey:
            ctx.markMetric("invalidRows", 1)
            return

        ctx.markMetric("groupedRows", 1)
        buf = self._getOrCreateGroupBuffer(groupKey)
        buf.append(row)

    def _getOrCreateGroupBuffer(self, groupKey: str) -> GroupBuffer:
        buf = self.groupBuffers.get(groupKey)
        if buf is None:
            buf = GroupBuffer(
                groupKey=groupKey, chunkSize=self.ctx.chunkSize,
                flushCallback=self._flushChunk,
            )
            buf.targetTable = self.targetTableFn(groupKey)
            summary = self.ctx.getOrCreateSummary(groupKey)
            summary.targetTable = buf.targetTable
            self.groupBuffers[groupKey] = buf
        return buf

    def _flushChunk(self, groupKey: str, rows: List[Dict],
                    chunkIdx: int) -> ChunkResult:
        ctx = self.ctx
        buf = self.groupBuffers[groupKey]
        summary = ctx.getOrCreateSummary(groupKey)

        try:
            result = self.chunkExecutor.execute(groupKey, chunkIdx, rows, buf)
        except Exception as e:
            result = ChunkResult(
                groupKey=groupKey, chunkIdx=chunkIdx,
                rowCount=len(rows), success=False,
                error=f"{type(e).__name__}: {e}",
            )

        ctx.chunkResults.append(result)
        summary.totalChunks += 1
        summary.totalRows += result.rowCount
        ctx.markMetric("totalChunks", 1)

        if result.success:
            summary.successChunks += 1
            summary.updatedRows += result.mergeUpdated
            summary.insertedRows += result.mergeInserted
            ctx.markMetric("processedRows", result.rowCount)
            ctx.markMetric("successChunks", 1)
            ctx.metrics.incLoaded(result.rowCount)

            loadLevel = (
                self.backpressure.currentLoadLevel()
                if self.backpressure else None
            )
            newSize = ctx.chunkSizer.feedback(
                result.rowCount, result.durationMs, loadLevel,
            )
            if newSize != buf.chunkSize:
                buf.updateChunkSize(newSize)
                ctx.chunkSize = newSize
        else:
            summary.failedChunks += 1
            summary.dlqRows += result.rowCount
            ctx.markMetric("failedChunks", 1)
            ctx.markMetric("dlqRows", result.rowCount)
            ctx.markMetric("failedRows", result.rowCount)
            ctx.metrics.incFailed(result.rowCount)

            ctx.addWarning(
                f"chunk failed [group={groupKey}, chunk={chunkIdx}, "
                f"rows={result.rowCount}]: {result.error}"
            )

            if self.chunkFailureMode == "abort":
                ctx.fail(
                    f"chunk[{groupKey}/{chunkIdx}]",
                    result.error or "unknown", abort=True,
                )
            else:
                self.dlq.writeBadRows(
                    rows, reason=f"chunk_failed_{groupKey}_{chunkIdx}",
                )

        self._collectHistoryKeys(summary, rows)
        return result

    def _flushAllRemaining(self):
        for groupKey in list(self.groupBuffers.keys()):
            buf = self.groupBuffers[groupKey]
            if buf.buffer:
                buf.flush()

    def _collectHistoryKeys(self, summary: GroupSummary, rows: List[Dict]):
        """
        Collect (field-tuple) keys for downstream recomputeHistory.

        The set of field names is supplied by the Parser via
        StreamingPipeline.historyKeyFields. Default ("nvsn", "station")
        preserves the prior Process behavior bit-for-bit; Parsers that do
        not implement `recomputeHistory` are unaffected (their no-op hook
        simply ignores the collected keys).
        """
        fields = self.historyKeyFields
        if not fields:
            return
        for row in rows:
            values = tuple(row.get(fn) for fn in fields)
            if all(v for v in values):
                summary.historyKeys.add(values)

    def _runRecomputeHistory(self):
        ctx = self.ctx
        if self.recomputeHistoryFn is None:
            return

        for groupKey, summary in ctx.groupSummaries.items():
            if summary.failedChunks > 0:
                Logger.warn(
                    "[%s] skip recomputeHistory for failed group %s",
                    ctx.filename, groupKey,
                )
                continue
            if not summary.historyKeys:
                continue

            fields = self.historyKeyFields
            currentRows = [
                {fn: vals[idx] for idx, fn in enumerate(fields)}
                for vals in summary.historyKeys
            ]
            t0 = time.time()
            try:
                self.recomputeHistoryFn(groupKey, summary.targetTable, currentRows)
                summary.recomputeKeys = len(summary.historyKeys)
            except Exception as e:
                ctx.addWarning(
                    f"recomputeHistory failed for group[{groupKey}]: {e}"
                )
                Logger.error("recomputeHistory failed [%s]: %s", groupKey, e)
                Logger.error("%s", traceback.format_exc())
            finally:
                summary.recomputeMs = int((time.time() - t0) * 1000)

        ctx.recordPhase(
            "recomputeHistory",
            durationMs=sum(s.recomputeMs for s in ctx.groupSummaries.values()),
            groupCount=len(ctx.groupSummaries),
            totalKeys=sum(s.recomputeKeys for s in ctx.groupSummaries.values()),
        )

    def _cleanupStagingTables(self):
        try:
            with self.pool.acquire() as conn:
                cursor = conn.cursor()
                for buf in self.groupBuffers.values():
                    if buf.persistentStagingTable:
                        try:
                            stagingQ = SecurityUtils.quoteIdentifier(
                                buf.persistentStagingTable
                            )
                            cursor.execute(f"DROP TABLE IF EXISTS {stagingQ}")
                        except Exception as e:
                            Logger.warn(
                                "cleanup staging table failed: %s, err=%s",
                                buf.persistentStagingTable, e,
                            )
                conn.commit()
                cursor.close()
        except Exception as e:
            Logger.warn("_cleanupStagingTables failed: %s", e)


# ============================================================
# Section P: SfcEtlOrchestrator
# ============================================================

_SOURCE_FILE_TIME_RE = re.compile(r"(\d{8}T\d{4}(?:\d{2})?)", re.IGNORECASE)


def sourceFileVersion(filePath: str) -> Tuple[int, str]:
    """
    Return a deterministic source version: filename generation time first,
    filesystem mtime only when the filename has no parseable generation token.
    """
    fileName = os.path.basename(filePath)
    matches = _SOURCE_FILE_TIME_RE.findall(fileName)
    if matches:
        token = matches[-1]
        fmt = "%Y%m%dT%H%M%S" if len(token) == 15 else "%Y%m%dT%H%M"
        try:
            parsed = datetime.datetime.strptime(token, fmt)
            return int(parsed.timestamp() * 1_000_000_000), "filename"
        except ValueError:
            pass
    return os.stat(filePath).st_mtime_ns, "mtime"


@dataclass
class FileTask:
    """Single-file task wrapper (LPT-scheduled by file size)."""
    filePath: str
    fileSize: int
    flowType: str
    etl: "SfcEtlBase"
    priority: Any = 0

    @classmethod
    def fromPath(cls, etl: "SfcEtlBase", filePath: str) -> "FileTask":
        size = os.path.getsize(filePath) if os.path.exists(filePath) else 0
        return cls(
            filePath=filePath, fileSize=size,
            flowType=etl.flowType, etl=etl,
            priority=etl.fileTaskPriority(filePath, size),
        )


class FileCheckpointStore:
    """Durable, file-level ETL checkpoint state in the target MySQL database."""

    TABLE_NAME = "sfcEtlFileCheckpoint"

    def __init__(self, pool: ConnectionPool):
        self.pool = pool
        self._ready = False
        self._lock = threading.Lock()

    @staticmethod
    def taskKey(flowType: str, filePath: str, fileSize: int, mtimeNs: int) -> str:
        identity = "\0".join(
            (flowType, os.path.realpath(filePath), str(fileSize), str(mtimeNs))
        )
        return hashlib.sha256(identity.encode("utf-8")).hexdigest()

    def metadata(self, flowType: str, filePath: str) -> Dict[str, Any]:
        stat = os.stat(filePath)
        return {
            "taskKey": self.taskKey(
                flowType, filePath, stat.st_size, stat.st_mtime_ns,
            ),
            "flowType": flowType,
            "filePath": os.path.realpath(filePath),
            "fileName": os.path.basename(filePath),
            "fileSize": stat.st_size,
            "fileMtimeNs": stat.st_mtime_ns,
        }

    def ensureTable(self):
        with self._lock:
            if self._ready:
                return
            with self.pool.acquire() as conn:
                cursor = conn.cursor()
                try:
                    cursor.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS
                        {SecurityUtils.quoteIdentifier(self.TABLE_NAME)} (
                            taskKey CHAR(64) NOT NULL,
                            flowType VARCHAR(32) NOT NULL,
                            filePath VARCHAR(2048) NOT NULL,
                            fileName VARCHAR(512) NOT NULL,
                            fileSize BIGINT NOT NULL,
                            fileMtimeNs BIGINT NOT NULL,
                            status VARCHAR(16) NOT NULL,
                            attemptCount INT NOT NULL DEFAULT 0,
                            startedAt DATETIME NULL,
                            finishedAt DATETIME NULL,
                            updatedAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                                ON UPDATE CURRENT_TIMESTAMP,
                            rowsRead BIGINT NOT NULL DEFAULT 0,
                            validRows BIGINT NOT NULL DEFAULT 0,
                            invalidRows BIGINT NOT NULL DEFAULT 0,
                            dedupRemoved BIGINT NOT NULL DEFAULT 0,
                            mergedRows BIGINT NOT NULL DEFAULT 0,
                            lastError TEXT NULL,
                            PRIMARY KEY (taskKey),
                            KEY idx_status_flow_updated (status, flowType, updatedAt),
                            KEY idx_file_name (fileName)
                        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                        """
                    )
                    conn.commit()
                    self._ready = True
                finally:
                    cursor.close()

    def pendingPaths(self, flowType: str, filePaths: List[str]) -> List[str]:
        self.ensureTable()
        pending = []
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                for filePath in filePaths:
                    meta = self.metadata(flowType, filePath)
                    cursor.execute(
                        f"""
                        SELECT status FROM
                        {SecurityUtils.quoteIdentifier(self.TABLE_NAME)}
                        WHERE taskKey = %s
                        """,
                        (meta["taskKey"],),
                    )
                    row = cursor.fetchone()
                    if row and row[0] == "complete":
                        continue
                    pending.append(filePath)
            finally:
                cursor.close()
        return pending

    def registerPending(self, flowType: str, filePaths: List[str]) -> int:
        """Persist scanned-but-not-yet-dispatched files for safe later recovery."""
        self.ensureTable()
        rows = []
        for filePath in filePaths:
            try:
                meta = self.metadata(flowType, filePath)
            except OSError:
                continue
            rows.append((
                meta["taskKey"], meta["flowType"], meta["filePath"],
                meta["fileName"], meta["fileSize"], meta["fileMtimeNs"],
            ))
        if not rows:
            return 0
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.executemany(
                    f"""
                    INSERT INTO {SecurityUtils.quoteIdentifier(self.TABLE_NAME)}
                    (taskKey, flowType, filePath, fileName, fileSize, fileMtimeNs,
                     status, attemptCount)
                    VALUES (%s, %s, %s, %s, %s, %s, 'pending', 0)
                    ON DUPLICATE KEY UPDATE taskKey = taskKey
                    """,
                    rows,
                )
                conn.commit()
            finally:
                cursor.close()
        return len(rows)

    def markRunning(self, flowType: str, filePath: str):
        meta = self.metadata(flowType, filePath)
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    f"""
                    INSERT INTO {SecurityUtils.quoteIdentifier(self.TABLE_NAME)}
                    (taskKey, flowType, filePath, fileName, fileSize, fileMtimeNs,
                     status, attemptCount, startedAt, lastError)
                    VALUES (%s, %s, %s, %s, %s, %s, 'running', 1, NOW(), NULL)
                    ON DUPLICATE KEY UPDATE
                        status = 'running',
                        attemptCount = attemptCount + 1,
                        startedAt = NOW(),
                        finishedAt = NULL,
                        lastError = NULL
                    """,
                    (
                        meta["taskKey"], meta["flowType"], meta["filePath"],
                        meta["fileName"], meta["fileSize"], meta["fileMtimeNs"],
                    ),
                )
                conn.commit()
            finally:
                cursor.close()

    def markFinished(
        self, flowType: str, filePath: str, report: Dict[str, Any],
    ):
        meta = self.metadata(flowType, filePath)
        metrics = report.get("fileMetrics") or {}
        success = bool(report.get("success"))
        status = "complete" if success else "failed"
        with self.pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    f"""
                    UPDATE {SecurityUtils.quoteIdentifier(self.TABLE_NAME)}
                    SET status = %s,
                        finishedAt = NOW(),
                        rowsRead = %s,
                        validRows = %s,
                        invalidRows = %s,
                        dedupRemoved = %s,
                        mergedRows = %s,
                        lastError = %s
                    WHERE taskKey = %s
                    """,
                    (
                        status,
                        metrics.get("totalRows", 0),
                        metrics.get("validRows", 0),
                        metrics.get("invalidRows", 0),
                        metrics.get("dedupRemoved", 0),
                        metrics.get("mergedRows", 0),
                        None if success else report.get("error"),
                        meta["taskKey"],
                    ),
                )
                conn.commit()
            finally:
                cursor.close()


class SfcEtlOrchestrator:
    """
    Multi-file scheduler:
        - LPT ordering (largest files first)
        - Same-table writes serialized by LockManager
        - Worker count adjusted by current DB load
    """

    def __init__(
        self,
        connectionPool: ConnectionPool,
        lockMgr: LockManager,
        backpressure: BackpressureController,
        maxWorkers: int = 4,
    ):
        self.pool = connectionPool
        self.lockMgr = lockMgr
        self.backpressure = backpressure
        self.maxWorkers = maxWorkers

    def runTasks(
        self,
        tasks: List[FileTask],
        collectReports: bool = True,
        checkpointStore: Optional[FileCheckpointStore] = None,
    ) -> List[Dict]:
        if not tasks:
            return []

        sortedTasks = sorted(tasks, key=lambda t: t.priority, reverse=True)
        Logger.info(
            "Orchestrator: %s tasks, maxWorkers=%s, first=%s (%.1fMB)",
            len(sortedTasks), self.maxWorkers,
            sortedTasks[0].filePath,
            sortedTasks[0].fileSize / (1024 * 1024),
        )

        reports: List[Dict] = []
        reportsLock = threading.Lock()

        def _runOne(task: FileTask):
            try:
                if checkpointStore:
                    checkpointStore.markRunning(task.flowType, task.filePath)
                report = task.etl.runFile(task.filePath)
                if checkpointStore:
                    checkpointStore.markFinished(
                        task.flowType, task.filePath, report,
                    )
                if collectReports:
                    with reportsLock:
                        reports.append(report)
                return report
            except Exception as e:
                Logger.error("runFile crashed for %s: %s", task.filePath, e)
                Logger.error("%s", traceback.format_exc())
                fallback = {
                    "filename": os.path.basename(task.filePath),
                    "success": False, "error": str(e),
                }
                if checkpointStore:
                    try:
                        checkpointStore.markFinished(
                            task.flowType, task.filePath, fallback,
                        )
                    except Exception as checkpointError:
                        Logger.error(
                            "Checkpoint update failed for %s: %s",
                            task.filePath, checkpointError,
                        )
                if collectReports:
                    with reportsLock:
                        reports.append(fallback)
                return fallback

        loadLevel = self.backpressure.currentLoadLevel()
        effectiveWorkers = self._computeEffectiveWorkers(loadLevel)
        Logger.info(
            "Orchestrator effectiveWorkers=%s (loadLevel=%s)",
            effectiveWorkers, loadLevel,
        )

        with ThreadPoolExecutor(
            max_workers=effectiveWorkers, thread_name_prefix="SfcEtlWorker",
        ) as executor:
            futures = [executor.submit(_runOne, t) for t in sortedTasks]
            for f in futures:
                try:
                    f.result()
                except Exception as e:
                    Logger.error("task future failed: %s", e)

        return reports

    def _computeEffectiveWorkers(self, loadLevel: str) -> int:
        if loadLevel == "high":
            return max(1, self.maxWorkers // 4)
        if loadLevel == "medium":
            return max(1, self.maxWorkers // 2)
        return self.maxWorkers


# ============================================================
# Section Q: SfcEtlBase (Spec §SfcEtlBase)
# ============================================================

class SfcEtlBase(ABC):
    """
    SFC ETL base class — *flow only*, no business decisions.

    Streaming skeleton (internal; uses StreamingPipeline):
        1. open + read header           (read)
        2. convert + validate + dedup + group + buffer
                                        (transform / validate)
        3. flush when full (writeCsv → LOAD → MERGE)
                                        (write / merge)
        4. end of file: flush remaining + recomputeHistory + cleanup

    Required hooks (subclasses must override):
        flowType                    (class attribute)
        convertRow(rawRow, filename) -> Dict | List[Dict] | None
        dedupKey(row) -> tuple
        targetTable(groupKey) -> str
        tempCsvFields() -> tuple
        mergeUpdateFields() -> tuple
        + (computeGroupKey OR groupRows, choose one)

    Optional hooks (subclasses may override):
        validateRow(row) -> bool
        recomputeHistory(groupKey, targetTable, currentRows)
        ensureTargetTable(tableName, sampleRows)
        loadDataFieldsSql() -> str
        historyKeyFields() -> tuple
        writeTempCsv  (override `_writeTempCsvWithFields` when customizing)

    Spec-required spelling shims (delegate to the canonical hooks above):
        validateRow / transformRow / resolveTable / processChunk / merge
        read / validate / transform / write
    """

    flowType: str = ""

    # Default per-flow CSV defaults for missing fields. Empty here — subclasses
    # may override `tempCsvDefaults()` to inject per-flow constants
    # (e.g. Process injects iteration=0/iterationFlg='FPY'). This keeps Common
    # business-free.
    def tempCsvDefaults(self) -> Dict[str, Any]:
        return {}

    def duplicatePolicy(self) -> str:
        """Return `first` or `last_non_null` for duplicate keys within a file."""
        return "first"

    def preserveNullUpdates(self) -> bool:
        """Whether SQL NULL from a newer row preserves the existing DB value."""
        return False

    def sourceOrderedMerge(self) -> bool:
        """Whether files must merge serially from oldest source to newest."""
        return False

    def fileTaskPriority(self, filePath: str, fileSize: int):
        if self.sourceOrderedMerge():
            sourceTimeNs, _ = sourceFileVersion(filePath)
            return (-sourceTimeNs, os.path.realpath(filePath))
        return fileSize

    # Parser-injected history key fields. Default preserves the prior Process
    # behavior; flows that do not implement recomputeHistory are unaffected.
    def historyKeyFields(self) -> Tuple[str, ...]:
        return ("nvsn", "station")

    def __init__(
        self,
        mysqlConfig: Dict,
        database: str = DEFAULT_TARGET_DATABASE,
        tempDir: str = ConfigManager.DEFAULT_TEMP_DIR,
        connectionPool: Optional[ConnectionPool] = None,
        tableLockMgr: Optional[LockManager] = None,
        backpressure: Optional[BackpressureController] = None,
    ):
        # Pool: injected by Orchestrator, otherwise self-owned.
        if connectionPool is None:
            self.connectionPool = ConnectionPool(mysqlConfig, database)
            self._ownsPool = True
        else:
            self.connectionPool = connectionPool
            self._ownsPool = False

        # Legacy connectionMgr (kept for external monitor compatibility).
        self.connectionMgr = ConnectionManager(mysqlConfig, database)
        self.connectionMgr.attachPool(self.connectionPool)

        # Locks
        self.lockMgr = tableLockMgr or LockManager()
        self.tableLockMgr = self.lockMgr  # legacy alias

        # Backpressure & pool growth gating
        self.backpressure = backpressure or BackpressureController(self.connectionPool)
        self.connectionPool.setLoadLevelProvider(self.backpressure.currentLoadLevel)

        # Temp + DLQ + path whitelist
        self.tempMgr = TempResourceManager(tempDir)
        self.dlq = DeadLetterQueue(self.tempMgr.badRowDir, self.tempMgr.dlqDir)
        self.pathWhitelist = PathWhitelist([self.tempMgr.tempDir])

        # Engines
        self.retryEngine = RetryEngine()
        self.retryPolicy = self.retryEngine  # legacy alias
        self.loader = BatchWriter(
            self.connectionPool, self.pathWhitelist, self.retryEngine,
        )
        self.mergeEngine = MergeEngine(self.connectionPool, self.retryEngine)
        self.mergeStrategy = self.mergeEngine  # legacy alias

        # Caches & misc
        self.dateCache = DateTimeCache()
        self.dedup = LRUDeduplicator()

        # Ensured-table memoization
        self.ensuredTables: set = set()
        self.tableEnsureLock = threading.Lock()
        self.stageCallback = None

    # ---------- Stage callback (used by external monitor) ----------

    def setStageCallback(self, callback):
        self.stageCallback = callback

    def emitStage(self, ctx: PipelineContext, stageName: str,
                  stageStatus: str, payload: Optional[Dict[str, Any]] = None):
        if not self.stageCallback:
            return
        try:
            self.stageCallback(ctx, stageName, stageStatus, payload or {})
        except Exception as e:
            Logger.warn(
                "stage callback failed[%s][%s]: %s",
                stageName, stageStatus, e,
            )

    # ---------- Required hooks (subclass overrides) ----------

    @abstractmethod
    def convertRow(self, rawRow: Dict, filename: str
                   ) -> Union[Dict, List[Dict], None]:
        """Field mapping. Returns dict (1 row), list[dict] (N rows), None to skip."""

    @abstractmethod
    def dedupKey(self, row: Dict) -> tuple:
        """Deduplication key tuple."""

    @abstractmethod
    def targetTable(self, groupKey: str) -> str:
        """Resolve target table name from group key."""

    @abstractmethod
    def tempCsvFields(self) -> tuple:
        """Temp CSV column order."""

    @abstractmethod
    def mergeUpdateFields(self) -> tuple:
        """Columns updated by ON DUPLICATE KEY UPDATE."""

    # ---------- Choose one: legacy groupRows vs computeGroupKey ----------

    def groupRows(self, rows: List[Dict]) -> Dict[str, List[Dict]]:
        groups: Dict[str, List[Dict]] = defaultdict(list)
        for row in rows:
            gk = self.computeGroupKey(row)
            if gk:
                groups[gk].append(row)
        return dict(groups)

    def computeGroupKey(self, row: Dict) -> Optional[str]:
        return "all"  # default single-group; suits FA / Order

    # ---------- Optional hooks ----------

    def validateRow(self, row: Dict) -> bool:
        return True

    def computeMetrics(self, groupKey: str, rows: List[Dict]):
        """Deprecated; preserved for backward compatibility."""
        pass

    def recomputeHistory(self, groupKey: str, targetTable: str,
                         currentRows: List[Dict]):
        """History recomputation; default no-op. Process overrides."""
        pass

    def ensureTargetTable(self, tableName: str, sampleRows: List[Dict]):
        with self.tableEnsureLock:
            if tableName in self.ensuredTables:
                return
            self.ensuredTables.add(tableName)

    def loadDataFieldsSql(self) -> str:
        return ",\n            ".join(self.tempCsvFields())

    def mergeUpdateSql(self) -> str:
        return ",\n            ".join(
            f"{f} = VALUES({f})" for f in self.mergeUpdateFields()
        )

    def _writeTempCsvWithFields(self, path: str, rows: List[Dict]):
        """Write temp CSV in `tempCsvFields()` order, using `tempCsvDefaults()`."""
        if not rows:
            return
        BatchWriter.writeChunk(
            path, rows,
            fields=self.tempCsvFields(),
            defaults=self.tempCsvDefaults(),
            rowBufferSize=50_000,
            encodeNoneAsNull=self.preserveNullUpdates(),
        )

    # ---------- Spec-required spelling shims (Spec §Parser) ----------
    # These do NOT add new behavior; they are thin name aliases so that
    # both legacy hook names (convertRow / targetTable / ...) and the
    # spec-mandated names (transformRow / resolveTable / ...) are valid
    # entry points. Subclasses may override either spelling.

    def transformRow(self, rawRow: Dict, filename: str):
        return self.convertRow(rawRow, filename)

    def resolveTable(self, groupKey: str) -> str:
        return self.targetTable(groupKey)

    def processChunk(self, groupKey: str, rows: List[Dict], chunkIdx: int):
        """Provided for spec compliance; runtime flow uses StreamingPipeline."""
        # Default: no-op (real chunk processing happens inside StreamingPipeline).
        return None

    def merge(self, stagingTable: str, targetTable: str,
              dataColumns: List[str], mergeUpdateSql: str) -> MergeResult:
        return self.mergeEngine.merge(
            stagingTable, targetTable, dataColumns, mergeUpdateSql,
        )

    # Read / Validate / Transform / Write spec aliases ----------
    def read(self, filePath: str) -> Iterator[Dict]:
        """Spec alias: open file & stream rows (header skipped per CSV standard)."""
        reader = CsvStreamReader(filePath)
        header = reader.readHeader()
        if not header:
            return iter(())
        return reader.streamRows(header)

    def validate(self, row: Dict) -> bool:
        return self.validateRow(row)

    def transform(self, rawRow: Dict, filename: str):
        return self.convertRow(rawRow, filename)

    def write(self, csvPath: str, rows: List[Dict],
              fields: Optional[Tuple[str, ...]] = None):
        BatchWriter.writeChunk(
            csvPath, rows,
            fields=fields or self.tempCsvFields(),
            defaults=self.tempCsvDefaults(),
        )

    # ---------- Main entry points ----------

    def filterStableSourceFiles(self, filePaths: List[str]) -> List[str]:
        """
        Return files that are old enough and unchanged across one shared probe.

        The age check prevents a newly-landed file from being consumed
        immediately.  The second stat catches active writers without sleeping
        once per file.  Skipped files remain unregistered and are discovered
        again by the next keepalive scan.
        """
        if not ConfigManager.envBool("SFC_FILE_STABILITY_ENABLED", True):
            return list(filePaths)

        minAgeSec = max(
            0, ConfigManager.envInt("SFC_FILE_MIN_AGE_SEC", 120),
        )
        probeSec = max(
            0, ConfigManager.envInt("SFC_FILE_STABILITY_PROBE_SEC", 2),
        )
        nowNs = time.time_ns()
        firstSnapshots: Dict[str, Tuple[int, int]] = {}
        skippedRecent = 0
        skippedEmpty = 0
        skippedMissing = 0

        for filePath in filePaths:
            try:
                stat = os.stat(filePath)
            except OSError:
                skippedMissing += 1
                continue
            if stat.st_size <= 0:
                skippedEmpty += 1
                continue
            ageSec = (nowNs - stat.st_mtime_ns) / 1_000_000_000
            if ageSec < minAgeSec:
                skippedRecent += 1
                continue
            firstSnapshots[filePath] = (stat.st_size, stat.st_mtime_ns)

        if firstSnapshots and probeSec:
            time.sleep(probeSec)

        stableFiles = []
        skippedChanging = 0
        for filePath, firstSnapshot in firstSnapshots.items():
            try:
                stat = os.stat(filePath)
                secondSnapshot = (stat.st_size, stat.st_mtime_ns)
            except OSError:
                skippedMissing += 1
                continue
            if secondSnapshot != firstSnapshot:
                skippedChanging += 1
                continue
            stableFiles.append(filePath)

        Logger.info(
            "File stability retained %s/%s %s files "
            "(minAgeSec=%s, probeSec=%s, recent=%s, changing=%s, "
            "empty=%s, missing=%s)",
            len(stableFiles), len(filePaths), self.flowType,
            minAgeSec, probeSec, skippedRecent, skippedChanging,
            skippedEmpty, skippedMissing,
        )
        return stableFiles

    def runFile(self, filePath: str) -> Dict:
        """Process a single file and return a report."""
        initialStat = os.stat(filePath)
        initialSnapshot = (initialStat.st_size, initialStat.st_mtime_ns)
        ctx = PipelineContext(filePath, self.flowType)
        self.dlq.setCurrentSourceFile(ctx.filename)
        fileDedup = LRUDeduplicator(maxKeys=self.dedup.maxKeys)

        Logger.info(
            "[%s] Starting ETL, runId=%s, chunkSize=%s",
            ctx.filename, ctx.runId, ctx.chunkSize,
        )

        try:
            pipeline = StreamingPipeline(
                ctx=ctx,
                convertRowFn=self.convertRow,
                validateRowFn=self.validateRow,
                dedupKeyFn=self.dedupKey,
                computeGroupKeyFn=self.computeGroupKey,
                targetTableFn=self.targetTable,
                ensureTargetTableFn=self.ensureTargetTable,
                recomputeHistoryFn=self.recomputeHistory,
                writeTempCsvFn=self._writeTempCsvWithFields,
                tempCsvFields=self.tempCsvFields(),
                mergeUpdateFields=self.mergeUpdateFields(),
                loadDataFieldsSql=self.loadDataFieldsSql(),
                connectionPool=self.connectionPool,
                loader=self.loader,
                mergeEngine=self.mergeEngine,
                tempMgr=self.tempMgr,
                dlq=self.dlq,
                lockMgr=self.lockMgr,
                dedup=fileDedup,
                backpressure=self.backpressure,
                chunkFailureMode=os.environ.get("SFC_CHUNK_FAILURE_MODE", "isolate"),
                historyKeyFields=self.historyKeyFields(),
                duplicatePolicy=self.duplicatePolicy(),
                preserveNullUpdates=self.preserveNullUpdates(),
                sourceVersion=(
                    (sourceFileVersion(filePath)[0], os.path.realpath(filePath))
                    if self.sourceOrderedMerge() else None
                ),
            )
            pipeline.run()
        except Exception as e:
            ctx.fail("runFile", str(e), abort=True)
            Logger.error("[%s] ETL failed: %s", ctx.filename, e)
            Logger.error("%s", traceback.format_exc())
        finally:
            # `tempMgr` is shared by every worker using this ETL instance.
            # StreamingPipeline cleans only its own staging tables.  Calling
            # the manager-wide cleanup here would drop staging tables still
            # owned by concurrent runFile() workers.
            try:
                finalStat = os.stat(filePath)
                finalSnapshot = (finalStat.st_size, finalStat.st_mtime_ns)
                if finalSnapshot != initialSnapshot:
                    ctx.fail(
                        "fileStability",
                        "Source file changed while ETL was running",
                        abort=True,
                    )
                    Logger.error(
                        "[%s] Source changed during ETL: before=%s after=%s; "
                        "checkpoint remains retryable",
                        ctx.filename, initialSnapshot, finalSnapshot,
                    )
            except OSError as e:
                ctx.fail(
                    "fileStability",
                    f"Source file unavailable after ETL: {e}",
                    abort=True,
                )
            report = ctx.report()
            Logger.info(
                "[%s] Finished, success=%s, duration=%.2fs, "
                "chunks=%s (success=%s, failed=%s)",
                ctx.filename, report['success'], report['durationS'],
                report['fileMetrics']['totalChunks'],
                report['fileMetrics']['successChunks'],
                report['fileMetrics']['failedChunks'],
            )

        return report

    def runDirectory(
        self, dirPath: str, filePattern: str,
        maxWorkers: int = 4, useOrchestrator: bool = True,
    ) -> List[Dict]:
        scanRoots = [dirPath]
        startDateRaw = ConfigManager.envStr("SFC_START_DATE", "").strip()
        if startDateRaw:
            try:
                startDate = datetime.datetime.strptime(
                    startDateRaw, "%Y-%m-%d",
                ).date()
                endDateRaw = ConfigManager.envStr("SFC_END_DATE", "").strip()
                endDate = (
                    datetime.datetime.strptime(endDateRaw, "%Y-%m-%d").date()
                    if endDateRaw else datetime.date.today()
                )
                if endDate < startDate:
                    raise ValueError(
                        "SFC_END_DATE must not be earlier than SFC_START_DATE"
                    )
                datedRoots = []
                factoryRoots = [
                    entry.path
                    for entry in os.scandir(dirPath)
                    if entry.is_dir() and entry.name.lower().endswith("_sfc")
                ]
                currentDate = startDate
                while currentDate <= endDate:
                    datePath = os.path.join(
                        f"{currentDate.year:04d}",
                        f"{currentDate.month:02d}",
                        f"{currentDate.day:02d}",
                    )
                    datedRoots.extend(
                        os.path.join(factoryRoot, datePath)
                        for factoryRoot in factoryRoots
                        if os.path.isdir(os.path.join(factoryRoot, datePath))
                    )
                    currentDate += datetime.timedelta(days=1)
                if datedRoots:
                    scanRoots = datedRoots
                    Logger.info(
                        "SFC date range %s through %s: scanning %d date partitions",
                        startDate.isoformat(), endDate.isoformat(), len(scanRoots),
                    )
                else:
                    Logger.warn(
                        "SFC_START_DATE=%s found no date partitions; "
                        "falling back to %s",
                        startDate.isoformat(), dirPath,
                    )
            except ValueError:
                Logger.warn(
                    "Ignoring invalid SFC_START_DATE=%r; expected YYYY-MM-DD",
                    startDateRaw,
                )
        try:
            from FilePathParser.FileUtility import workThroughDir
            files = []
            for scanRoot in scanRoots:
                files.extend(workThroughDir(scanRoot, append=filePattern))
        except ImportError:
            pattern = re.compile(filePattern)
            files = []
            for scanRoot in scanRoots:
                for root, _, names in os.walk(scanRoot):
                    for n in names:
                        if pattern.match(n):
                            files.append(os.path.join(root, n))

        matchedCount = len(files)
        nonEmptyFiles = []
        for filePath in files:
            try:
                if os.path.isfile(filePath) and os.path.getsize(filePath) > 0:
                    nonEmptyFiles.append(filePath)
            except OSError:
                continue
        files = nonEmptyFiles
        ignoredCount = matchedCount - len(files)
        if ignoredCount:
            Logger.info(
                "Ignored %s empty or non-regular %s source files",
                ignoredCount, self.flowType,
            )

        minMtimeRaw = ConfigManager.envStr("SFC_MIN_MTIME", "").strip()
        if minMtimeRaw:
            try:
                minMtime = datetime.datetime.fromisoformat(
                    minMtimeRaw.replace("Z", "+00:00"),
                ).timestamp()
                matchedCount = len(files)
                files = [
                    filePath for filePath in files
                    if os.path.getmtime(filePath) >= minMtime
                ]
                Logger.info(
                    "SFC_MIN_MTIME=%s retained %s/%s %s files",
                    minMtimeRaw, len(files), matchedCount, self.flowType,
                )
            except (OSError, ValueError):
                Logger.warn(
                    "Ignoring invalid SFC_MIN_MTIME=%r; expected ISO-8601 time",
                    minMtimeRaw,
                )

        files = self.filterStableSourceFiles(files)
        if not files:
            Logger.warn(
                "No stable files matched pattern %s in %s",
                filePattern, dirPath,
            )
            return []

        checkpointStore = FileCheckpointStore(self.connectionPool)
        registeredCount = checkpointStore.registerPending(self.flowType, files)
        Logger.info(
            "Checkpoint registered %s scanned %s files as pending if new",
            registeredCount, self.flowType,
        )
        pendingFiles = checkpointStore.pendingPaths(self.flowType, files)
        skippedComplete = len(files) - len(pendingFiles)
        if skippedComplete:
            Logger.info(
                "Checkpoint skipped %s completed %s files",
                skippedComplete, self.flowType,
            )
        files = pendingFiles
        if ConfigManager.envBool("SFC_REGISTER_PENDING_ONLY", False):
            Logger.info(
                "SFC_REGISTER_PENDING_ONLY enabled: %s %s files marked pending",
                len(files), self.flowType,
            )
            return []
        if not files:
            Logger.info(
                "All %s files are already complete in checkpoint store",
                self.flowType,
            )
            return []

        Logger.info("Found %s files matching %s", len(files), filePattern)

        if useOrchestrator:
            tasks = [FileTask.fromPath(self, fp) for fp in files]
            orchestrator = SfcEtlOrchestrator(
                connectionPool=self.connectionPool,
                lockMgr=self.lockMgr,
                backpressure=self.backpressure,
                maxWorkers=1 if self.sourceOrderedMerge() else maxWorkers,
            )
            return orchestrator.runTasks(
                tasks, collectReports=True, checkpointStore=checkpointStore,
            )
        else:
            files = sorted(files, key=lambda x: os.path.basename(x), reverse=True)
            reports = []
            for fp in files:
                try:
                    checkpointStore.markRunning(self.flowType, fp)
                    report = self.runFile(fp)
                    checkpointStore.markFinished(self.flowType, fp, report)
                    reports.append(report)
                except Exception as e:
                    Logger.error("runFile crashed for %s: %s", fp, e)
                    report = {
                        "filename": os.path.basename(fp),
                        "success": False, "error": str(e),
                    }
                    try:
                        checkpointStore.markFinished(self.flowType, fp, report)
                    except Exception as checkpointError:
                        Logger.error(
                            "Checkpoint update failed for %s: %s",
                            fp, checkpointError,
                        )
                    reports.append(report)
            return reports

    def _cleanupAll(self):
        try:
            self.tempMgr.cleanupAll(self.connectionPool)
        except Exception as e:
            Logger.warn("Cleanup failed: %s", e)

    def close(self):
        """Release resources. Pool injected externally is not closed here."""
        try:
            self.tempMgr.cleanupAll(self.connectionPool)
        except Exception:
            pass
        if self._ownsPool:
            try:
                self.connectionPool.close()
            except Exception:
                pass

    # ---------- Utilities for subclass use ----------

    def batchUpdateRows(
        self, tableName: str, rowsToUpdate: List[Dict],
        updateFields: List[str], idField: str = "id",
    ):
        """Batch UPDATE helper (used e.g. by Process recomputeHistory)."""
        if not rowsToUpdate:
            return 0
        tableQ = SecurityUtils.quoteIdentifier(tableName)
        setSql = ", ".join(
            f"{SecurityUtils.quoteIdentifier(f)} = %s" for f in updateFields
        )
        idQ = SecurityUtils.quoteIdentifier(idField)
        sql = f"UPDATE {tableQ} SET {setSql} WHERE {idQ} = %s"

        params = []
        for row in rowsToUpdate:
            values = [row.get(f) for f in updateFields]
            values.append(row.get(idField))
            params.append(tuple(values))

        with self.connectionPool.transaction() as (conn, cursor):
            cursor.executemany(sql, params)
            return cursor.rowcount


# ============================================================
# Section R: Lazy bridge to sfcPerformanceMonitor symbols
# ============================================================

def __getattr__(name: str):
    """
    Lazy export bridge for symbols owned by sfcPerformanceMonitor.
    Preserves the historical contract used by external callers.
    """
    if name == "PackageLoginfoNative":
        from sfcPerformanceMonitor import PackageLoginfoNative
        return PackageLoginfoNative
    if name in ("MetricsBackend", "NoopBackend", "JsonFileBackend"):
        from sfcPerformanceMonitor import (
            MetricsBackend, NoopBackend, JsonFileBackend,
        )
        return {
            "MetricsBackend": MetricsBackend,
            "NoopBackend": NoopBackend,
            "JsonFileBackend": JsonFileBackend,
        }[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# ============================================================
# Module self-check
# ============================================================

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(message)s',
    )
    Logger.info("SFCParserCommon (refactor V1.0) loaded successfully")
    Logger.info("Components:")
    Logger.info("  Exceptions: SfcEtlError, ConfigurationError, CsvReadError,")
    Logger.info("              ValidationError, DatabaseError, MergeError,")
    Logger.info("              RetryExhaustedError")
    Logger.info("  Facades: Logger, ConfigManager, SecurityUtils, PathWhitelist")
    Logger.info("  Resources: ConnectionPool, ConnectionManager (compat),")
    Logger.info("             TempResourceManager, DeadLetterQueue")
    Logger.info("  Concurrency: LockManager, RetryEngine, BackpressureController")
    Logger.info("  Data: CsvStreamReader, DateTimeCache, LRUDeduplicator,")
    Logger.info("        BatchWriter, MergeEngine, MetricsCollector, TableManager")
    Logger.info("  Pipeline: PipelineContext, GroupBuffer, ChunkExecutor,")
    Logger.info("            StreamingPipeline, SfcEtlOrchestrator")
    Logger.info("  Base: SfcEtlBase")
