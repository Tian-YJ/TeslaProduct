from dataclasses import dataclass
from ipaddress import IPv4Address
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo
import json
import os
import re
import secrets

from dotenv import load_dotenv

BACKEND = Path(__file__).resolve().parents[1]
FRONTEND = BACKEND.parent / "Front-End"
DEVELOPMENT_ORIGIN = "http://127.0.0.1:18144"
DEFAULT_PUBLIC_ORIGIN = "http://tesla-product.nvidia.com"
DEFAULT_SERVER_IP = "10.22.24.122"
LIVE_DATA_CONFIG = Path("/data/Database/.mleEtl/clickhouse.json")


class PortalError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class Settings:
    origin: str
    port: int
    enterprise_zone: str
    factory_zones: dict[str, str]
    clickhouse_url: str
    clickhouse_user: str
    clickhouse_password: str
    clickhouse_config_file: str
    oidc_issuer: str
    oidc_client_id: str
    oidc_client_secret: str
    oidc_token_auth_method: str
    grants_file: str
    development_code: str = ""
    workspace_path: str = ""
    public_origin: str = DEFAULT_PUBLIC_ORIGIN
    server_ip: str = DEFAULT_SERVER_IP
    skip_login: bool = False
    listen_lan: bool = False
    development_proxy_ip: str = ""
    development_code_is_fixed: bool = False
    development_session_no_expiry: bool = False
    weekly_snapshot: str = ""
    daily_distribution_snapshot: str = ""
    weekly_distribution_snapshot: str = ""
    yield_snapshot: str = ""
    weekly_refresh_snapshot: str = ""
    weekly_databricks_snapshot: str = ""
    daily_redis_url: str = ""
    databricks_host: str = ""
    databricks_warehouse_id: str = ""
    databricks_client_id: str = ""
    databricks_client_secret: str = ""
    databricks_backup_spool: str = ""
    business_data_source: str = "snapshot"
    g548_product_schema: bool = False

    @property
    def server_ip_origin(self) -> str:
        return f"http://{self.server_ip}:{self.port}"

    @property
    def development_mode(self) -> bool:
        return bool(self.development_code and self.origin == f"http://127.0.0.1:{self.port}")

    @property
    def secure_cookie(self) -> bool:
        return self.origin.startswith("https://")

    @property
    def sso_configured(self) -> bool:
        return bool(not self.development_mode and self.oidc_issuer and self.oidc_client_id)


def load_settings(
    *, development: bool = False, live_data: bool = False, skip_login: bool = False,
    listen_lan: bool = False, env_file: Path | None = None,
) -> Settings:
    if (skip_login or listen_lan) and not development:
        raise ValueError("Local test options require development mode.")
    if env_file is not None and not env_file.is_file():
        raise ValueError("The selected environment file does not exist.")
    load_dotenv(env_file if env_file is not None else BACKEND / ".env", override=False)
    if development and any(os.getenv(key) == "production" for key in ("APP_ENV", "NODE_ENV")):
        raise ValueError("Development sign-in is disabled in production.")
    port = 18144 if development else int(os.getenv("PORT", "18142"))
    origin = DEVELOPMENT_ORIGIN if development else os.getenv("APP_ORIGIN", f"http://127.0.0.1:{port}").rstrip("/")
    parsed = urlsplit(origin)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username
            or parsed.path or parsed.query or parsed.fragment):
        raise ValueError("APP_ORIGIN must be an HTTP or HTTPS origin.")
    if parsed.scheme == "http" and parsed.hostname not in ("127.0.0.1", "localhost"):
        raise ValueError("Non-local application origins require HTTPS.")

    public_origin = (os.getenv("PORTAL_PUBLIC_ORIGIN") or DEFAULT_PUBLIC_ORIGIN).rstrip("/")
    public = urlsplit(public_origin)
    if (
        public.scheme not in ("http", "https") or not public.hostname or public.username is not None
        or public.path or public.query or public.fragment or any(char.isspace() for char in public_origin)
    ):
        raise ValueError("PORTAL_PUBLIC_ORIGIN must be an HTTP or HTTPS origin.")

    address = IPv4Address(os.getenv("PORTAL_SERVER_IP") or DEFAULT_SERVER_IP)
    if listen_lan and (address.is_loopback or address.is_unspecified or address.is_multicast):
        raise ValueError("PORTAL_SERVER_IP must select a specific LAN address.")
    proxy = os.getenv("PORTAL_DEVELOPMENT_PROXY_IP", "127.0.0.1")
    development_proxy_ip = str(IPv4Address(proxy)) if proxy else ""
    enterprise_zone = os.getenv("ENTERPRISE_TIME_ZONE") or "Asia/Shanghai"
    factory_zones = json.loads(os.getenv("FACTORY_TIME_ZONES") or "{}")
    if not isinstance(factory_zones, dict) or not all(isinstance(zone, str) for zone in factory_zones.values()):
        raise ValueError("FACTORY_TIME_ZONES must map facility codes to IANA time zone names.")
    for zone in (enterprise_zone, *factory_zones.values()):
        ZoneInfo(zone)

    config_file = os.getenv("CLICKHOUSE_CONFIG_FILE", "")
    clickhouse_user = os.getenv("CLICKHOUSE_USER", "")
    if live_data and not config_file and not clickhouse_user:
        if not LIVE_DATA_CONFIG.is_file():
            raise FileNotFoundError("The protected ClickHouse configuration is unavailable.")
        config_file = str(LIVE_DATA_CONFIG)

    fixed_code = os.getenv("PORTAL_DEV_ACCESS_CODE", "") if development else ""
    if fixed_code and not re.fullmatch(r"[0-9a-f]{36}", fixed_code):
        raise ValueError("PORTAL_DEV_ACCESS_CODE must be 36 lowercase hexadecimal characters.")
    no_expiry = development and os.getenv("PORTAL_DEV_SESSION_NO_EXPIRY", "").lower() == "true"

    business_data_source = os.getenv("PORTAL_BUSINESS_DATA_SOURCE", "snapshot")
    if business_data_source not in {"snapshot", "postgresql"}:
        raise ValueError("PORTAL_BUSINESS_DATA_SOURCE must be snapshot or postgresql.")
    weekly_databricks_file = Path.home() / "DatabricksResults" / "G548_Weekly_Databricks.json"

    return Settings(
        business_data_source=business_data_source,
        g548_product_schema=os.getenv("PORTAL_G548_PRODUCT_SCHEMA", "").lower() == "true",
        origin=origin, port=port, enterprise_zone=enterprise_zone, factory_zones=factory_zones,
        clickhouse_url=os.getenv("CLICKHOUSE_URL", ""), clickhouse_user=clickhouse_user,
        clickhouse_password=os.getenv("CLICKHOUSE_PASSWORD", ""), clickhouse_config_file=config_file,
        oidc_issuer=os.getenv("OIDC_ISSUER", ""), oidc_client_id=os.getenv("OIDC_CLIENT_ID", ""),
        oidc_client_secret=os.getenv("OIDC_CLIENT_SECRET", ""),
        oidc_token_auth_method=os.getenv("OIDC_TOKEN_AUTH_METHOD", ""),
        grants_file=os.getenv("PILOT_GRANTS_FILE", ""),
        development_code=(fixed_code or secrets.token_hex(18)) if development else "",
        development_code_is_fixed=bool(fixed_code), development_session_no_expiry=no_expiry,
        workspace_path=os.getenv("PORTAL_DEVELOPMENT_DB_PATH" if development else "PORTAL_DB_PATH", ""),
        weekly_snapshot=os.getenv("PORTAL_WEEKLY_SNAPSHOT", str(
            Path.home() / "DatabricksResults" / "AllProducts_MLE_Zip_Daily_20261130_20261207.zip"
        ) if development else ""),
        daily_distribution_snapshot=os.getenv("PORTAL_DAILY_DISTRIBUTION_SNAPSHOT", str(
            Path.home() / "DatabricksResults" / "G548_Daily_Test_Distributions.json"
        ) if development else ""),
        weekly_distribution_snapshot=os.getenv("PORTAL_WEEKLY_DISTRIBUTION_SNAPSHOT", str(
            Path.home() / "DatabricksResults" / "G548_Weekly_Test_Distributions.json"
        ) if development else ""),
        yield_snapshot=os.getenv("PORTAL_G548_YIELD_SNAPSHOT", str(
            Path.home() / "DatabricksResults" / "G548_Yield.json"
        ) if development else ""),
        weekly_refresh_snapshot=os.getenv("PORTAL_G548_HOURLY_SNAPSHOT", str(
            Path.home() / "DatabricksResults" / "G548_Hourly_Weekly.json"
        ) if development else ""),
        weekly_databricks_snapshot=os.getenv("PORTAL_G548_WEEKLY_DATABRICKS_SNAPSHOT", str(weekly_databricks_file)
            if development and weekly_databricks_file.is_file() else ""),
        daily_redis_url=os.getenv("PORTAL_DAILY_REDIS_URL", "redis://127.0.0.1:6379/0" if development else ""),
        databricks_host=os.getenv("PORTAL_DATABRICKS_HOST", ""),
        databricks_warehouse_id=os.getenv("PORTAL_DATABRICKS_WAREHOUSE_ID", ""),
        databricks_client_id=os.getenv("PORTAL_DATABRICKS_CLIENT_ID", ""),
        databricks_client_secret=os.getenv("PORTAL_DATABRICKS_CLIENT_SECRET", ""),
        databricks_backup_spool=os.getenv("PORTAL_DATABRICKS_BACKUP_SPOOL",
            "/data/Database/TeslaProductPostgreSQL/spool"
            if Path("/data/Database/TeslaProductPostgreSQL/spool").is_dir() else ""),
        public_origin=public_origin,
        server_ip=str(address), skip_login=skip_login, listen_lan=listen_lan,
        development_proxy_ip=development_proxy_ip,
    )
