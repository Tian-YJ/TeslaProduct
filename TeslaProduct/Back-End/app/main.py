import asyncio
import logging
from pathlib import Path
import re
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from starlette.exceptions import HTTPException
from starlette.responses import FileResponse, JSONResponse

from .auth import Authentication, audit
from .config import BACKEND, FRONTEND, PortalError, Settings, load_settings
from .databricks_backup import read_snapshot
from .g548_daily import G548TestDistributions
from .g548_failure_analysis import failure_analysis
from .data import PAGE_SIZE, UID, DataStore
from .weekly import WeeklySnapshot
from .workspace import DEVELOPMENT_PROFILES, Workspace, actor_id
from .workspace_api import router as workspace_router

logger = logging.getLogger("uvicorn.error")
PRODUCT_CODE = re.compile(r"G[0-9]+")


def page_offset(raw: str) -> int:
    if re.fullmatch(r"[0-9]{1,7}", raw or "0"):
        offset = int(raw or "0")
        if 0 <= offset <= 1_000_000 and offset % PAGE_SIZE == 0:
            return offset
    raise PortalError(400, "Invalid page offset.")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
            app.state.data = DataStore(settings, client)
            app.state.g548_test_distributions = G548TestDistributions(settings, client)
            filename = "development.sqlite3" if settings.development_mode else "workspace.sqlite3"
            path = Path(settings.workspace_path) if settings.workspace_path else BACKEND / ".portal-state" / filename
            app.state.workspace = await asyncio.to_thread(Workspace, path, development=settings.development_mode)
            app.state.auth = Authentication(settings, app.state.data, app.state.workspace)
            try:
                if settings.business_data_source == "postgresql":
                    archive = await asyncio.to_thread(read_snapshot, "workspace")
                    app.state.weekly = await asyncio.to_thread(WeeklySnapshot, archive)
                    if not app.state.weekly.daily:
                        raise RuntimeError("The PostgreSQL Workspace snapshot contains no report data.")
                else:
                    app.state.weekly = await asyncio.to_thread(WeeklySnapshot, settings.weekly_snapshot)
                logger.info("Business data source: %s", settings.business_data_source)
                if app.state.g548_test_distributions.product_schema:
                    logger.info("G548 business data schema: g548")
                yield
            finally:
                await app.state.g548_test_distributions.aclose()

    app = FastAPI(
        title="TeslaProduct Industrial Analytics", lifespan=lifespan,
        docs_url=None, redoc_url=None, openapi_url="/openapi.json" if settings.development_mode else None,
    )

    app.include_router(workspace_router)

    @app.middleware("http")
    async def browser_headers(request: Request, call_next):
        try:
            response = await call_next(request)
        except Exception as error:
            logger.error("Request failed: %s", type(error).__name__)
            response = JSONResponse({"error": "The requested service is temporarily unavailable."}, status_code=503)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        # Browser form submissions need their same-origin Origin header for CSRF checks.
        # Keep the OIDC callback's authorization code out of all referrers.
        response.headers["Referrer-Policy"] = "no-referrer" if request.url.path == "/auth/callback" else "same-origin"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
            "frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
        )
        return response

    @app.exception_handler(PortalError)
    async def portal_error(_request: Request, error: PortalError):
        return JSONResponse({"error": str(error)}, status_code=error.status)

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, error: HTTPException):
        return JSONResponse({"error": error.detail}, status_code=error.status_code, headers=error.headers)

    @app.get("/auth/login")
    async def login(request: Request):
        return await app.state.auth.start_login(request)

    @app.get("/auth/callback")
    async def callback(request: Request):
        return await app.state.auth.finish_login(request)

    @app.post("/auth/development")
    async def development(request: Request):
        return await app.state.auth.development_login(request)

    @app.post("/auth/development/restore")
    async def restore_development(request: Request):
        return await app.state.auth.restore_development_login(request)

    @app.post("/auth/logout")
    async def logout(request: Request):
        return await app.state.auth.logout(request)

    @app.get("/api/session")
    async def session(request: Request):
        auth = app.state.auth
        identity = auth.identity(request)
        grants = await auth.grants(identity)
        result = {
            "authenticated": bool(identity), "ssoConfigured": settings.sso_configured,
            "developmentMode": settings.development_mode,
            "developmentSkipLogin": auth.is_local_development_entry(request) and settings.skip_login,
            "developmentLocalEntry": auth.is_local_development_entry(request),
            "developmentLanEnabled": settings.development_mode and settings.listen_lan,
            "publicOrigin": settings.public_origin,
            "serverIpOrigin": settings.server_ip_origin,
            "showProductCatalogPreview": auth.can_preview_product_catalog(identity),
            "weeklyProducts": auth.weekly_products(identity, grants, app.state.weekly.products),
            "developmentProfiles": DEVELOPMENT_PROFILES if auth.is_local_development_entry(request) else {},
            **grants,
        }
        if identity:
            result["displayName"] = identity.name
            result["userId"] = actor_id(identity.issuer, identity.subject)
        return result

    @app.get("/api/products/{product}/daily")
    async def daily(request: Request, product: str, date: str = "", basis: str = "enterprise"):
        await app.state.auth.require(request, product, "view")
        return await app.state.data.daily(product, day=date, basis=basis)

    @app.get("/api/products/G548/daily/test-distributions")
    async def daily_test_distributions(request: Request, date: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_day(actor_id(identity.issuer, identity.subject), date)

    @app.get("/api/products/G548/weekly/refresh-status")
    async def weekly_refresh_status(request: Request, week: str = ""):
        await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.weekly_refresh_status(week)

    @app.get("/api/products/G548/weekly/test-distributions")
    async def weekly_test_distributions(request: Request, week: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_week(actor_id(identity.issuer, identity.subject), week)

    @app.get("/api/products/G548/weekly/nvlink-cross-site")
    async def weekly_nvlink_cross_site(request: Request, week: str = ""):
        await app.state.auth.require(request, "G548", "view")
        return await asyncio.to_thread(app.state.g548_test_distributions.for_weekly_nvlink_cross_site, week)

    @app.get("/api/products/G548/weekly/nvlink-lane-ber")
    async def weekly_nvlink_lane_ber(request: Request, week: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_weekly_nvlink_lane(
            actor_id(identity.issuer, identity.subject), week
        )

    @app.get("/api/products/G548/weekly/thermal")
    async def weekly_thermal(request: Request, week: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_weekly_thermal(
            actor_id(identity.issuer, identity.subject), week
        )

    @app.get("/api/products/G548/weekly/yield-trend")
    async def weekly_yield_trend(request: Request, week: str = "", station: str = "FCT", platform: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_weekly_yield_trend(
            actor_id(identity.issuer, identity.subject), week, station, platform
        )

    @app.get("/api/products/G548/weekly/yield")
    async def weekly_yield(request: Request, week: str = "", platform: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_weekly_yield(
            actor_id(identity.issuer, identity.subject), week, platform
        )

    @app.get("/api/products/G548/weekly/failure-analysis")
    async def weekly_failure_analysis(
        request: Request, week: str = "", source: str = "test", stage: str = "final",
        facility: str = "", station: str = "", program: str = "", test_case: str = "",
        search: str = "", test_linked: bool = False, page: int = 1,
        group_by: str = "test", focus: str = "", focus_facility: str = "",
        compare_by: str = "facility", focus_station: str = "",
    ):
        _, grant = await app.state.auth.require(request, "G548", "view")
        distributions = app.state.g548_test_distributions
        end = distributions._week_end(week)
        snapshot = await asyncio.to_thread(distributions.databricks_weekly_batch)
        return await asyncio.to_thread(
            failure_analysis, end, source, stage, facility, station, program, test_case, search, test_linked, page,
            group_by, focus, focus_facility, "drill" in grant["permissions"],
            compare_by=compare_by, focus_station=focus_station,
            source_snapshot=snapshot["failureAnalysis"] if snapshot is not None else None,
        )

    @app.get("/api/products/G548/monthly/nvlink-failure-log")
    async def monthly_nvlink_failure_log(request: Request, month: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_month(actor_id(identity.issuer, identity.subject), month)

    @app.get("/api/products/G548/quarterly/nvlink-failure-log")
    async def quarterly_nvlink_failure_log(request: Request, quarter: str = ""):
        identity, _ = await app.state.auth.require(request, "G548", "view")
        return await app.state.g548_test_distributions.for_quarter(actor_id(identity.issuer, identity.subject), quarter)

    @app.get("/api/products/{product}/runs")
    async def runs(
        request: Request, product: str, date: str = "", basis: str = "enterprise", facility: str = "", offset: str = "0",
        sku: str = "", station: str = "", serial: str = "",
    ):
        await app.state.auth.require(request, product, "drill")
        if any(len(value) > 100 for value in (sku, station, serial)):
            raise PortalError(400, "Keep production filters to 100 characters or fewer.")
        rows = await app.state.data.runs(product, day=date, basis=basis, facility=facility, offset=page_offset(offset),
                                        sku=sku, station=station, serial=serial)
        return {"rows": rows[:PAGE_SIZE], "hasMore": len(rows) > PAGE_SIZE}

    @app.get("/api/products/{product}/runs/{run_uid}")
    async def run(request: Request, product: str, run_uid: str, offset: str = "0", test_uid: str = ""):
        identity, grant = await app.state.auth.require(request, product, "drill")
        show_source = "source" in grant["permissions"]
        result = await app.state.data.run(
            product, run_uid, show_source=show_source, offset=0 if test_uid else page_offset(offset), test_uid=test_uid,
        )
        if show_source:
            audit("source_reference_viewed", identity, product)
        return result

    @app.get("/assets/{name}", include_in_schema=False)
    async def asset(name: str):
        types = {"app.js": "text/javascript", "app.css": "text/css"}
        if name not in types:
            raise PortalError(404, "Page not found.")
        file = FRONTEND / "dist" / name
        if not file.is_file():
            raise PortalError(503, "Build the Front-End before starting the pilot.")
        return FileResponse(file, media_type=types[name])

    @app.get("/", include_in_schema=False)
    @app.get("/workspace/{workspace_path:path}", include_in_schema=False)
    @app.get("/products", include_in_schema=False)
    @app.get("/products/{product}", include_in_schema=False)
    @app.get("/products/{product}/runs/{run_uid}", include_in_schema=False)
    async def portal(product: str | None = None, run_uid: str | None = None, workspace_path: str | None = None):
        if (product and not PRODUCT_CODE.fullmatch(product)) or (run_uid and not UID.fullmatch(run_uid)):
            raise PortalError(404, "Page not found.")
        page = FRONTEND / "index.html"
        if not page.is_file():
            raise PortalError(503, "Build the Front-End before starting the pilot.")
        return FileResponse(page, media_type="text/html")

    return app
