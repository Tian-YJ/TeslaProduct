import asyncio
import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from fastapi import Request
from starlette.responses import JSONResponse, RedirectResponse, Response

from .config import PortalError, Settings
from .data import DataStore, PRODUCTS
from .workspace import DEVELOPMENT_PROFILES, SCOPES, Workspace, actor_id

logger = logging.getLogger("uvicorn.error")
DEVELOPMENT_SESSION_SECONDS = 3600
DEVELOPMENT_BROWSER_SECONDS = 30 * 86400
SIGNING_ALGORITHMS = frozenset({"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512"})


@dataclass(frozen=True)
class Identity:
    issuer: str
    subject: str
    name: str
    expires_at: float
    development: bool = False
    development_device: str | None = None
    development_origin: str | None = None


@dataclass(frozen=True)
class LoginAttempt:
    verifier: str
    state: str
    nonce: str
    expires_at: float


def audit(event: str, identity: Identity | None = None, product: str | None = None) -> None:
    actor = None
    if identity:
        actor = hashlib.sha256(f"{identity.issuer}\0{identity.subject}".encode()).hexdigest()
    logger.info("%s", json.dumps({"event": event, "actor": actor, "product": product}))


def _active_expiry(value) -> bool:
    try:
        expiry = datetime.fromisoformat(value)
        return expiry.tzinfo is not None and expiry.timestamp() > time.time()
    except (ValueError, TypeError):
        return False


class Authentication:
    def __init__(self, settings: Settings, data: DataStore, workspace: Workspace):
        self.settings = settings
        self.data = data
        self.workspace = workspace
        self.sessions: dict[str, Identity] = {}
        self.attempts: dict[str, LoginAttempt] = {}
        prefix = "__Host-" if settings.secure_cookie else ""
        self.session_cookie = "tesla_portal_development_session" if settings.development_mode else prefix + "tesla_portal_session"
        self.development_device_cookie = "tesla_portal_development_device"
        self.development_lock = asyncio.Lock()
        self.attempt_cookie = prefix + "tesla_portal_oidc"
        self.callback = settings.origin + "/auth/callback"
        self.provider = None
        self.development_code_generation = None
        if settings.development_mode:
            if settings.development_session_no_expiry:
                self.development_code_generation = hashlib.sha256(settings.development_code.encode()).hexdigest()
            workspace.reset_development_sessions(self.development_code_generation)

    def _remember(self, store: dict, value) -> str:
        if len(store) >= 2000:
            for key in [key for key, item in store.items() if item.expires_at <= time.time()]:
                del store[key]
            if len(store) >= 2000:
                raise PortalError(503, "Too many sign-ins. Please retry later.")
        key = secrets.token_hex(32)
        store[key] = value
        return key

    def _set_cookie(self, response: Response, name: str, value: str, duration: int | None) -> None:
        response.set_cookie(
            name, value, max_age=duration, path="/", secure=self.settings.secure_cookie,
            httponly=True, samesite="lax",
        )

    async def _new_session(self, request: Request, identity: Identity, duration: int, response: Response) -> None:
        if not identity.development:
            await asyncio.to_thread(self.workspace.register, identity.issuer, identity.subject, identity.name)
        self.sessions.pop(request.cookies.get(self.session_cookie), None)
        key = self._remember(self.sessions, identity)
        self._set_cookie(response, self.session_cookie, key, duration)

    async def _oidc(self):
        if not self.provider:
            from authlib.integrations.starlette_client import OAuth

            issuer = urlsplit(self.settings.oidc_issuer)
            if issuer.scheme != "https" or not issuer.hostname or issuer.username or issuer.query or issuer.fragment:
                raise ValueError("The OIDC issuer must use HTTPS.")
            method = self.settings.oidc_token_auth_method or (
                "client_secret_basic" if self.settings.oidc_client_secret else "none"
            )
            if method not in {"client_secret_basic", "client_secret_post", "none"}:
                raise ValueError("Unsupported OIDC token endpoint authentication method.")
            oauth = OAuth()
            provider = oauth.register(
                "enterprise",
                client_id=self.settings.oidc_client_id,
                client_secret=self.settings.oidc_client_secret or None,
                server_metadata_url=self.settings.oidc_issuer.rstrip("/") + "/.well-known/openid-configuration",
                client_kwargs={
                    "scope": "openid profile", "code_challenge_method": "S256",
                    "token_endpoint_auth_method": method, "timeout": 15,
                },
            )
            metadata = await provider.load_server_metadata()
            if metadata.get("issuer") != self.settings.oidc_issuer:
                raise ValueError("The discovered issuer does not match the configured issuer.")
            for field in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
                endpoint = urlsplit(metadata.get(field) or "")
                if endpoint.scheme != "https" or not endpoint.hostname or endpoint.username or endpoint.fragment:
                    raise ValueError("OIDC metadata contains an invalid endpoint.")
            algorithms = SIGNING_ALGORITHMS.intersection(metadata.get("id_token_signing_alg_values_supported") or ["RS256"])
            if not algorithms:
                raise ValueError("The provider lacks a supported asymmetric signing algorithm.")
            metadata["id_token_signing_alg_values_supported"] = sorted(algorithms)
            self.provider = provider
        return self.provider

    async def start_login(self, request: Request) -> RedirectResponse:
        if not self.settings.sso_configured:
            return RedirectResponse("/?auth=unavailable", status_code=303)
        try:
            provider = await self._oidc()
            attempt = LoginAttempt(
                verifier=secrets.token_urlsafe(48), state=secrets.token_urlsafe(32),
                nonce=secrets.token_urlsafe(32), expires_at=time.time() + 300,
            )
            redirect = await provider.create_authorization_url(
                redirect_uri=self.callback, state=attempt.state, nonce=attempt.nonce, code_verifier=attempt.verifier,
            )
        except Exception:
            audit("sso_discovery_failed")
            return RedirectResponse("/?auth=failed", status_code=303)
        self.attempts.pop(request.cookies.get(self.attempt_cookie), None)
        cookie = self._remember(self.attempts, attempt)
        response = RedirectResponse(redirect["url"], status_code=303)
        self._set_cookie(response, self.attempt_cookie, cookie, 300)
        return response

    async def finish_login(self, request: Request) -> RedirectResponse:
        if not self.settings.sso_configured:
            return RedirectResponse("/?auth=unavailable", status_code=303)
        attempt = self.attempts.pop(request.cookies.get(self.attempt_cookie), None)
        if not attempt or attempt.expires_at <= time.time():
            response = RedirectResponse("/?auth=expired", status_code=303)
        else:
            try:
                state = request.query_params.getlist("state")
                codes = request.query_params.getlist("code")
                if (len(state) != 1 or len(codes) != 1 or not codes[0] or request.query_params.get("error")
                        or not hmac.compare_digest(state[0].encode(), attempt.state.encode())):
                    raise ValueError("Invalid authorization response.")
                provider = await self._oidc()
                token = await provider.fetch_access_token(
                    code=codes[0], redirect_uri=self.callback, code_verifier=attempt.verifier,
                )
                claims = await provider.parse_id_token(token, nonce=attempt.nonce, leeway=30)
                if not claims or not claims.get("sub") or claims.get("iss") != self.settings.oidc_issuer:
                    raise ValueError("Required identity claims are missing.")
                duration = min(14400, int(claims["exp"] - time.time()))
                if duration <= 0:
                    raise ValueError("Session expired.")
                identity = Identity(
                    issuer=claims["iss"], subject=claims["sub"],
                    name=str(claims.get("name") or "Enterprise account"), expires_at=time.time() + duration,
                )
                response = RedirectResponse("/", status_code=303)
                await self._new_session(request, identity, duration, response)
                audit("sso_authenticated", identity)
            except Exception:
                audit("sso_callback_failed")
                response = RedirectResponse("/?auth=failed", status_code=303)
        self._set_cookie(response, self.attempt_cookie, "", 0)
        return response

    def is_local_development_entry(self, request: Request) -> bool:
        host = request.headers.get("host", "").lower()
        return bool(
            self.settings.development_mode and request.client and request.client.host == "127.0.0.1"
            and host in {f"127.0.0.1:{self.settings.port}", f"localhost:{self.settings.port}"}
        )

    def _development_origin(self, request: Request) -> str | None:
        host = request.headers.get("host", "").lower()
        if self.is_local_development_entry(request):
            return f"http://{host}"
        if not self.settings.development_mode or not self.settings.listen_lan or not request.client:
            return None
        if host == f"{self.settings.server_ip}:{self.settings.port}":
            return self.settings.server_ip_origin
        public = urlsplit(self.settings.public_origin)
        if (
            public.scheme == "http" and host == public.netloc.lower()
            and self.settings.development_proxy_ip and request.client.host == self.settings.development_proxy_ip
        ):
            return self.settings.public_origin
        return None

    def _require_development(self, request: Request) -> None:
        if not self.settings.development_mode:
            raise PortalError(404, "Page not found.")
        if not self.same_origin(request):
            raise PortalError(403, "Use a configured development sign-in address.")

    def _development_device_hash(self, request: Request) -> str | None:
        token = request.cookies.get(self.development_device_cookie)
        return hashlib.sha256(token.encode()).hexdigest() if token else None

    def _set_development_device(self, response: Response, token: str, duration: int) -> None:
        response.set_cookie(
            self.development_device_cookie, token, max_age=duration, path="/auth",
            httponly=True, samesite="strict",
        )

    def _invalidate_development_device(self, token_hash: str | None) -> None:
        if token_hash:
            for key in [key for key, identity in self.sessions.items() if identity.development_device == token_hash]:
                del self.sessions[key]

    def _development_session_hash(self, request: Request) -> str | None:
        token = request.cookies.get(self.session_cookie)
        return hashlib.sha256(token.encode()).hexdigest() if token and re.fullmatch(r"[0-9a-f]{64}", token) else None

    @staticmethod
    def _development_identity(
        profile: str, origin: str, expires_at: float, device_hash: str | None = None,
    ) -> Identity:
        return Identity(
            "urn:teslaproduct:development", "dev-" + profile, DEVELOPMENT_PROFILES[profile],
            expires_at, development=True, development_device=device_hash, development_origin=origin,
        )

    async def _development_session(self, request: Request, response: Response, profile: str, token_hash: str | None) -> None:
        origin = self._development_origin(request)
        if origin is None:
            raise PortalError(403, "Use a configured development sign-in address.")
        if self.development_code_generation:
            key = secrets.token_hex(32)
            await asyncio.to_thread(
                self.workspace.save_development_session, hashlib.sha256(key.encode()).hexdigest(),
                profile, origin, self.development_code_generation, token_hash, self._development_session_hash(request),
            )
            self._set_cookie(response, self.session_cookie, key, None)
            identity = self._development_identity(profile, origin, float("inf"), token_hash)
        else:
            identity = self._development_identity(profile, origin, time.time() + DEVELOPMENT_SESSION_SECONDS, token_hash)
            await self._new_session(request, identity, DEVELOPMENT_SESSION_SECONDS, response)
        audit("development_login", identity)

    async def development_login(self, request: Request) -> RedirectResponse:
        self._require_development(request)
        local = self.is_local_development_entry(request)
        if request.headers.get("content-type", "").split(";")[0] != "application/x-www-form-urlencoded":
            raise PortalError(415, "Submit the development sign-in form.")
        payload = bytearray()
        async for chunk in request.stream():
            if len(payload) + len(chunk) > 512:
                raise PortalError(413, "The sign-in request is too large.")
            payload.extend(chunk)
        try:
            fields = parse_qs(payload.decode("utf-8", errors="replace"), max_num_fields=16)
        except ValueError:
            raise PortalError(400, "Invalid sign-in form.") from None
        presented = fields.get("code", [""])[0]
        if not hmac.compare_digest(presented.encode(), self.settings.development_code.encode()):
            audit("development_login_denied")
            return RedirectResponse("/?auth=dev-invalid", status_code=303)
        profile = fields.get("profile", ["analyst"])[0]
        if profile not in DEVELOPMENT_PROFILES:
            raise PortalError(400, "Choose a valid development profile.")
        if not local and profile != "analyst":
            raise PortalError(403, "This development address supports the Product analyst profile only.")
        response = RedirectResponse("/", status_code=303)
        previous_hash = self._development_device_hash(request) if local else None
        token_hash = None
        async with self.development_lock:
            if local and fields.get("remember") == ["yes"]:
                token = secrets.token_urlsafe(32)
                token_hash = hashlib.sha256(token.encode()).hexdigest()
                await asyncio.to_thread(
                    self.workspace.remember_development_device,
                    token_hash, profile, int(time.time()) + DEVELOPMENT_BROWSER_SECONDS, previous_hash,
                )
                self._set_development_device(response, token, DEVELOPMENT_BROWSER_SECONDS)
            elif previous_hash:
                await asyncio.to_thread(self.workspace.forget_development_device, previous_hash)
                self._set_development_device(response, "", 0)
            self._invalidate_development_device(previous_hash)
            await self._development_session(request, response, profile, token_hash)
        return response

    async def restore_development_login(self, request: Request) -> JSONResponse:
        self._require_development(request)
        if not self.is_local_development_entry(request):
            return JSONResponse({"restored": False})
        if self.settings.skip_login:
            response = JSONResponse({"restored": True})
            if not self.identity(request):
                await self._development_session(request, response, "analyst", None)
            return response
        token_hash = self._development_device_hash(request)
        if not token_hash:
            return JSONResponse({"restored": False})
        async with self.development_lock:
            profile = await asyncio.to_thread(self.workspace.development_profile, token_hash)
            if profile not in DEVELOPMENT_PROFILES:
                response = JSONResponse({"restored": False})
                self._set_development_device(response, "", 0)
                return response
            response = JSONResponse({"restored": True})
            if not self.identity(request):
                await self._development_session(request, response, profile, token_hash)
            return response

    def identity(self, request: Request) -> Identity | None:
        if self.development_code_generation:
            token_hash = self._development_session_hash(request)
            origin = self._development_origin(request)
            if not token_hash or not origin:
                return None
            profile = self.workspace.development_session_profile(token_hash, origin, self.development_code_generation)
            if profile in DEVELOPMENT_PROFILES:
                return self._development_identity(profile, origin, float("inf"))
            return None
        key = request.cookies.get(self.session_cookie)
        identity = self.sessions.get(key)
        if identity and identity.expires_at <= time.time():
            self.sessions.pop(key, None)
            return None
        if identity and identity.development:
            origin = self._development_origin(request)
            if not origin or identity.development_origin != origin:
                return None
        return identity

    def same_origin(self, request: Request) -> bool:
        origin = self._development_origin(request) if self.settings.development_mode else self.settings.origin
        return bool(origin and request.headers.get("origin") == origin)

    async def logout(self, request: Request) -> RedirectResponse:
        if not self.same_origin(request):
            raise PortalError(403, "The sign-out origin does not match.")
        identity = self.identity(request)
        local = self.is_local_development_entry(request)
        destination = "/?auth=manual" if local and self.settings.skip_login else "/"
        response = RedirectResponse(destination, status_code=303)
        if self.settings.development_mode:
            token_hash = self._development_device_hash(request) if local else None
            async with self.development_lock:
                if token_hash:
                    await asyncio.to_thread(self.workspace.forget_development_device, token_hash)
                    self._invalidate_development_device(token_hash)
                if self.development_code_generation and identity:
                    await asyncio.to_thread(
                        self.workspace.forget_development_session, self._development_session_hash(request),
                        identity.development_origin,
                    )
                self.sessions.pop(request.cookies.get(self.session_cookie), None)
            self._set_development_device(response, "", 0)
        else:
            self.sessions.pop(request.cookies.get(self.session_cookie), None)
        audit("signed_out", identity)
        self._set_cookie(response, self.session_cookie, "", 0)
        return response

    def _grant(self, product: str, permissions: list[str]) -> dict:
        return {"product": product, "permissions": permissions, **self.data.time_settings(product)}

    def can_preview_product_catalog(self, identity: Identity | None) -> bool:
        return bool(
            identity and identity.development and self.settings.development_mode
            and identity.subject == "dev-analyst"
        )

    async def protected_rules(self) -> list[dict]:
        if not self.settings.grants_file:
            return []
        try:
            raw = await asyncio.to_thread(Path(self.settings.grants_file).read_text, encoding="utf-8")
        except FileNotFoundError:
            return []
        return json.loads(raw)

    async def grants(self, identity: Identity | None, *, rules=None, managed=None) -> dict:
        if not identity:
            return {"role": None, "products": [], "canManage": False, "reviewProducts": [], "canViewOperations": False}
        if managed is None:
            managed = await asyncio.to_thread(
                self.workspace.managed_grants, actor_id(identity.issuer, identity.subject),
            )

        role = None
        can_manage = False
        can_view_operations = False
        review_products = []
        inherited = {}
        if identity.development and self.settings.development_mode:
            profile = identity.subject.removeprefix("dev-")
            role = DEVELOPMENT_PROFILES.get(profile)
            can_manage = profile == "admin"
            review_products = {"approver-g520": ["G520"], "approver-g548": ["G548"]}.get(profile, [])
            can_view_operations = profile in {"technical", "operations"}
            if profile in {"analyst", "analyst-pair"}:
                inherited = {product: list(SCOPES) for product in PRODUCTS}
            elif profile == "analyst-g548":
                inherited = {"G548": list(SCOPES)}
        else:
            if rules is None:
                rules = await self.protected_rules()
            active = [
                rule for rule in rules if rule.get("issuer") == identity.issuer
                and rule.get("subject") == identity.subject and _active_expiry(rule.get("expiresAt"))
            ]
            role = active[0].get("role") if active else None
            can_manage = any(rule.get("platformAdmin") is True for rule in active)
            can_view_operations = any(rule.get("operationsView") is True for rule in active)
            review_products = [product for product in PRODUCTS if any(
                product in (rule.get("reviewProducts") or []) for rule in active
            )]
            inherited = {
                product: [scope for scope in SCOPES if any(
                    scope in (rule.get("products") or {}).get(product, []) for rule in active
                )] for product in PRODUCTS
            }

        grants = []
        for product in PRODUCTS:
            base = inherited.get(product, [])
            stored = [grant for grant in managed if grant["product"] == product]
            permissions = [scope for scope in SCOPES if scope in base or any(scope in grant["operations"] for grant in stored)]
            if "view" in permissions:
                grant = self._grant(product, permissions)
                grant["sources"] = (["Enterprise or development assignment"] if base else []) + [row["source"] for row in stored]
                grant["inheritedOperations"] = base
                grants.append(grant)
        return {
            "role": role, "products": grants, "canManage": can_manage,
            "reviewProducts": review_products, "canViewOperations": can_view_operations,
        }

    def weekly_products(self, identity, grants, available):
        if self.can_preview_product_catalog(identity):
            return sorted(available)
        return sorted(grant["product"] for grant in grants["products"] if grant["product"] in available)

    async def require(self, request: Request, product: str, action: str) -> tuple[Identity, dict]:
        identity = self.identity(request)
        if not identity:
            raise PortalError(401, "Sign in with your enterprise account.")
        grants = await self.grants(identity)
        for grant in grants["products"]:
            if grant["product"] == product and action in grant["permissions"]:
                return identity, grant
        audit("product_access_denied", identity, product)
        raise PortalError(403, "You do not have access to this product or operation.")
