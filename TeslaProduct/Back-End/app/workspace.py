
import hashlib
import json
import re
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from .config import PortalError
from .data import PRODUCTS

SCOPES = ("view", "drill", "source")
ROLES = {"viewer": ("view",), "analyst": ("view", "drill"), "evidence": SCOPES}
APP_DEFAULTS = {
    "production": {"title": "Production dashboard", "visible": True},
    "evidence": {"title": "Run and test evidence", "visible": True},
}
DEVELOPMENT_PROFILES = {
    "analyst": "All products analyst",
    "analyst-g548": "G548 analyst",
    "analyst-pair": "G520 and G548 analyst",
    "technical": "Technical support",
    "operations": "Operations",
    "applicant": "Development applicant",
    "admin": "Development administrator",
    "approver-g520": "G520 development approver",
    "approver-g548": "G548 development approver",
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS people (id TEXT PRIMARY KEY, issuer TEXT NOT NULL, subject TEXT NOT NULL, name TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS requests (
    id TEXT PRIMARY KEY, applicant TEXT NOT NULL REFERENCES people(id), reason TEXT NOT NULL,
    expiry TEXT NOT NULL, created TEXT NOT NULL, draft INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS request_items (
    request_id TEXT REFERENCES requests(id), product TEXT NOT NULL, operations TEXT NOT NULL,
    status TEXT NOT NULL, reviewer TEXT REFERENCES people(id), decision TEXT, decided TEXT,
    PRIMARY KEY (request_id, product)
);
CREATE TABLE IF NOT EXISTS grants (
    id INTEGER PRIMARY KEY, user_id TEXT NOT NULL REFERENCES people(id), product TEXT NOT NULL,
    operations TEXT NOT NULL, expires TEXT NOT NULL, source TEXT NOT NULL, revoked TEXT
);
CREATE TABLE IF NOT EXISTS role_templates (role TEXT PRIMARY KEY, operations TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS application_settings (
    product TEXT NOT NULL, application TEXT NOT NULL, title TEXT NOT NULL, visible INTEGER NOT NULL,
    PRIMARY KEY (product, application)
);
CREATE TABLE IF NOT EXISTS application_audience (
    product TEXT NOT NULL, application TEXT NOT NULL, roles TEXT NOT NULL, users TEXT NOT NULL,
    PRIMARY KEY (product, application)
);
CREATE TABLE IF NOT EXISTS development_devices (
    token_hash TEXT PRIMARY KEY, profile TEXT NOT NULL, expires_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS development_sessions (
    token_hash TEXT PRIMARY KEY, profile TEXT NOT NULL, origin TEXT NOT NULL,
    code_generation TEXT NOT NULL, device_hash TEXT
);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY, time TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
    product TEXT, target TEXT NOT NULL, reason TEXT, before TEXT, after TEXT
);
CREATE INDEX IF NOT EXISTS grants_user ON grants(user_id, product);
CREATE INDEX IF NOT EXISTS requests_applicant ON requests(applicant, created);
CREATE INDEX IF NOT EXISTS request_items_review ON request_items(product, status);
"""


def actor_id(issuer: str, subject: str) -> str:
    return hashlib.sha256(f"{issuer}\0{subject}".encode()).hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def expiry_for(day: str) -> str:
    try:
        value = date.fromisoformat(day)
        if value.isoformat() != day or value < datetime.now(timezone.utc).date():
            raise ValueError
        end = datetime.combine(value + timedelta(days=1), time(), timezone.utc)
    except (TypeError, ValueError, OverflowError):
        raise PortalError(400, "Choose a valid access end date on or after today.") from None
    return end.isoformat()


def permissions_for(items) -> list[str]:
    if not isinstance(items, list) or not items or any(item not in SCOPES for item in items):
        raise PortalError(400, "Select valid operations for this product.")
    if "view" not in items or ("source" in items and "drill" not in items):
        raise PortalError(400, "Source references require drill-down, and all grants require dashboard view.")
    return [name for name in SCOPES if name in items]


def product_code(value: str) -> str:
    if not isinstance(value, str) or value not in PRODUCTS:
        raise PortalError(400, "Choose a product enabled for access management.")
    return value


def text_field(value, label: str, limit: int = 2000) -> str:
    value = value.strip() if isinstance(value, str) else ""
    if not value or len(value) > limit:
        raise PortalError(400, f"Enter {label} using 1–{limit} characters.")
    return value


def valid_user(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise PortalError(400, "Choose a valid user.")
    return value


class Workspace:
    def __init__(self, path: Path, *, development: bool):
        self.path = path
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path.touch(mode=0o600, exist_ok=True)
        with self.connection(write=True) as db:
            db.executescript(SCHEMA)
        if development:
            for profile, name in DEVELOPMENT_PROFILES.items():
                self.register("urn:teslaproduct:development", f"dev-{profile}", name)

    @contextmanager
    def connection(self, *, write=False):
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        try:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if write:
                db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def register(self, issuer, subject, name):
        user = actor_id(issuer, subject)
        with self.connection(write=True) as db:
            db.execute(
                "INSERT INTO people VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET name=excluded.name",
                (user, issuer, subject, name[:200]),
            )
        return user

    def remember_development_device(self, token_hash, profile, expires_at, previous_hash):
        with self.connection(write=True) as db:
            db.execute("DELETE FROM development_devices WHERE expires_at<=? OR token_hash=?",
                       (int(datetime.now(timezone.utc).timestamp()), previous_hash))
            if previous_hash:
                db.execute("DELETE FROM development_sessions WHERE device_hash=?", (previous_hash,))
            db.execute("INSERT INTO development_devices VALUES(?,?,?)", (token_hash, profile, expires_at))

    def development_profile(self, token_hash):
        with self.connection() as db:
            row = db.execute(
                "SELECT profile FROM development_devices WHERE token_hash=? AND expires_at>?",
                (token_hash, int(datetime.now(timezone.utc).timestamp())),
            ).fetchone()
        return row["profile"] if row else None

    def forget_development_device(self, token_hash):
        with self.connection(write=True) as db:
            db.execute("DELETE FROM development_devices WHERE token_hash=?", (token_hash,))
            db.execute("DELETE FROM development_sessions WHERE device_hash=?", (token_hash,))

    def reset_development_sessions(self, code_generation: str | None) -> None:
        with self.connection(write=True) as db:
            if code_generation is None:
                db.execute("DELETE FROM development_sessions")
            else:
                db.execute("DELETE FROM development_sessions WHERE code_generation<>?", (code_generation,))

    def save_development_session(
        self, token_hash, profile, origin, code_generation, device_hash, previous_hash,
    ) -> None:
        with self.connection(write=True) as db:
            if previous_hash:
                db.execute("DELETE FROM development_sessions WHERE token_hash=? AND origin=?", (previous_hash, origin))
            db.execute(
                "INSERT INTO development_sessions VALUES (?,?,?,?,?)",
                (token_hash, profile, origin, code_generation, device_hash),
            )

    def development_session_profile(self, token_hash, origin, code_generation) -> str | None:
        with self.connection() as db:
            row = db.execute(
                "SELECT profile FROM development_sessions WHERE token_hash=? AND origin=? AND code_generation=?",
                (token_hash, origin, code_generation),
            ).fetchone()
        return row["profile"] if row else None

    def forget_development_session(self, token_hash, origin) -> None:
        with self.connection(write=True) as db:
            db.execute("DELETE FROM development_sessions WHERE token_hash=? AND origin=?", (token_hash, origin))

    def _audit(self, db, actor, action, target, *, product=None, reason=None, before=None, after=None):
        db.execute(
            "INSERT INTO audit(time,actor,action,product,target,reason,before,after) VALUES(?,?,?,?,?,?,?,?)",
            (utc_now(), actor, action, product, str(target), reason,
             json.dumps(before) if before is not None else None, json.dumps(after) if after is not None else None),
        )

    def managed_grants(self, user, *, active_only=True):
        with self.connection() as db:
            rows = db.execute(
                "SELECT * FROM grants WHERE user_id=?" + (" AND revoked IS NULL AND expires>?" if active_only else "")
                + " ORDER BY id DESC", (user, utc_now()) if active_only else (user,),
            )
            return [{**dict(row), "operations": json.loads(row["operations"])} for row in rows]

    def people(self, query=""):
        tokens = query.strip().casefold()
        with self.connection() as db:
            users = db.execute(
                "SELECT id, issuer, subject, name FROM people WHERE instr(lower(name),?)>0 ORDER BY name LIMIT 100",
                (tokens,),
            ).fetchall()
        return [dict(record) for record in users]

    def _request_rows(self, db, requests):
        out = []
        for row in requests:
            items = db.execute(
                """SELECT i.*, p.name AS reviewer_name FROM request_items i
                   LEFT JOIN people p ON p.id=i.reviewer WHERE request_id=? ORDER BY product""", (row["id"],),
            ).fetchall()
            items = [{
                "product": item["product"], "operations": json.loads(item["operations"]),
                "status": "expired" if item["status"] in {"approved", "pending"} and row["expiry"] <= utc_now() else item["status"],
                "decision": item["decision"], "reviewer": item["reviewer_name"],
            } for item in items]
            states = {item["status"] for item in items}
            status = next(iter(states)) if len(states) == 1 else (
                "partially approved" if states & {"approved", "expired"} else "mixed decisions"
            )
            out.append({
                "id": row["id"], "applicant": row["name"], "applicantId": row["applicant"],
                "reason": row["reason"], "expiresAt": row["expiry"], "createdAt": row["created"],
                "status": status, "items": items,
            })
        return out

    def mine(self, actor):
        with self.connection() as db:
            return self._request_rows(db, db.execute(
                """SELECT r.*, p.name FROM requests r JOIN people p ON r.applicant=p.id
                   WHERE applicant=? ORDER BY r.created DESC LIMIT 200""", (actor,),
            ).fetchall())

    def _request_input(self, payload):
        reason = text_field(payload.get("reason"), "a business justification")
        expiry = expiry_for(payload.get("until", ""))
        raw = payload.get("items")
        if not isinstance(raw, list) or not 1 <= len(raw) <= len(PRODUCTS) or not all(isinstance(item, dict) for item in raw):
            raise PortalError(400, "Select at least one product.")
        items = [(product_code(item.get("product")), permissions_for(item.get("operations"))) for item in raw]
        if len({product for product, _ in items}) != len(items):
            raise PortalError(400, "Each product can appear once in a request.")
        return reason, expiry, items

    def create_request(self, actor, payload):
        reason, expiry, items = self._request_input(payload)
        draft = payload.get("draft") is True
        key = payload.get("idempotencyKey")
        if key and (not isinstance(key, str) or not re.fullmatch(r"[a-f0-9-]{36}", key)):
            raise PortalError(400, "Invalid submission identifier.")
        request_id = "REQ-" + (actor_id(actor, key)[:20] if key else secrets.token_hex(10)).upper()
        with self.connection(write=True) as db:
            if db.execute("SELECT 1 FROM requests WHERE id=? AND applicant=?", (request_id, actor)).fetchone():
                return {"id": request_id}
            db.execute("INSERT INTO requests VALUES (?, ?, ?, ?, ?, ?)", (request_id, actor, reason, expiry, utc_now(), draft))
            for product, operations in items:
                state = "draft" if draft else "pending"
                db.execute(
                    "INSERT INTO request_items(request_id,product,operations,status) VALUES(?,?,?,?)",
                    (request_id, product, json.dumps(operations), state),
                )
            self._audit(db, actor, "saved_draft" if draft else "submitted_request", request_id, after=items)
        return {"id": request_id}

    def edit_draft(self, actor, request_id, payload):
        reason, expiry, items = self._request_input(payload)
        with self.connection(write=True) as db:
            row = db.execute("SELECT draft FROM requests WHERE id=? AND applicant=?", (request_id, actor)).fetchone()
            if not row:
                raise PortalError(404, "Request not found.")
            if not row["draft"]:
                raise PortalError(409, "Only a draft can be edited.")
            db.execute("UPDATE requests SET reason=?, expiry=? WHERE id=?", (reason, expiry, request_id))
            for product, operations in items:
                db.execute(
                    """INSERT INTO request_items(request_id,product,operations,status) VALUES(?,?,?,'draft')
                       ON CONFLICT(request_id,product) DO UPDATE SET operations=excluded.operations,status='draft'""",
                    (request_id, product, json.dumps(operations)),
                )
            included = [product for product, _ in items]
            placeholders = ",".join("?" for _ in included)
            db.execute(
                f"UPDATE request_items SET status='withdrawn' WHERE request_id=? AND product NOT IN ({placeholders})",
                (request_id, *included),
            )
            self._audit(db, actor, "edited_draft", request_id, after=items)
        return {"id": request_id}

    def submit_draft(self, actor, request_id):
        with self.connection(write=True) as db:
            row = db.execute("SELECT * FROM requests WHERE id=? AND applicant=?", (request_id, actor)).fetchone()
            if not row:
                raise PortalError(404, "Request not found.")
            if not row["draft"] or row["expiry"] <= utc_now():
                raise PortalError(409, "Only an unexpired draft can be submitted.")
            remaining = db.execute(
                "UPDATE request_items SET status='pending' WHERE request_id=? AND status='draft'", (request_id,),
            ).rowcount
            if not remaining:
                raise PortalError(409, "This draft has no items to submit.")
            db.execute("UPDATE requests SET draft=0 WHERE id=?", (request_id,))
            self._audit(db, actor, "submitted_request", request_id)

    def withdraw(self, actor, request_id, product):
        with self.connection(write=True) as db:
            row = db.execute(
                """SELECT i.status FROM requests r JOIN request_items i ON r.id=i.request_id
                   WHERE r.id=? AND r.applicant=? AND i.product=?""", (request_id, actor, product),
            ).fetchone()
            if not row:
                raise PortalError(404, "Request item not found.")
            if row["status"] not in {"pending", "draft"}:
                raise PortalError(409, "Only a pending or draft item can be withdrawn.")
            db.execute("UPDATE request_items SET status='withdrawn' WHERE request_id=? AND product=?", (request_id, product))
            self._audit(db, actor, "withdrew_request_item", request_id, product=product, before=row["status"], after="withdrawn")

    def review_queue(self, actor, scope):
        with self.connection() as db:
            placeholders = ",".join("?" for _ in scope)
            rows = db.execute(
                f"""SELECT r.*, p.name FROM requests r JOIN people p ON r.applicant=p.id
                    WHERE r.draft=0 AND r.applicant <> ? AND EXISTS (
                        SELECT 1 FROM request_items i WHERE i.request_id=r.id AND i.product IN ({placeholders})
                    ) ORDER BY r.created DESC LIMIT 200""", (actor, *scope),
            ).fetchall()
            requests = self._request_rows(db, rows)
            for request in requests:
                request["items"] = [item for item in request["items"] if item["product"] in scope]
                request.pop("status")
            return requests

    def decide(self, actor, scope, request_id, product, decision, reason):
        if product not in scope:
            raise PortalError(403, "This product is outside your approval scope.")
        if decision not in {"approved", "rejected"}:
            raise PortalError(400, "Choose approve or reject.")
        reason = text_field(reason, "a decision reason")
        with self.connection(write=True) as db:
            row = db.execute(
                """SELECT i.*, r.applicant, r.expiry FROM request_items i JOIN requests r ON r.id=i.request_id
                   WHERE r.id=? AND i.product=?""", (request_id, product),
            ).fetchone()
            if not row:
                raise PortalError(404, "Request item not found.")
            if row["applicant"] == actor:
                raise PortalError(403, "You cannot review your own request.")
            if row["status"] != "pending" or row["expiry"] <= utc_now():
                raise PortalError(409, "This request item is no longer eligible for a decision.")
            db.execute("UPDATE request_items SET status=?, reviewer=?, decision=?, decided=? WHERE request_id=? AND product=?",
                       (decision, actor, reason, utc_now(), request_id, product))
            if decision == "approved":
                db.execute("INSERT INTO grants(user_id,product,operations,expires,source) VALUES(?,?,?,?,?)",
                           (row["applicant"], product, row["operations"], row["expiry"], request_id))
            self._audit(db, actor, f"request_{decision}", request_id, product=product, reason=reason,
                        before="pending", after={"status": decision, "permissions": json.loads(row["operations"])})

    def grant(self, actor, payload):
        targets = payload.get("users")
        if not isinstance(targets, list) or not 1 <= len(targets) <= 20 or not all(isinstance(v, str) for v in targets):
            raise PortalError(400, "Select between one and twenty users.")
        targets = list(dict.fromkeys(valid_user(user) for user in targets))
        if actor in targets:
            raise PortalError(403, "Administrators cannot grant product access to themselves.")
        product = product_code(payload.get("product"))
        operations = permissions_for(payload.get("operations"))
        expiry = expiry_for(payload.get("until", ""))
        reason = text_field(payload.get("reason"), "a grant reason")
        with self.connection(write=True) as db:
            for user in targets:
                person = db.execute("SELECT name FROM people WHERE id=?", (user,)).fetchone()
                if not person:
                    raise PortalError(404, "A selected account is unavailable.")
                before = [
                    {"operations": json.loads(row["operations"]), "source": row["source"], "expires": row["expires"]}
                    for row in db.execute(
                        "SELECT operations,source,expires FROM grants WHERE user_id=? AND product=? AND revoked IS NULL AND expires>?",
                        (user, product, utc_now()),
                    )
                ]
                update = {"operations": operations, "source": "Direct grant", "expires": expiry}
                if update in before:
                    continue
                db.execute(
                    "INSERT INTO grants(user_id,product,operations,expires,source) VALUES(?,?,?,?,?)",
                    (user, product, json.dumps(operations), expiry, update["source"]),
                )
                self._audit(db, actor, "granted_access", person["name"], product=product, reason=reason, before=before, after=[*before, update])

    def revoke(self, actor, grant_id, reason):
        reason = text_field(reason, "a revocation reason")
        with self.connection(write=True) as db:
            row = db.execute(
                "SELECT g.*, p.name FROM grants g JOIN people p ON p.id=g.user_id WHERE g.id=?", (grant_id,),
            ).fetchone()
            if not row:
                raise PortalError(404, "Grant not found.")
            if row["revoked"] or row["expires"] <= utc_now():
                raise PortalError(409, "This grant is already inactive.")
            db.execute("UPDATE grants SET revoked=? WHERE id=?", (utc_now(), grant_id))
            self._audit(db, actor, "revoked_grant", row["name"], product=row["product"], reason=reason,
                        before={"operations": json.loads(row["operations"]), "source": row["source"]}, after="revoked")

    def roles(self):
        with self.connection() as db:
            return {**ROLES, **{
                row["role"]: json.loads(row["operations"]) for row in db.execute("SELECT * FROM role_templates")
            }}

    def set_role(self, actor, role, operations):
        if role not in ROLES:
            raise PortalError(404, "Role template not found.")
        operations = permissions_for(operations)
        with self.connection(write=True) as db:
            before = db.execute("SELECT operations FROM role_templates WHERE role=?", (role,)).fetchone()
            db.execute("INSERT INTO role_templates VALUES (?,?) ON CONFLICT(role) DO UPDATE SET operations=excluded.operations",
                       (role, json.dumps(operations)))
            self._audit(db, actor, "updated_role_template", role, before=json.loads(before[0]) if before else ROLES[role],
                        after=operations)

    def applications(self):
        with self.connection() as db:
            configured = {(row["product"], row["application"]): dict(row) for row in db.execute("SELECT * FROM application_settings")}
            audience = {(row["product"], row["application"]): {
                "audienceRoles": json.loads(row["roles"]), "audienceUsers": json.loads(row["users"]),
            } for row in db.execute("SELECT * FROM application_audience")}
        return [
            {
                "product": product, "application": key, "audienceRoles": [], "audienceUsers": [],
                **value, **configured.get((product, key), {}), **audience.get((product, key), {}),
            }
            for product in PRODUCTS for key, value in APP_DEFAULTS.items()
        ]

    def set_application(self, actor, product, application, title, visible, roles, users):
        product_code(product)
        if application not in APP_DEFAULTS:
            raise PortalError(404, "Application not found.")
        title = text_field(title, "an application title", 80)
        if not isinstance(visible, bool):
            raise PortalError(400, "Select the application visibility.")
        if not isinstance(roles, list) or any(not isinstance(role, str) or role not in ROLES for role in roles):
            raise PortalError(400, "Select valid application roles.")
        if not isinstance(users, list) or len(users) > 100:
            raise PortalError(400, "Select valid application users.")
        roles = sorted(set(roles))
        users = sorted({valid_user(user) for user in users})
        with self.connection(write=True) as db:
            if any(not db.execute("SELECT 1 FROM people WHERE id=?", (user,)).fetchone() for user in users):
                raise PortalError(404, "An application user is unavailable.")
            previous = db.execute("SELECT title,visible FROM application_settings WHERE product=? AND application=?",
                                  (product, application)).fetchone()
            old_scope = db.execute("SELECT roles,users FROM application_audience WHERE product=? AND application=?",
                                   (product, application)).fetchone()
            db.execute(
                """INSERT INTO application_settings VALUES (?,?,?,?) ON CONFLICT(product,application)
                   DO UPDATE SET title=excluded.title, visible=excluded.visible""",
                (product, application, title, visible),
            )
            db.execute(
                """INSERT INTO application_audience VALUES (?,?,?,?) ON CONFLICT(product,application)
                   DO UPDATE SET roles=excluded.roles,users=excluded.users""",
                (product, application, json.dumps(roles), json.dumps(users)),
            )
            before = dict(previous) if previous else dict(APP_DEFAULTS[application])
            if old_scope:
                before.update(roles=json.loads(old_scope["roles"]), users=json.loads(old_scope["users"]))
            self._audit(db, actor, "updated_application", application, product=product, before=before,
                        after={"title": title, "visible": visible, "roles": roles, "users": users})

    def audit_log(self, product="", action=""):
        with self.connection() as db:
            rows = db.execute(
                """SELECT a.*, p.name AS actorName FROM audit a JOIN people p ON p.id=a.actor
                   WHERE (?='' OR a.product=?) AND (?='' OR a.action=?) ORDER BY a.id DESC LIMIT 200""",
                (product, product, action, action),
            )
            return [{**dict(row), "before": json.loads(row["before"]) if row["before"] else None,
                     "after": json.loads(row["after"]) if row["after"] else None} for row in rows]
