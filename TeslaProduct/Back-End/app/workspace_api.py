
import asyncio
import re

import httpx
from fastapi import APIRouter, Request

from .auth import Identity
from .config import PortalError
from .data import PRODUCTS
from .workspace import SCOPES, actor_id

router = APIRouter(prefix="/api/workspace")
# The last reviewed catalog supplies a development-only preview without a database connection.
DEVELOPMENT_CATALOG_SNAPSHOT = (
    "G147", "G153", "G172", "G190", "G193", "G520", "G525", "G535", "G540", "G548", "G550", "G558",
)


def state(request: Request):
    return request.app.state


def authenticated(request: Request):
    auth = state(request).auth
    identity = auth.identity(request)
    if not identity:
        raise PortalError(401, "Sign in with your enterprise account.")
    return auth, identity, actor_id(identity.issuer, identity.subject)


async def gate(request, capability):
    auth, identity, actor = authenticated(request)
    effective = await auth.grants(identity)
    if not effective[capability]:
        raise PortalError(403, "You do not have permission for this operation.")
    return actor, effective


def mutation(request: Request):
    auth = state(request).auth
    if not auth.same_origin(request):
        raise PortalError(403, "Submit the action from this portal.")
    if request.headers.get("content-type", "").split(";")[0] != "application/json":
        raise PortalError(415, "Submit a JSON request.")


async def invoke(request, method, *args):
    return await asyncio.to_thread(getattr(state(request).workspace, method), *args)


async def weekly_scope(request):
    auth, identity, _ = authenticated(request)
    grants = await auth.grants(identity)
    snapshot = state(request).weekly
    products = auth.weekly_products(identity, grants, snapshot.products)
    if not products:
        raise PortalError(403, "You do not have access to the weekly product data.")
    return snapshot, products


@router.get("/weekly")
async def weekly(request: Request):
    snapshot, products = await weekly_scope(request)
    return snapshot.overview(products)


@router.get("/weekly/products/{product}")
async def weekly_product(request: Request, product: str, date: str = "", facility: str = "", month: str = "", quarter: str = ""):
    snapshot, products = await weekly_scope(request)
    if product not in products:
        raise PortalError(403, "You do not have access to this product.")
    if month and (date or not re.fullmatch(r"[0-9]{4}-(?:0[1-9]|1[0-2])", month)):
        raise PortalError(400, "Select a valid month or day.")
    if quarter and (date or month or not re.fullmatch(r"[0-9]{4}-Q[1-4]", quarter)):
        raise PortalError(400, "Select a valid calendar quarter in YYYY-Qn format.")
    return snapshot.product(product, date, facility, month, quarter)


@router.get("/operations")
async def operations(request: Request):
    await gate(request, "canViewOperations")
    return state(request).weekly.operations()


@router.get("/options")
async def options(request: Request):
    authenticated(request)
    return {"products": list(PRODUCTS), "roles": await invoke(request, "roles")}


@router.get("/applications")
async def applications(request: Request):
    auth, identity, actor = authenticated(request)
    grants = {row["product"]: row["permissions"] for row in (await auth.grants(identity))["products"]}
    rows = await invoke(request, "applications")
    result = []
    for row in rows:
        if not row["visible"]:
            continue
        roles, users = row.pop("audienceRoles"), row.pop("audienceUsers")
        operations = grants.get(row["product"], [])
        role = "evidence" if "source" in operations else "analyst" if "drill" in operations else "viewer" if "view" in operations else None
        if (roles or users) and role not in roles and actor not in users:
            continue
        needed = "drill" if row["application"] == "evidence" else "view"
        result.append({**row, "available": needed in operations})
    return result


@router.get("/requests")
async def requests(request: Request):
    _, _, actor = authenticated(request)
    return await invoke(request, "mine", actor)


@router.post("/requests", status_code=201)
async def create_request(request: Request, payload: dict):
    _, _, actor = authenticated(request)
    mutation(request)
    return await invoke(request, "create_request", actor, payload)


@router.put("/requests/{request_id}")
async def edit_draft(request: Request, request_id: str, payload: dict):
    _, _, actor = authenticated(request)
    mutation(request)
    return await invoke(request, "edit_draft", actor, request_id, payload)


@router.post("/requests/{request_id}/submit")
async def submit_request(request: Request, request_id: str, payload: dict):
    _, _, actor = authenticated(request)
    mutation(request)
    await invoke(request, "submit_draft", actor, request_id)
    return {"ok": True}


@router.post("/requests/{request_id}/{product}/withdraw")
async def withdraw(request: Request, request_id: str, product: str, payload: dict):
    _, _, actor = authenticated(request)
    mutation(request)
    await invoke(request, "withdraw", actor, request_id, product)
    return {"ok": True}


@router.get("/reviews")
async def reviews(request: Request):
    actor, effective = await gate(request, "reviewProducts")
    return await invoke(request, "review_queue", actor, effective["reviewProducts"])


@router.post("/reviews/{request_id}/{product}")
async def decide(request: Request, request_id: str, product: str, payload: dict):
    actor, effective = await gate(request, "reviewProducts")
    mutation(request)
    await invoke(request, "decide", actor, effective["reviewProducts"], request_id, product, payload.get("decision"), payload.get("reason"))
    return {"ok": True}


async def observed_products(request: Request):
    rows = await state(request).data.select(
        """
        SELECT productCodes[1] AS product,
               arraySort(groupUniqArrayIf(ifNull(Facility,''), notEmpty(ifNull(Facility,'')))) AS facilities,
               uniqExactIf(BoardSku, notEmpty(ifNull(BoardSku,''))) AS skuCount
        FROM TeslaProduct.boardChipInfo WHERE match(productCodes[1], '^G[0-9]+$')
        GROUP BY product ORDER BY product LIMIT 250
        """
    )
    return [{**row, "pilot": row["product"] in PRODUCTS} for row in rows]


@router.get("/development/product-catalog")
async def development_catalog(request: Request):
    auth, identity, _ = authenticated(request)
    if not auth.can_preview_product_catalog(identity):
        raise PortalError(403, "Product catalog preview is limited to the development analyst.")
    try:
        return {"source": "live", "products": await observed_products(request)}
    except (PortalError, httpx.HTTPError, RuntimeError):
        return {
            "source": "snapshot", "snapshotDate": "2026-12-03",
            "products": [{"product": product, "facilities": []} for product in DEVELOPMENT_CATALOG_SNAPSHOT],
        }


@router.get("/manage/products")
async def products(request: Request):
    await gate(request, "canManage")
    return await observed_products(request)


@router.get("/manage/users")
async def users(request: Request, search: str = ""):
    await gate(request, "canManage")
    auth = state(request).auth
    users = await invoke(request, "people", search[:120])
    rules = await auth.protected_rules()

    async def summary(person):
        identity = Identity(person["issuer"], person["subject"], person["name"], 0,
                            development=person["issuer"] == "urn:teslaproduct:development" and auth.settings.development_mode)
        managed = await invoke(request, "managed_grants", person["id"])
        effective = await auth.grants(identity, rules=rules, managed=managed)
        return {"id": person["id"], "name": person["name"], **effective, "managedGrants": managed}

    return [await summary(person) for person in users]


@router.post("/manage/grants", status_code=201)
async def grant(request: Request, payload: dict):
    actor, _ = await gate(request, "canManage")
    mutation(request)
    await invoke(request, "grant", actor, payload)
    return {"ok": True}


@router.post("/manage/grants/{grant_id}/revoke")
async def revoke(request: Request, grant_id: int, payload: dict):
    actor, _ = await gate(request, "canManage")
    mutation(request)
    await invoke(request, "revoke", actor, grant_id, payload.get("reason"))
    return {"ok": True}


@router.get("/manage/roles")
async def get_roles(request: Request):
    await gate(request, "canManage")
    return {"roles": await invoke(request, "roles"), "operations": SCOPES}


@router.put("/manage/roles/{role}")
async def set_role(request: Request, role: str, payload: dict):
    actor, _ = await gate(request, "canManage")
    mutation(request)
    await invoke(request, "set_role", actor, role, payload.get("operations"))
    return {"ok": True}


@router.get("/manage/applications")
async def get_applications(request: Request):
    await gate(request, "canManage")
    return await invoke(request, "applications")


@router.put("/manage/applications/{product}/{application}")
async def set_application(request: Request, product: str, application: str, payload: dict):
    actor, _ = await gate(request, "canManage")
    mutation(request)
    await invoke(request, "set_application", actor, product, application, payload.get("title"), payload.get("visible"),
                 payload.get("audienceRoles", []), payload.get("audienceUsers", []))
    return {"ok": True}


@router.get("/manage/audit")
async def audit(request: Request, product: str = "", action: str = ""):
    await gate(request, "canManage")
    return await invoke(request, "audit_log", product, action)
