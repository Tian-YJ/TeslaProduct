# TeslaProduct Industrial Analytics

English-language pilot for G520 and G548. The first release covers enterprise sign-in, an authorized product directory, daily facility comparisons, published MODS runs, individual tests and source references.

## Project layout

- `Front-End/` — React 18, JavaScript (JSX) and Webpack. CSS Modules, ECharts, React Router, TanStack Query, Zustand and React Grid Layout.
  Shared components, utilities, and styles live in `src/common/`. Business components live in `src/business/`, grouped by feature.
  Each component directory has an `index.js` entry using JSX syntax and a `.test.js` rendering test, plus `style.module.css` when it uses styles. Run `npm --prefix Front-End test` to run the front-end tests with Node 22.15 or newer.
- `Back-End/` — Python 3.12, FastAPI, Uvicorn, enterprise OIDC and read-only ClickHouse queries. The service binds to loopback and serves the built front end on the same origin.

## Build and run

```sh
npm --prefix Front-End ci
npm --prefix Front-End run build
cd Back-End
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
test -e .env || cp .env.example .env
.venv/bin/python -m app
```

Open `http://127.0.0.1:18142` for local review. Configure an approved HTTPS public origin before testing with an enterprise identity provider. The callback is `/auth/callback` on that exact origin.

## Versioned build and rollback

Run the following from the standalone TeslaProduct application repository:

    bash scripts/rebuild.sh --development --live-data --listen-lan

The script checks the Front-End build and Back-End dependencies before
committing updated application sources and saving a version tag. Both parts
share one tag. Runtime environment files, credentials, data and compiled
output stay outside Git. The running service prints the selected tag and
all configured sign-in links. Use --build-only as the first option to build
and save a version without starting the service.

    git tag --list 'portal-*' --sort=-creatordate
    bash scripts/rebuild.sh --rollback PORTAL_VERSION --development --live-data --listen-lan

Replace PORTAL_VERSION with a tag from the list. Rollback requires a clean
working tree and rebuilds the selected commit. If the selected version fails
to build, the script switches back to the earlier checkout. Use git switch main
to return to the main development branch. Database state is separate from a
code rollback.

## Domain and production environments

For HTTP development on 10.22.24.122, the same-host Nginx site listens on
10.22.24.122:80, preserves the original Host and Origin headers, and forwards
to 127.0.0.1:18144. PORTAL_DEVELOPMENT_PROXY_IP defaults to 127.0.0.1.
Install the site from Back-End/deploy/nginx-development.conf. Verify it with
the domain Host header before changing the enterprise DNS A record to 10.22.24.122.

For production, prepare Back-End/.env.production using Back-End/.env.production.example,
then configure HTTPS, the registered OIDC callback and a reachable reverse-proxy upstream.
Use the standard application mode with the explicit production environment file:

    bash scripts/rebuild.sh --env-file .env.production

## Local and domain dashboard links

Once the server is listening, startup prints the local, server IP and
configured domain sign-in addresses. Product pages share the sign-in entry
so users can open the dashboards assigned to their accounts. PORTAL_SERVER_IP defaults to
10.22.24.122. Start the development backend with --listen-lan to listen
on the configured server IP in addition to 127.0.0.1. Development access-code
sign-in is available on the server IP and through the configured HTTP domain
proxy. The Product analyst profile is available on those entries. Profile
switching, remembered login and --skip-login are local-only controls.

Set PORTAL_PUBLIC_ORIGIN to the public link origin. The current default is
http://tesla-product.nvidia.com while TLS is pending. Network routing and
a reverse proxy determine whether that URL is reachable. APP_ORIGIN remains
the application and authentication origin. Enterprise sign-in on a domain
requires an HTTPS application origin and a registered SSO callback.

## Local development sign-in

For temporary local testing, run .venv/bin/python -m app --development --live-data --skip-login.
The loopback portal opens as the Product analyst. Sign out to choose another local profile with
the development access code. The normal development command below restores the code requirement.

Start the development backend and choose a profile on the local login page. By default, each startup prints a fresh access code. Sessions last one hour and end when the backend stops. **Remember this browser** grants the local browser 30 days of trust and is revoked by signing out.

For a fixed code, privately configure PORTAL_DEV_ACCESS_CODE in Back-End/.env using a random 36-character lowercase hexadecimal value. Enable PORTAL_DEV_SESSION_NO_EXPIRY=true to retain development sessions across restarts without a server-side time limit. The browser must keep its session cookie. Signing out, changing the access code, or disabling the setting revokes the corresponding sessions. Both settings apply only in development mode.

- The all-products development analyst can browse the Databricks weekly snapshot across all observed product families. The G548 analyst and G520/G548 analyst profiles are scoped to those products. The existing live ClickHouse dashboards and run drill-down remain available for G520 and G548.
- The Technical support and Operations development profiles can open Operations. These profiles have no default product access.
- Enterprise accounts see products with effective dashboard grants only.
- Access applicant can request G520 and G548, save or edit a draft, and track each product decision.
- G520 and G548 product approvers can review their assigned product items.
- Platform administrator can inspect the product directory and users, review bulk grants and revocations, edit role templates and application audiences, and review the audit log.

The development listener uses port 18144. The standard SSO service uses port 18142. Enable the development LAN listener explicitly. Keep the startup terminal private. On a Windows workstation using SSH, forward local port 18144 to the development host's loopback port 18144.

## Configure one enterprise pilot account

1. Use an approved OIDC web application with the authorization code flow and S256 PKCE. Register the precise callback URL and supply the issuer and client ID in the backend environment. Supply the client secret through protected configuration when the app registration requires one. Set `OIDC_TOKEN_AUTH_METHOD` if the provider requires a different supported token authentication method.
2. The pilot participant signs in at the corporate identity provider. An authenticated user starts with no product access.
3. Set `PILOT_GRANTS_FILE` to a protected file outside the repository. Each entry is bound to the validated issuer and subject. Obtain the user's subject through an approved identity administration channel.

```json
[
  {
    "issuer": "https://issuer.example",
    "subject": "approved-pilot-subject",
    "role": "Product analyst",
    "expiresAt": "2027-01-31T00:00:00Z",
    "products": { "G520": ["view", "drill", "source"], "G548": ["view", "drill", "source"] }
  }
]
```

Use an active protected grant with "platformAdmin": true for a portal administrator or "reviewProducts": ["G520"] for a product approver. These flags grant management or approval capabilities. Product analytics access still requires a product operation grant. Make the person sign in once before creating a direct grant from the user directory.

The workspace stores requests, approvals, direct grants, roles, application settings and audit events in SQLite. The development and enterprise modes use separate database files under Back-End/.portal-state. Set PORTAL_DB_PATH or PORTAL_DEVELOPMENT_DB_PATH to separate protected paths when needed. Standard sessions are held in memory. Development sessions with no time limit store only a token hash in the development workspace. Effective product operations are checked for each API request, including after a grant expires or is revoked.

Application audiences control entries in Application center. Roles in an audience are grouped by effective product operations. Application assignment uses the user's existing product permissions. The original production dashboard and run evidence routes remain the data entry points.

## Weekly workspace snapshot

The Dashboard shows weekly product, facility and run counts for the signed-in account. My Products opens each authorized product folder with Daily, Weekly and Monthly views, with live links where pilot tables are available. Monthly shows the archive dates actually covered by the snapshot. The separate Operations folder contains its own Dashboard showing daily ZIP path, MLE path and run-label coverage.

Set PORTAL_WEEKLY_SNAPSHOT to a protected ZIP containing the Databricks weekly counts and test-name CSVs. Development defaults to the verified November 30–December 6 snapshot under the service user's DatabricksResults directory. The report data stays outside the repository. Production only reads a snapshot when its path is set.

Operations access is separate from product grants and platform administration. To authorize a technical or operations SSO account, add "operationsView": true to its active protected grant. Product permissions remain subject to the existing product grants.

## Data and verification

Configure a read-only ClickHouse account scoped to the pilot tables. `ENTERPRISE_TIME_ZONE` controls the unified date view. `FACTORY_TIME_ZONES` maps facility codes to verified IANA zones and enables the factory-local option. Production is grouped by actual UTC test-run timestamps converted to the chosen day boundaries. Factory rows without matching records show a missing-data state.

```sh
cd Back-End
.venv/bin/python -m app.verify_data
```

The verification script uses November 1, 2026, the pilot source date with published test evidence for both products and checks facility → board context → MODS run → test → stored MLE/ZIP reference. Pass a business date as an argument to verify another day. The dashboard itself opens the latest available board records, which may precede publication of run and test details. Its output contains summary counts and no device serials or file paths. The optional protected connection-file setting can be used for supervised validation against an existing ClickHouse environment.

G548 Weekly shows NVPT production-test FPY, APY and LPY by facility and station for mass-production cohorts with `699-` or `900-` SKUs. A cohort belongs to the UTC week of its earliest test, and its station input count contributes once. When the Databricks service principal is unavailable, the development portal reads the protected G548 yield snapshot.

The source view shows the registered ZIP basename and MLE member path for authorized users. Weekly comparison charts can export their displayed box-plot values as CSV.

### G548 Weekly hourly refresh

See [the hourly refresh runbook](operation/README.md) for the Databricks snapshot,
the Outlook report folder, and the timer.

### PostgreSQL backup of Databricks page datasets

The private cluster on `.122` uses `/data/Database/TeslaProductPostgreSQL/cluster`.
The database is `TeslaProduct`; the Unix socket is in
`/data/Database/TeslaProductPostgreSQL/socket` on port identifier `5432`.

From `Back-End`:

```bash
.venv/bin/python -B -m app.databricks_backup init
.venv/bin/python -B -m app.databricks_backup sync --development
.venv/bin/python -B -m app.databricks_backup watch --development
.venv/bin/python -B -m app.databricks_backup status
```

The watcher checks the configured portal snapshot files and pending Databricks
SQL results every 30 seconds. It commits a receipt and its complete rows
before removing a queued result. Live Databricks mode uses the existing service
principal settings. For new live page queries, use the shared Databricks query
path so the result, field definitions, and statement parameters reach the
backup. Snapshot data written by a separate job must use the configured input
paths or be registered in the backup importer.

`databricks_backup.dataset_manifest` lists page datasets, scopes, rows,
fields, and copy times. `databricks_backup.source_columns` lists the source
catalog definitions. The archive covers the portal's published query outputs
and snapshots.
