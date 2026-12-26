# UAT hosting activation checkpoint — 26 Dec 2026

Founder approved separate non-production hosting without new DB, added spend or production connectivity. Account-specific included usage was verified privately before creating the service; no financial/payment details persisted.

## Verified live hosting
- Render service: `kiarolabs-mirror-uat` (Frankfurt, Free, one instance, auto-deploy and PR previews off).
- Source: `uat/mirror-host-bootstrap-20261226`, root `uat_host/`, live commit `0a149aceca80901dd0c636b1a6671fd3b7c25be0`.
- Service ID `srv-dco0ckf40ujc738eemog`, deploy ID `dep-dco0clf40ujc738eep00`, live 19:24:52 CET. No existing service modified; no new DB, disk, model provider, auth credential or production connection. Only custom env key `KIARO_UAT_HOST_MODE`.
- Build log shows Python 3.14.10; exact commit checkout, four isolation tests PASS, service live. Local tests and GitHub readback PASS. Live GET `/healthz` returns 200 with mode isolated-host-only, database not_configured, authentication not_configured, provider and learning API disabled, UAT release NO_GO; `/readyz` 503, `/login` 404. Endpoint https://kiarolabs-mirror-uat.onrender.com/healthz. This is a hosting bootstrap, not functional or independently signed-off UAT. Process audit guard is not an infrastructure firewall.
- Free tier shares workspace quota, may spin down and has ephemeral storage; no paid upgrades, no additional resources, no unapproved overage. Monitor actual usage before further builds; verify exact commit prior to each manual deploy.

## Critical path for 30 Dec
Hosting availability resolved. Remaining P0: recover existing authorized disposable MIR-05 fixture and verified identity/grant mechanism without production link or new database, define safe portable fixture-only connection, separate login and model provider/budget/kill switch, verify NVR submission defect and other module/role regression, remove token logging from isolated frontend before real credentials, then connect it only to verified UAT API and execute independent three-persona acceptance. Existing isolated AI feature branch offline acceptance remains separate; no main merge or production impact. Do not equate public health URL with complete mirror. No production authorization. No automatic service changes.
