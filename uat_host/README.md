# KiaroLabs isolated UAT hosting bootstrap

This is a hosting-only checkpoint, not a functional mirror, authentication system, or learner-facing UAT release. Founder authorized a separate zero-additional-cost non-production service on 26 Dec 2026; no new database and no production connectivity. Production Non-Interference Contract and G01–G11 remain binding.

## Runtime contract
- Dedicated service exclusively from this branch and `uat_host/` root directory. No production service/configuration or environment group inheritance, no secret, DB/provider/identity configuration, no production routes, no dependencies installed.
- Build command: `python -B -m unittest -v`; start command: `python -B server.py`; environment: `KIARO_UAT_HOST_MODE=isolated-host-only`; `PORT` provided by host. Auto-deploy off; health check `/healthz`. Free compute only, no persistent disk, no DB, no service link.
- GET/HEAD `/` and `/healthz` report hosting status only; `/readyz` remains 503 until actual integration passes. Unknown routes are denied. No outbound socket connect/DNS by this entrypoint (Python audit hook is process-level guard, not infrastructure firewall). No reads of fixture contents or caller credentials; no production imports.
- Do not connect frontend or real AI until verified identity, role grants, isolated data, provider budget and independent acceptance gates pass. This host does not implement substitute login or persistence.

## Deployment gate
Render Free compute is $0 but included build minutes/bandwidth may incur additional charges if exceeded. Current workspace allowance/spend protection is **not verified** because dashboard requires sign-in; do not create or start service until confirmed. The free instance is ephemeral and spins down. A remote exact mirror requires an approved isolated replica of the existing disposable fixture; this bootstrap is deliberately not a replacement database.

## Evidence and next step
Local Python 3 tests: four passed (explicit enable, forbidden configuration, process-level outbound guard, loopback HTTP gating); source only, not hosting or external acceptance. Re-run these tests at the exact Git checkout. After verifying free allowance/service isolation, create free service, pin branch, verify deploy SHA and live read-only `/healthz` and `/readyz`; then assess authorized existing isolated identity/data/provider resources. No full UAT readiness claim.
