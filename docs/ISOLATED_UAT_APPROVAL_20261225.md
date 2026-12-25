# Isolated UAT AI implementation authorization

Date: 2026-12-25
Status: APPROVED FOR ISOLATED UAT IMPLEMENTATION ONLY; NOT APPROVED FOR PRODUCTION

The founder approved the immediately preceding request to allow a narrow, isolated UAT implementation of real-time AI Coach and Teacher Assistant features. This records the approval; it does not claim that runtime, infrastructure, authentication or tests are complete.

## Authorized
- Implement isolated UAT-only student-initiated coaching and teacher draft/review experiences using the existing offline contracts.
- Add synthetic-fixture tests, non-production adapters and reviewable feature-branch changes.
- Prepare an isolated agent runner that can propose changes via pull requests with least-privilege permissions.
- Deploy to UAT **only after** its backend, credentials, data boundaries, role authorization and kill switch have been independently verified.

## Still prohibited
- Any production frontend/backend/deployment/database access or modification.
- Cross-app database queries, generic learning tables, or new databases.
- Model-generated SQL, direct SQL in UI, production student data use, autonomous content publishing.
- Agent pushes to main, auto-merge, production deploys, production secret access.
- Real-time model calls before verified non-production runtime and cost/safety controls.

## Mandatory verification
1. Inspect actual UAT backend ownership and environment before connecting anything.
2. Enforce subject-scoped trusted-server grants; reject missing/invalid authorization.
3. Disable AI by default; require an explicit UAT-only enable switch.
4. Use synthetic data until a permitted UAT dataset is documented.
5. Tests must prove denied cross-subject access, missing auth rejection, zero production network destinations, no persistence, and fallback when AI is unavailable.
6. Keep the existing locked production non-interference contract in force; any production release requires a separate explicit authorization.

## Immediate implementation sequence
M1: Offline UAT adapters and strict contract tests.
M2: Verified UAT backend and permission wiring.
M3: Teacher draft and student coach UAT UI, no writes.
M4: Security/functional acceptance, then UAT deployment.
M5: Persistent coding agent with restricted credentials and PR-only output.
