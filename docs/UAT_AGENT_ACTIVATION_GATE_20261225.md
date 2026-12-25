# UAT agent activation gate — 2026-12-25

Status: NOT ACTIVATED. Offline preparation only.

## Verified existing assets
- coach_foundation/contracts.py: pure student coach contracts, no runtime or IO.
- coach_foundation/teacher_gate.py: synthetic teacher scope gate, not authentication.
- docs/DUAL_ROLE_AI_MVP_BASELINE.md: dual-role product scope, draft-only teacher changes.
- docs/PRODUCTION_NON_INTERFERENCE_CONTRACT.md: locked prohibition on live integration without a separate authorised stage.

## Required gates before an executable agent or live UI
1. Explicit approval to amend the locked learning-intelligence restriction for **isolated UAT only**, with no production changes.
2. Verified UAT backend with no production database access; no new DB, no cross-app reads/writes.
3. Server-side authenticated, subject-scoped student and teacher grants; never infer permission from a UI role label or model response.
4. Isolated model runtime and budget, kill switch, secret storage, and no production credentials.
5. Agent GitHub credential restricted to isolated feature branches and PR creation; no main push, merge, production deploy, or database permission.
6. GitHub Actions schedule and concurrency lock only after an executable implementation is reviewed.
7. Offline security and correctness tests, then a UAT-only integration smoke test.

## Current decision
Do not deploy the assistant or an autonomous coding agent until these prerequisites are verified. Continue only with offline contracts, synthetic fixtures, and non-production tests. Never copy production student data or secrets.
