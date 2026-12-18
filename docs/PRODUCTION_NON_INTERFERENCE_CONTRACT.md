# KIAROLABS — PRODUCTION NON-INTERFERENCE CONTRACT
**Contract ID:** KL-AI-PROD-001  
**Version:** 1.0  
**Effective:** 2026-12-18  
**Status:** LOCKED — founder-approved; applies to all AI Coach and Teacher Assistant work  
**Applies to:** `kiarolabs-learning-ai`, connected learning repositories, membership service, web frontend, production infrastructure, every learning module and the shared PostgreSQL database.

## Absolute rule
**Under no circumstances may AI Coach development alter, break, redeploy, migrate, restyle, or otherwise tamper with ANY existing production system.** This includes backend code, database data or schema, frontend code or design, API behaviour, authentication, payment services, learning algorithms, CSV ingestion, live configuration, scheduled jobs and deployment settings.

Production is the **immutable baseline** for this workstream, not a development or test environment.

## Permitted without further production authorisation — SAFE
1. Read-only inspection of existing GitHub code, reference documentation and non-sensitive contracts. Prefer source code and approved exported fixtures over live production access.
2. Commit new, isolated **non-production** documentation, skill definitions, fixtures, offline test files and unintegrated prototypes to `feature/ai-coach-skills-foundation-20261218` or later explicitly isolated feature branches **inside the existing AI repository**.
3. Run offline tests against mocks, synthetic datasets or explicitly approved sanitised fixtures. Never point tests at production services or production DB credentials.
4. Review open-source projects and licences; prepare dependency proposals without automatically installing them into live services.
5. Produce draft CSVs, course suggestions, exam-paper previews and PDFs as disconnected artifacts; **no uploading** to live ingestion and no changes to published course content.

## Strictly forbidden — DISALLOWED
- No commits, merges, cherry-picks, rebases, force pushes or PR auto-merges that change any production/default branch for the purpose of this workstream.
- No code or asset changes to the production React/Vercel frontend; do not modify look and feel, navigation, CSS, brand design or existing UI workflows.
- No changes to existing production FastAPI, Streamlit or membership services; no API route changes or imports in live entrypoints.
- No deploys, service creation, configuration changes, Render cron edits, Vercel deployments, preview builds connected to live resources, secret rotations or DNS changes.
- No **production DB writes of any kind**: no DDL, DML, new tables, migrations, manual edits, deletion, backfills, triggers or scheduled writes. Never run AI tests against the live DB.
- No production data export or child/student PII sent to third-party tools without a separately approved data-access and privacy process.
- No edits to existing attempt/progress history; no new generic learning tables; no cross-app SQL, imports or shared learning-data storage.
- No direct AI SQL tool, autonomous lesson publishing, CSV upload to live admin, score adjustment or any action changing live educational content.
- No activation of real-time AI or changes to the locked `LEARNING_INTELLIGENCE_CONTRACT.md` without the required explicit breaking-change approval and a separately authorised implementation stage.
- No assumptions that a feature branch is safe if its CI/CD or hosting integrations could trigger live behaviour; **verify its isolation before any executable change**.

## Mandatory pre-change checklist
Before each repository write:
1. Confirm repo is the **existing** `budhadityarishidasgupta-lang/kiarolabs-learning-ai`.
2. Confirm target branch is isolated and NOT `main` or any production/deployment branch.
3. Classify changed files: docs/skill/offline test only until isolation and integration gates are approved.
4. Verify no existing production file, configuration or CI/deployment trigger is changed.
5. Confirm no secrets, real student data or production credentials are included.
6. If any impact is uncertain, **STOP** and produce a risk report. Do not assume approval.

## Release gate is separate
The founder may later authorise a pilot/release, but **this contract does not confer that authorisation**. Before *any* interaction with production: conduct an explicit change-impact and rollback review and obtain a new, specific authorisation identifying affected services and changes. Until then, production remains untouched. Generic approval of product design or of this contract is not permission to change production.

If a future request conflicts with this contract, explicitly flag the conflict and stop; propose a separately isolated alternative.

## Existing WordSprint invariants — still mandatory
- One existing shared PostgreSQL DB; app-specific table namespaces and repository-only database access.
- No cross-app queries/joins, no shared learning attempts/progress, no inferred UI progress.
- Append-only attempts, derived progress, lesson-scoped weak items with no deduplication across lessons.
- CSV source of truth; idempotent and non-destructive ingestion only.
- No schema renaming, repurposing, silent refactors or breaking change without explicit approval.
- Individual learning apps retain their own production entrypoints and Render services; shared only stateless helpers.
- **Stability beats cleverness.**

## Version history
- 1.0 (2026-12-18): Created upon explicit founder direction to prohibit all interference with production code, DB and frontend design during development.

## Reference baselines
- [Dual-role AI MVP](DUAL_ROLE_AI_MVP_BASELINE.md)
- [Existing AI technical foundation](AI_COACH_FOUNDATION.md)
- [Documentation index](README.md)
