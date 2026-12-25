# Real-content UAT: three isolated personas

Status: implementation plan; no accounts provisioned and no production data accessed.

## Approved scope
Use existing approved lesson CSV source files for a UAT content import, with new UAT-only student, teacher and admin identities. Do not copy production accounts, passwords, student PII, attempt history or entitlements.

## Verified source inspection
- Production membership service `app/repositories/spelling_repository.py` has `get_spelling_micro_challenge_data(word_id)`, which reads `spelling_words` columns `word`, `hint`, `example_sentence`. This is evidence for an existing content shape, NOT permission to query production.
- Production `app/auth.py` authenticates tokens then resolves `users` and `kiaro_membership.members`; it is not an isolated UAT identity provider.
- No CSV lesson files were found in the membership-service main Git tree during inspection. Obtain approved CSV exports from the owner or locate an authorized non-production source before ingestion.

## Three identities
1. Student: new UAT identity, assigned to approved UAT lesson, may request hint/explain/mistake after authoritative grading. No admin tools.
2. Teacher: new UAT identity, trusted-server-granted access to selected UAT course and student; progress read and draft-only suggestions/exams.
3. Admin: new UAT identity, administers UAT-only permissions and reviews draft artifacts. No direct SQL or production access.

Use separate passwords, non-production auth signing keys, short-lived tokens and server-enforced role and subject grants. Never rely on a frontend role toggle.

## Data boundary
One existing shared Postgres infrastructure only. Before any database connection, verify the approved UAT data isolation mechanism and that no UAT identity can read or write production learning records. No new DB, no cross-app joins, no generic learning tables. Preserve app-prefixed repository access. Do not run ingestion or migrations until reviewed.

## Implementation gates
- Verify actual approved lesson CSV(s), headers and existing subject-specific ingestion contract.
- Verify isolated backend service and its database credential grants without printing secrets.
- Implement UAT-only identity provisioning via existing approved auth service mechanisms, no manual SQL.
- Integrate one subject at a time; start with Spelling because repository-backed hint/example fields were inspected.
- Verify student cannot use teacher/admin endpoints, teacher cannot read unauthorized students or subjects, and admin cannot reach production.
- Require explicit UAT feature flag and kill switch, network egress checks, prompt-safety and correctness tests.
- Run end-to-end UAT only after backend and account gates pass.

## Stop conditions
Any production backend URL, production JWT secret, production DB credential, unknown table or column, missing CSV, or unverified authorization => STOP; no deployment or data writes.
