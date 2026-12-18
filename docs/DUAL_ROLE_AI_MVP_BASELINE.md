# KIAROLABS — DUAL-ROLE AI MVP BASELINE

> **Higher-priority production safeguard:** [PRODUCTION_NON_INTERFERENCE_CONTRACT.md](PRODUCTION_NON_INTERFERENCE_CONTRACT.md) prohibits changes to production code, DB, frontend, deployment and live services throughout AI development; this product baseline does not override that restriction.
**Version:** 1.0  
**Decision date:** 2026-12-18  
**Status:** PRODUCT DESIGN APPROVED; REAL-TIME RUNTIME AND ADMIN WRITES NOT YET AUTHORISED  
**Repository:** kiarolabs-learning-ai (existing); preparation on feature/ai-coach-skills-foundation-20261218.

## Product decision
One Kiarolabs AI assistant platform with two separately authorised user experiences:
1. **Student Coach** — student-initiated lesson-scoped HINT, EXPLAIN, MISTAKE support.
2. **Teacher Assistant** — conversational progress review, course-quality advice, drafts of new/updated lessons/courses, question creation, and printable exam papers with answer keys.

Shared stateless AI utilities, not shared learning data. One existing PostgreSQL database and isolated learning namespaces. No new GitHub repository.

## Teacher feature contract
| Feature | MVP scope | Authorisation |
| --- | --- | --- |
| Progress Q&A | Read-only, domain-scoped, student/lesson-specific insights | Teacher must have verified permission to student and module; repo-only read |
| Course quality review | Report missing hints, ambiguous items, uneven difficulty; suggest changes | Only authorised course content; no writes |
| Lesson/course creation | Generate draft aligned to existing domain-specific CSV contract | Draft/preview only; validate by actual app-specific importer |
| Existing lesson editing | Show precise proposed enrichment/revision diff | Draft only in MVP; no direct mutations |
| Exam papers | Build draft from authorised verified question bank; produce printable student paper and separate answer key | Subject-scoped, teacher review required |
| Admin actions | Natural-language tool selection with explicit user review | No direct SQL, silent publishing or deletion |

### Important wording
'Modify lessons/courses' means **propose and preview changes in MVP**. Applying changes to existing canonical content is NOT authorised. CSV is the source of truth; uploads idempotent and enrichment-only unless separately approved. No changing stable spelling lesson identity (course_id + lesson_name). Do not use legacy mapping tables.

### Exam paper rules
- Pick source-verified questions where possible.
- Generated items require independent answer validation, rights/permissions check and teacher approval before use.
- Generate PDF student copy, teacher answer key, question count/difficulty/coverage summary and audit provenance.
- Print-ready is an export; does not automatically publish questions into live lessons.
- NVR must preserve actual image assets and print fidelity. If licensing/visual source is unknown, block export.

## Hard architecture invariants
- One PostgreSQL DB. Spelling reads/writes only spelling_*; synonym only synonym_*; maths only math_*; other domain ownership to be verified; NO cross-app joins or raw attempt aggregation.
- All SQL belongs in app-specific repository files; UI and LLM cannot execute SQL.
- Attempts append-only. Progress from attempts. Weak items lesson-scoped, no cross-lesson dedupe or automatic deletion.
- CSV source of truth. Re-upload must be idempotent and non-destructive; admin agent cannot bypass validation/ingestion.
- Shared authentication/entitlements are platform responsibilities, not shared learning-data permission.
- Teacher authorisation is module- and student-scoped, enforced by trusted server, not by an LLM prompt.
- No silent refactors, schema repurposing, direct production modifications, or autonomous content publishing.
- AI failure never interrupts normal learning or teacher admin operation.

## Approval boundary
Product design is approved. The LOCKED LEARNING_INTELLIGENCE_CONTRACT.md still forbids real-time inference and autonomous learning decisions. Product design approval is NOT the explicit breaking-change approval required to amend that contract. Offline development and testing can continue; live real-time routing remains disabled until narrowly approved.
Teacher content mutations also require separately authorised ingestion/update semantics; existing data must never be silently overwritten.

## Proposed logical flows
Student: Auth + entitlement -> one subject's authorised question context -> bounded AI response -> UI. Existing grader records attempts.
Teacher read: Teacher auth + per-student/course permission -> selected subject repository -> minimised results -> summarisation -> UI.
Teacher draft: Auth + source content through subject repository -> draft CSV/document -> deterministic validation -> teacher preview; publish only through existing admin ingestion after separate approval.
Exam export: Auth -> authorised question selection -> validated paper outline -> student PDF + separate answer key -> teacher review.

Shared gateway must not gain arbitrary database access, unrestricted tool calls or cross-domain data visibility.

## MVP acceptance and UAT
- Six student coaching adapters designed: Spelling, WordSprint/Synonyms, Maths, NVR, Grammar and Comprehension. Enable only subject independently passing evidence-based quality checks.
- Teacher progress request for Student A cannot reveal Student B.
- Teacher cannot access another module's data without separate authorised domain request.
- No model-generated SQL or unreviewed content writes.
- All suggested CSV content round-trips through actual importer validation in dry-run.
- Printable PDF contains correct numbering, pagination, answers kept separate, charts/diagrams preserved where applicable.
- No unanswered / ambiguous generated question passes teacher acceptance.
- Student hints do not reveal unrevealed answers; coach doesn't grade or alter attempts.
- Disable switch instantly removes AI while original app operation continues.

## Staged milestones
M0: Audit actual identity, teacher admin API, app repositories, question media and CSV formats. Verify tests and locked contract.
M1: Shared *inactive* response/tool contracts; role/subject authorization tests and synthetic offline evaluation.
M2: Per-subject student coach modes and teacher read-only progress tools; no production wiring.
M3: Draft authoring, dry-run CSV checks and exam PDF proof of concept; teachers review.
M4: Internal UAT including child safety, data isolation, answer correctness, PDF proofs and regression.
M5: Controlled pilot only after explicit contract, privacy and production approval; per-role/per-subject flags and rollback.
M6: Broader rollout after pilot evidence; no default autonomous publishing.

## Decision parking lot
Deferred: commercial AI access, subscription, voice support, usage budget, final provider/model, pilot cohort size and production deployment date. These must be resolved at their relevant gate, not silently defaulted.

## References
- [Original offline AI foundation](AI_COACH_FOUNDATION.md)
- [Teacher skill adoption shortlist](TEACHER_ADMIN_SKILLS_REUSE.md)
- [Student skill](../skills/kiarolabs-coach/SKILL.md)
- Existing repo README documents hard offline and database rules; original batch implementation stays unchanged.

## State
Documentation-only baseline. Do not treat this file as evidence of implemented/admin-authorised code.
