# Kiarolabs AI Coach — pre-build foundation

Status: PROPOSAL / INACTIVE. No production runtime wiring, migrations, deployment or AI provider calls.

## Goal
One student-facing coach experience across Spelling, Synonyms/WordSprint, Maths, NVR, Grammar and Comprehension. Each selected subject has its own authorised adapter and learning repository. The shared gateway may validate identity, request budgets and response structure but MUST NOT fetch or combine learning records across subject domains.

## Hard stop
The locked LEARNING_INTELLIGENCE_CONTRACT.md prohibits real-time LLM execution. This branch is preparation only. Before enabling live tutoring, request explicit approval: "This is a breaking change and I approve it." Amend that contract narrowly to allow student-initiated lesson-scoped explanations, not autonomous learning changes.

## Reuse decisions
- Retain current ai_manager batch jobs unchanged; they are descriptive offline analytics.
- Borrow **teaching ideas**, not app/database code, from BloomTutor and TutorAI.
- Keep existing optional LLM client as a reference, but do not expose it directly to students.
- Evaluate Instructor/Pydantic for validated structured output; SymPy for Maths; Promptfoo for test suites; Guardrails for optional validation. Do not install dependencies by default.
- NVR must supply authorised image or diagram context; otherwise return a safe unsupported-context response.

## Proposed request boundary
1. Existing membership service authenticates and authorises parent/student, module entitlement and lesson access.
2. Subject-specific existing API/repository constructs minimal lesson/question context. No cross-app reads.
3. Shared model invocation layer receives only this single-domain context, performs child-safety and budget checks.
4. Structured answer is validated before UI display. Coach never grades, persists attempts, changes mastery, adapts difficulty or deletes weak items.
5. On timeout, violation or service failure, provide existing curriculum hint/fallback; learning flow continues.

## V1 tutoring modes
- HINT: small clue, no answer leakage.
- EXPLAIN: age-appropriate concept explanation grounded in verified lesson context.
- MISTAKE: after authoritative grading, explain one error and request an independent retry.

## Minimum release checks
- Subject isolation and no cross-namespace SQL.
- Server-enforced student/lesson authorisation.
- No credentials or child identifiers in model/log payloads unless strictly required and approved.
- NVR visual context validation.
- Prompt injection, self-harm/disallowed content and prompt leakage evaluations.
- Mathematical and subject-factual correctness tests using reviewed questions.
- Per-student rate limits, per-request cost/latency ceilings, stop switch by module.
- App remains usable when AI is offline.

## Known existing-code issues to audit (not patched here)
- The synonym AI repository currently references legacy public.attempts and public.words; don't propagate into the coach.
- Weakness score formula and synonym rollup payload require verification.
- Existing frontend API token logging and password reset endpoint require security review.

## Deliverables in this branch
- Reusable tutoring skill: skills/kiarolabs-coach/SKILL.md
- Source and adoption register: skills/kiarolabs-coach/references/SOURCES.md
- Subject teaching policies: skills/kiarolabs-coach/references/SUBJECTS.md
- Pure standard-library contract scaffold: coach_foundation/contracts.py
- Non-network unit tests: tests/test_coach_foundation.py

Nothing in this branch is imported into ai_manager or deployed. Follow-up implementation needs explicit approval and a repo/API audit.
