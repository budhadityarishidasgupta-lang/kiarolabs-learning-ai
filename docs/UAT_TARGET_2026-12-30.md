# Kiarolabs AI — UAT Readiness Target
**Document:** KL-AI-UAT-001  
**Version:** 1.0  
**Decision date:** 2026-12-18  
**Target date:** **2026-12-30 (Europe/Berlin)**  
**Status:** FOUNDER-SET TARGET — NOT A COMPLETION CLAIM

## Definition of "UAT platform ready"
A demonstrable, isolated, non-production environment for the approved dual-role AI MVP:
- Student Coach can demonstrate HINT, EXPLAIN and post-grade MISTAKE interactions using authorised or synthetic lesson context for all six designed subject adapters: SpellingSprint, WordSprint/Synonyms, Maths, NVR, Grammar and Comprehension. Mark incomplete subjects explicitly rather than hiding gaps.
- Teacher Assistant can demonstrate permission-bound student progress Q&A, course-quality suggestions, CSV-compatible lesson/course drafts with preview, and printable exam paper plus separate answer key.
- Role isolation, module-specific data isolation, non-destructive behaviour and AI outage fallback are verified by tests.
- A demo access path or reproducible offline UAT harness is provided, using **only synthetic or explicitly authorised sanitised fixtures**.
- A short UAT script, test evidence, issue register and pass/fail report are available.
- No production systems, production credentials or real student information are used.

## Absolute production gate
[Production Non-Interference Contract](PRODUCTION_NON_INTERFERENCE_CONTRACT.md) supersedes schedule pressure. The deadline never authorises live service changes, production/preview environments connected to production, new live DB tables, migrations, production frontend design changes, default-branch merges, real-time production inference or release. A separate safely isolated environment may be prepared only after its resource, credential and deployment isolation are verified. If such a separate environment requires new billable resources or unapproved configuration, pause and seek founder approval.

## Compressed milestone plan
| Deadline | Milestone | Evidence expected |
| --- | --- | --- |
| 2026-12-19 | M0: Reconfirm source baseline; inspect testability and available current learning interfaces | Audit notes, inventory of verified APIs/schemas, no invented endpoints |
| 2026-12-21 | M1: Complete offline shared request/response and teacher tool-boundary contracts | Passing local/synthetic tests and exact GitHub commits |
| 2026-12-23 | M2: Prepare six subject evaluation fixtures and subject-specific coaching flows | Evidence of coverage, accuracy/answer-leakage tests |
| 2026-12-26 | M3: Teacher read-only demonstration and authoring/exam export prototype with synthetic fixtures | Demonstrable draft flow, CSV validation and PDF preview QA |
| 2026-12-28 | M4: Integration and UAT hardening in isolated environment only | Cross-role denial tests, crash/failure handling, defect report |
| **2026-12-30** | **M5: UAT platform readiness review** | Demo instructions, known limitations, go/no-go checklist and founder testing handoff |

Dates are targets. Report **AT RISK** if a milestone depends on unavailable infrastructure, approval, data schemas, credentials, or tools. Do not silently downgrade functional scope or claim an offline contract scaffold is a live platform.

## Daily reporting rules
Morning: list named tasks, exact intended outcomes, validation criteria, blockers and next gate. Evening: reconcile each morning task against verified commits, executed tests and demo artefacts as DONE / PARTIAL / BLOCKED / NOT STARTED; report estimated readiness and remaining critical path. Use current date and explicit **30 December 2026** target in every report. If no engineering occurred, say so plainly.

## Founder decisions deferred until required
Commercial access and usage limits remain parked. Founder intervention is required only for essential environment/security/contract permissions and eventual UAT acceptance. Current real-time AI contract remains locked; any real-time UAT requiring contract amendment must not proceed without explicit qualifying approval. Offline simulated UAT may proceed safely.

## Source contracts
- [Dual-role AI product baseline](DUAL_ROLE_AI_MVP_BASELINE.md)
- [Production Non-Interference Contract](PRODUCTION_NON_INTERFERENCE_CONTRACT.md)
- [Existing AI technical foundation](AI_COACH_FOUNDATION.md)
