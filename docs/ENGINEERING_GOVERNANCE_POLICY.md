# Engineering Governance Policy

Status: mandatory, founder-approved, non-negotiable. English only. Existing production non-interference contract and platform invariants remain binding.

1. G01 — Capability validation: prove runner capability before relying on it.
2. G02 — Requirements preservation: changing one requirement must not silently change another.
3. G03 — Evidence-based progress: no completion claims without verifiable artifacts.
4. G04 — Persistent continuity: save current state and next task in GitHub.
5. G05 — Independent QC: verify implementation separately from development claims.
6. G06 — Stall detection: two consecutive unproductive cycles trigger root-cause analysis.
7. G07 — Automatic recovery: select an alternative safe implementation path when blocked.
8. G08 — Production protection: verify isolation before executable changes.
9. G09 — Release governance: no UAT readiness declaration without passing acceptance tests.
10. G10 — Founder escalation: involve founder only for essential decisions or permissions.

Every cycle must record actual commits or blockers, test evidence, and next task. Scheduler success is not engineering progress. No policy overrides production safety or grants new permissions.
