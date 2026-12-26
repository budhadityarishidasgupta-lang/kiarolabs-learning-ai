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
11. G11 — Cost-controlled engineering: maximize verified output per token, without compromising G01–G10, required independent QC, production isolation, acceptance criteria or the 30 December 2026 target. Resume from persistent checkpoints and current HEAD/CI evidence; read only new or task-relevant code; use deterministic tools and existing CI for routine checks, and deeper reasoning when justified. Avoid redundant scans, duplicate work and unproductive retries. Record actual measured token/credit/provider usage when exposed, otherwise mark unknown. No new spend or quota upgrades without separate owner approval. Stop expensive engineering calls after verified milestone completion.

Every cycle must record actual commits or blockers, test evidence, and next task. Scheduler success is not engineering progress. No policy overrides production safety or grants new permissions.

## Founder-approved 26 December 2026 execution directive

- KiaroLabs: every two hours (00:00–22:00, 12 cycles/day) (Europe/Berlin; scheduled cycles, not continuous execution). Routine status notifications remain suppressed; report verified milestone completion or essential decision blockers per the existing notification policy.
- At each run check runner capability, authorized branch HEAD, existing checkpoint, dependencies, tests and acceptance gaps; rank the critical path and select the next approved task: unblock dependencies, deliver acceptance-critical functionality, integrate and regress, independently validate quality/security and verify final acceptance. Maintain current next task and evidence in the existing checkpoint. Defer cosmetic, speculative, unrelated or already solved work.
- After two consecutive unproductive cycles perform root cause analysis and pursue safe alternatives. If deadline risk becomes material, document acceptance gaps and recovery options and escalate only essential decisions, including any needed cadence change. No automatic schedule changes, production merges/deployments, permission changes or extra spend; existing project-specific approvals and restrictions remain binding.
- The 30 December UAT/release target is unchanged. No readiness declaration without passing defined acceptance tests and independent evidence. Do not waive gates to meet the date.
