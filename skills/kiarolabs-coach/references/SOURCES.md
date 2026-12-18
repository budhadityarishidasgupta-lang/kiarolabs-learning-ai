# External source review and reuse register (2026-12-18)

Only techniques and architecture ideas were adapted. No third-party source files or prompt text were copied. Licences are observations from GitHub and must be rechecked at dependency adoption.

| Upstream | Link | GitHub reported licence | Useful ideas | Decision |
| --- | --- | --- | --- | --- |
| BloomTutor | https://github.com/Li-Evan/BloomTutor | MIT | Socratic questioning; feedback and learning checks. Inspected skills/bloom-tutor/SKILL.md and skills/learn-feynman/SKILL.md. | Adapt behaviour; do NOT import its course generator, learner log, DB, mandatory Chinese-only instructions or external auth. |
| TutorAI | https://github.com/yairbarak22/TutorAI | Apache-2.0 | Tutor asks before telling; grounded explanations; SymPy verification. Reviewed README. | Adapt teaching and evaluation patterns only; no mastery/history engine. |
| Instructor | https://github.com/567-labs/instructor | MIT | Typed output and validation | Candidate optional dependency after spike. |
| Pydantic AI | https://github.com/pydantic/pydantic-ai | MIT | Typed provider abstraction | Alternative to Instructor; avoid adopting both without need. |
| SymPy | https://github.com/sympy/sympy | See upstream licence file | Exact symbolic maths validation | Consider for MathSprint only. |
| Promptfoo | https://github.com/promptfoo/promptfoo | MIT | Prompt regression and red-team evaluation | Candidate dev-only tooling, no runtime dependency. |
| Guardrails AI | https://github.com/guardrails-ai/guardrails | Apache-2.0 | Output guards | Optional; benchmark overhead and safety effectiveness. |
| Langfuse | https://github.com/langfuse/langfuse | Licence requires detailed review | Cost/latency observability | Defer self-hosting; use existing logs initially. |

## Upstream skills versus Kiarolabs
BloomTutor's actual tutor skill is written for a Chinese-language, single-user, document-syllabus workflow and is not drop-in compatible with Kiarolabs's fixed CSV curriculum, student accounts, app isolation, or lesson attempt rules. The Kiarolabs skill is an independently authored, English-language, lesson-scoped interpretation of selected pedagogical patterns, not a verbatim extraction.

## Adoption checklist
1. Reopen exact upstream source revision and LICENSE.
2. Review dependencies, security advisories, maintenance and third-party data movement.
3. Record copied files and required attribution if any source code is later adopted.
4. Confirm changes remain additive and app-local.
5. Obtain approval for live real-time inference separately.
