# Teacher Assistant — open-source GitHub reuse assessment
Date: 2026-12-18. **Decision: select reusable components and teaching/design patterns, not an external teacher-admin application.** No upstream code copied or dependencies installed.

## Ranked candidates

| Need | GitHub | Repo reported licence | Recommended action |
| --- | --- | --- | --- |
| Structured tool input/output, validation | https://github.com/567-labs/instructor | MIT | HIGH priority: compare to built-in Pydantic/FastAPI response models; select smallest option. |
| Typed tool actions / permission wrappers | https://github.com/pydantic/pydantic-ai | MIT | EVALUATE only as alternative if existing OpenAI client + Pydantic is insufficient. No agent framework by default. |
| Teacher-facing document/PDF source ingestion | https://github.com/docling-project/docling | MIT | DEFER unless authorised uploads/PDF source extraction are in MVP; do not ingest unrelated private student data. |
| Prompt regression and adversarial tests | https://github.com/promptfoo/promptfoo | MIT | HIGH priority dev-only; test unauthorised student access, tool injection, destructive edit requests and answer-key correctness. |
| Multi-step workflow framework | https://github.com/langchain-ai/langgraph | MIT | DEFER: explicit human approval flow can first be deterministic server code, no autonomous graph required. |
| Maths solution verification | https://github.com/sympy/sympy | See upstream LICENSE | HIGH priority for maths/exam draft verification, subject to licence review. |
| Socratic teaching patterns | https://github.com/Li-Evan/BloomTutor | MIT | Reuse ideas, not its course DB, workflow, auth, files or teacher permissions. |
| Grounded study/explanation patterns | https://github.com/yairbarak22/TutorAI | Apache-2.0 | Reuse ideas only; do not import student mastery/history. |

These GitHub project descriptions and licences were inspected during planning; dependency revisions and legal obligations need re-verification before direct code reuse.

## Kiarolabs-specific admin capabilities worth encoding as *skills*
1. `teacher-progress-review`: translate permitted questions into audited, read-only, SINGLE-domain analytics calls; do not produce arbitrary SQL. Return evidence scope and limitations.
2. `course-quality-audit`: check missing/ambiguous hints, content distribution, lesson ordering and answer completeness against subject's canonical CSV/repository contract; produce suggestions only.
3. `lesson-draft-authoring`: draft new or enriched lessons in each subject's existing CSV format; validate and preview; do not overwrite or delete.
4. `exam-paper-builder`: select approved questions; validate answer key, duplicates, difficulty and distribution; produce separate print-ready student and teacher PDFs; no auto-publication.
5. `admin-change-review`: produce before/after diff, validation report and approval manifest; actual modification remains existing authorised ingestion pipeline.

## Explicit non-reuse
- Any open-source natural-language-to-SQL agent: DISALLOWED. The LLM must not invent or execute SQL, and cannot bypass approved repositories.
- Any external teacher platform's own courses/lessons/attempts database: DISALLOWED.
- Autonomous CSV/database edits: DISALLOWED pending separate explicit approval and a compatible ingestion design.
- Cross-subject student summaries derived from raw attempts: DISALLOWED.
- Unrestricted tool execution or broad teacher access by prompt alone: DISALLOWED.

## Pre-build evaluation checklist
- Verify actual admin APIs and permission model (current details unknown).
- Inspect each subject's canonical CSV headers, current ingestion behaviour, question sources, image media and licences.
- Test multi-tenant teacher/student isolation and authorised lesson editing.
- Select output renderer for PDFs only after checking existing code and exact visual requirements.
- Determine whether role-based tool calls need an agent framework; begin with deterministic allowlisted operations.
- Evaluate maintenance, licensing, data handling and prompt-injection risks of each dependency.

## Reuse recommendation
Implement Kiarolabs-specific teacher skills as documented *contracts* first; use Instructor/Pydantic and Promptfoo only where needed. Docling and LangGraph are optional and should not be imported by default. Exam export can be implemented with existing PDF libraries after repository audit. No need for new DB, repo, or autonomous admin framework.
