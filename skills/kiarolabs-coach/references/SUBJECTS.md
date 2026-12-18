# Subject coaching policies — design artefact

Each module owns its own authenticated question-context adapter and its own learning repository. The common coach has no cross-domain learning-query capability. Actual endpoint names, source columns and UI paths are UNKNOWN until audited.

| Subject | Allowed instructional pattern | Mandatory verification | Never do |
| --- | --- | --- | --- |
| SpellingSprint | Syllable/pattern clue, phoneme distinction, contextual word use | Lesson word and existing canonical hint | Rewrite spelling attempts; deduplicate across lessons |
| WordSprint/Synonyms | Compare word meanings, register and sentence usage | Authoritative question and accepted options/context | Query public legacy attempts/words or spelling tables |
| MathSprint | Ask for next operation, explain an operation, discuss verified error | Deterministic check where applicable; authoritative grader | Replace scorer or fabricate numerical results |
| NVRSprint | Describe visual transformations and elimination method | Verified actual rendered diagram or image and official question context | Guess image features from an ID or caption |
| GrammarSprint | Identify grammar rule and guide correction | Approved grammar example and its intended answer/rule | Mark an attempt correct/incorrect itself |
| ComprehensionSprint | Locate evidence in authorised passage; guide inference | Exact student-visible passage and question | Invent passage facts or quote unseen source |

## Shared output checks
- Only one app and one lesson per request.
- HINT must avoid the final answer and direct option labels.
- MISTAKE mode requires the authoritative grading result; never infer correctness from the LLM alone.
- Unavailable context -> graceful refusal/fallback.
- No student identity, raw unrelated attempts, passwords or payment data sent to model.
- Feedback and troubleshooting logs should default to redacted metadata, not transcript retention.

## Initial offline evaluation examples (not answer keys)
- Spelling: repeated word in two lessons must remain distinct.
- Synonyms: similar meanings with multiple plausible choices need source-specific disambiguation.
- Maths: fractions with equivalent forms; do not mark a valid equivalent wrong.
- NVR: rotated shapes with and without image; no image -> no visual claim.
- Grammar: ambiguous pronoun or tense context; do not invent implied speaker intent.
- Comprehension: answer must be supported by supplied passage, not outside facts.

## Coaching rollout
One consistent UI and control plane, with separate tests and enablement by subject. Release modules only on individual quality, safety and privacy sign-off.
