# Simplify Agent Contracts Implementation Plan

> For agentic workers: use the established implementation and review workflow; keep each stage independently testable and commit it separately.

**Goal:** Remove clearly redundant agent fields and their declaration-only checks on branch `simplify`.

**Architecture:** Keep scientific decisions in existing narrative fields and keep executable actions, resource parameters, evidence snapshots and runtime fences structured. Preserve historical records and tolerate old response fields through the existing extra-field policy.

**Tech Stack:** Python, Pydantic, LangGraph, FastAPI, React/TypeScript, pytest and Node tests.

**Spec:** The approved analysis in this chat: implement the unambiguous simplifications first, with incremental local commits.

## Constraints

- Work on the requested `simplify` branch in the current checkout.
- Preserve pre-existing untracked deployment and Hyperspace files.
- Do not change ExperimentSpec's scientific plan representation, discussion voting rules, runtime fencing, resource scheduling, or evidence ownership.
- Keep `scientific_observation`, executable actions and actual source references.
- No external model calls, push, merge, or history rewriting.
- Regenerate exported schemas with `.venv/Scripts/python.exe scripts/export_contracts.py` after contract changes.

## Stage 1: Narrative response fields

Files: `packages/contracts/research.py`, affected exported schemas, `backend/adapters/demo.py`, `packages/prompts/roles.py`, focused contract tests.

- Remove `Implementation.dependencies`.
- Remove `ResourceAdvice.reason`, `MonitorDecision.rationale/limitations`, `RunAssessment.rationale/proposed_changes`, `StageReport.evidence_ids/limitations`.
- Preserve all explanations, limitations and report citations in `content_markdown`, including the Demo's actual content.
- Keep early-stop rule selection and existing assessment actions unchanged.
- Before editing production, verify these useful minimal payloads currently fail validation:

```python
ResourceAdvice.model_validate({"content_markdown": "Queue in arrival order.", "priority": 0})
StageReport.model_validate({"title": "Report", "content_markdown": "Evidence and limitations."})
```

- Validate minimal and legacy response payloads, monitor behavior, output metadata and the demo workflow. Commit the whole stage.

## Stage 2: Remove configuration echoes

Files: `packages/contracts/research.py`, `backend/graphs/engine.py`, `backend/graphs/decomposition.py`, `backend/adapters/demo.py`, `packages/prompts/roles.py`, relevant tests and Implementation schema.

- Replace the configuration-correction integration test with an implementation whose legacy `actual_config` disagrees with the frozen plan.
- Expect one code turn, normal source persistence and Organizer handoff, and an unchanged frozen plan. Observe the regression fail first.
- Remove `actual_config`, `assert_spec_unchanged`, the dedicated config repair/design-deadlock branch and the submission's echo.
- Remove generated config echoes from decomposition invariants and Demo. Preserve original role, source paths, code hash and plan binding.
- Check recovery still rejects invalid source paths and entrypoints. Run implementation, recovery, memory and workflow checks. Commit.

## Stage 3: Recovery contracts

Files: `packages/contracts/research.py`, `backend/graphs/arbitration.py`, `backend/graphs/decomposition.py`, `backend/graphs/engine.py`, `backend/adapters/demo.py`, `packages/prompts/roles.py`, affected schemas and recovery tests.

- Remove unused `DecompositionPart.input_refs`, `DecompositionPlan.acceptance_checks`, `RepairOutputDecision.source_fields`, `GodDecisionBase.unresolved_issue_ids`.
- Bind decomposition roles using the already persisted original role instead of requiring per-part `target_role` declarations.
- Merge request-revision `allowed_changes/acceptance_checks` into `instructions`; retain old saved constraints when resuming historical decisions.
- Keep DAG, merge order, schema, output ownership, evidence and role authorization checks.
- Exercise a real split/merge and a revision handoff without the removed fields; validate legacy saved shapes remain resumable. Commit.

## Stage 4: Unused resource profile

Files owned by the parallel worker: `apps/api/main.py`, `apps/web/src/NewResearch.tsx`, `backend/persistence/store.py` (resource profile only), related config tests.

- Remove the ineffective `resource_profile_id` from new project configuration and history import/export.
- Continue accepting old saved/request data without introducing a new profile mechanism.
- Keep real resources, concurrency and runtime configuration unchanged.
- Run API/config tests and frontend build. Review and commit this stage independently.

## Final verification

- Run the relevant unit, contract and integration suite, then the full Python suite if the local runtime supports it.
- Run frontend build and Node tests covering any changed UI contracts.
- Obtain an independent diff review and resolve substantive findings.
- Update README with current minimal output contracts and trust boundary.
- Verify commit history, schema exports and remaining worktree state; report exact tests and commits.

## Implementation record

- `3a43a55`: narrative output contracts, prompts, Demo and minimal-response regressions. Relevant suite: 53 passed.
- `b6cb5ea`: remove configuration echoes and their correction branch. Preserve replay of already completed legacy corrections, including schema-repair and truncation retry turns. Relevant suite: 53 passed; subsequent replay regressions: 9 passed.
- `aa93bed`: remove the unused resource profile from the API, UI and new snapshots, while retaining old-request idempotency. Worker checks: 82 passed and frontend build passed. Independent API rerun: 41 passed.
- Recovery cleanup: remove unused fields and merge revision requirements into instructions. Preserve original child identity, historical resume tokens, identity-scoped part reuse and raw saved finish-decision hashes. Focused regression suite: 64 passed.
- Independent reviews found no remaining issues in the first three commits or the recovery cleanup above. A separate compatibility review reproduced old StageReport recovery failing because the output schema hash changed. The follow-up preserves exact historical failure/arbitration identities using verified snapshots and a manifest of the specific retired schema versions. Old split paths use the verified historical schema; final outputs still pass current contracts and business validation. Three real restart regressions (split, decided repair, decided revision) failed before the fix and passed afterward; independent re-review found no remaining issues.
- Node regression suite: 34 passed across history, conversations, votes, God messages, streams, timeline and Watch Dog tooling.
- Full Python regression suite: 770 passed (five dependency deprecation warnings). This run began before the schema-compatibility follow-up; the final patch is additionally covered by focused reruns recorded below. All 45 current model exports were compared with their saved JSON schemas and matched.
- Final API, legacy implementation replay, minimal agent responses and current demo workflow rerun: 63 passed (three dependency warnings).
- Recovery cleanup and schema-upgrade suite: 74 passed; after the final request/snapshot binding checks, the affected schema/arbitration subset passed all 29 tests. The additional legacy discussion/vote/evidence suite passed 50 tests.

The complete scientific plan representation, discussion voting rules and stop-rule selection remain outside this first simplification batch.
