# DSH runtime reliability implementation plan

> **For agentic workers:** Use superpowers:subagent-driven-development to implement the independent resolver and Windows Job components; the parent integrates the SDK protocol and verifies the complete change.

**Goal:** Eliminate empty-Windows-architecture startup failures and retain a trustworthy exit receipt after fast SDK failures.

**Architecture:** Resolve and validate the pinned runtime before registering a model execution, then pass its absolute path through the public SDK dsh_bin option. A parent-owned Windows Job is joined by the SDK child before a ready/start handshake permits native runtime startup. Cleanup confirms both owner exit and zero active Job processes; legacy uncontained executions retain conservative process-tree reconciliation.

**Tech Stack:** Python 3.13, deepseek-harness-sdk/runtime-bin 0.2.1rc2, asyncio, Windows Job APIs, pytest.

**Spec:** User-approved repair proposal in this conversation: reliable runtime discovery, truthful availability, complete exit confirmation, classified recovery, local-fixture verification, full project restart, then local commit.

## Global constraints

- Preserve unrelated Boss and Hyperspace edits and previously added DSH diagnostics.
- No live research/model calls during verification. Do not resume manually terminated research.
- Do not modify site-packages or infer complete exit solely from a missing PID.
- User explicitly authorized repair, full restart and local commit; no push.
- Work in the existing detached checkout to retain this task's uncommitted diagnostic dependency; separate file ownership prevents conflicts with concurrent work.

## Tasks

- [x] Resolver: add backend/adapters/runtime_resolution.py and tests/unit/test_runtime_resolution.py. Tests must cover missing/empty PROCESSOR variables, cached empty platform.machine, native architecture selection, absent/mismatched binaries and explicit path priority. Return an availability dictionary with a validated dsh_bin or a specific unavailable code. Preserve bundled resource validation and verify the executable version.
- [x] Job ownership: add backend/adapters/runtime_job.py and tests/integration/test_runtime_job.py. Parent creates and retains a named kill-on-close Job; child joins then closes its own handle. Expose active-process query, bounded termination and idempotent close. Real child tests must prove root exit with surviving descendants stays visible until termination.
- [x] SDK integration: change dsh.py and sdk_child.py, add tests/integration/test_sdk_startup_recovery.py. Child emits a matching containment-ready message and waits for start authorization. Before-native failures carry an explicit execution-bound receipt; parent preserves the original diagnostic and only completes Control after valid exit evidence. Retain the existing protection for unknown/uncontained descendants.
- [x] Recovery classification: bounded retries for specific transient startup/transport failures only; configuration errors remain explicit. Add unit regressions for retry bounds and stopped-project gates.
- [x] Review and verify: run new failure-path tests first, implement, rerun affected SDK/Job/recovery tests, independent review, then related broader regression suite. Document runtime selection and exit receipts in README.
- [x] Complete: verify all research is stopped, capture managed identities, stop/start using Hyperspace scripts, confirm new identities and healthy services, then commit only this task's implementation/tests/docs.

## Interface and scope review

| Tasks | Shared boundary | Decision |
| --- | --- | --- |
| Resolver / SDK integration | runtime_availability() result includes dsh_bin | Parent wires the resolver into dsh.py; worker owns only new files. |
| Job / SDK integration | RuntimeJob(name), attach_runtime_job(name), active_processes(), terminate(timeout), close() | Parent owns protocol and persistent exit evidence; worker owns Windows handles. |
| SDK / recovery | Error code plus diagnostics and confirmed exit | No blanket dsh_runtime_error retry and no weakening legacy receipts. |
| Commit / other work | Existing dirty checkout | Stage an explicit file list; leave Boss and deployment work untouched. |

Ruling: execute continuously in the current shared checkout because the approved fix depends on earlier uncommitted diagnostics already deployed from this checkout. User authorization supersedes an additional execution-choice prompt.

## Verification record

- Final related regression suite: 187 passed, one upstream LangChain deprecation warning. Tests use isolated local fixtures; no research or real model requests were started.
- Independent review approved runtime discovery, containment, cancellation races, busy-storage cleanup and Worker restart reconciliation.
- Full managed-service restart verified at 2026-12-02T08:16:36Z: all 17 previous process identities exited; new launcher, bridge, Control, API, Runner and Worker are running. API status is ok, bridge readiness is healthy, and active tasks remain zero.
- Health reports the verified bundled Windows x64 runtime path. All existing research terminal states are preserved, including Red Wine Quality 6.
- Local restart evidence is retained under data/diagnostics/dsh-reliability-restart-{before,after}-20261202.json.