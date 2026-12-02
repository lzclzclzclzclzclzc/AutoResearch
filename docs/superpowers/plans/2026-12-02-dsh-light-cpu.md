# DSH Light CPU Implementation Plan

> **For agentic workers:** Use test-driven implementation, focused component review, then review the integrated protocol before committing.

**Goal:** Execute model-facing run_light_cpu through the existing DSH runtime without holding an HTTP response open for the duration of Python execution.

**Architecture:** DSH subprocess owns process startup, waiting and termination. A trusted Python bootstrap applies the existing resource limits before executing user code. Runner retains durable admission, evidence preparation, stop gates and result registration through bounded prepare/status/claim/complete/cancel requests.

**Tech Stack:** DSH 0.2.1-rc.2, dependency-free JavaScript plugin, Python, SQLite, Windows Job Objects.

**Spec:** [Observed timeout problem](../../NODE-FETCH-TIMEOUT-AND-LIGHT-CPU.md), plus the DSH reuse decision approved in this task.

## Global constraints

- Preserve the model tool name, code/evidence_ids arguments and final scientific result envelope.
- Preserve Verify evidence requirements, 512 MiB admission and Windows memory limit, one-core-equivalent CPU cap, filtered environment and per-call workspaces.
- No native shell tools are broadly enabled; the research plugin calls the DSH subprocess service.
- Persist execution identity before authorizing launch; stable call identity and content binding prevent transport retries from launching twice.
- Only launch owner receives argv/cwd/env. Missing exit proof keeps reservations held.
- Runner restart is not evidence that a DSH-owned process exited.
- Preparation and artifact publication run outside HTTP request waits. Final result requires completed artifact publication and Control acknowledgement.
- Changes to other research tools, deployment, online experiments and pushing commits are out of scope.

## Protocol

The plugin posts name=run_light_cpu, original arguments and call_id, with an internal top-level operation. Gateway derives research, agent, role, parent identity and execution_id from its capability. operation is not a model parameter.

- prepare: durable admission and asynchronous evidence/workspace preparation.
- status: observe preparation, cancellation and publication; available for cleanup after stop.
- claim: bind one launch_token to the prepared execution and return its DSH spawn descriptor.
- complete: record nullable exit_code, process_tree_exited, cancelled and optional error; asynchronous artifact publication follows verified cleanup.
- cancel: persist cancellation, including cancellation that races preparation.

Responses expose execution_id, state, ready_to_spawn, owns_launch, stop_requested, result_ready, deadline_at, optional spawn and final result. Unknown launch outcome must not imply permission to launch again. The child bootstrap establishes limits and a local identity receipt before waiting for a Runner-authorized launch gate.

## Tasks

1. **Durable protocol:** modify backend/runtime/light_cpu.py and runner.py; use a focused module for DSH-owned job state. Test preparation concurrency, duplicate claims, stop races, lost completion acknowledgement, recovery with a living SDK owner and output publication. Preserve legacy Runner entry points for existing direct callers.
2. **Trusted bootstrap:** add backend/runtime/light_cpu_dsh_child.py, reusing Windows declarations from processes.py. Apply limits before research code, redirect full stdout/stderr to the registered log, publish identity and wait for authorization, run the existing numeric child in the same process. Test expired/missing gates, single-use launch and actual Windows limits.
3. **DSH plugin:** add packages/dsh-plugin-research/light-cpu.js; route only run_light_cpu through it. Use short retryable control requests, one spawn, sanitized environment, native done/terminate/waitForExit, bounded cancellation cleanup and durable completion retry. Test response loss, cancellation and uncertain process cleanup with Node boundary fixtures.
4. **Gateway and integration:** bind protocol metadata to capability; allow only observation/cleanup operations after stop; include the new plugin file in its bundle. Exercise the actual pinned SDK/runtime with a local model fixture, including a computation longer than 310 seconds.
5. **Review and commit:** run focused tests then related regressions; review process ownership, cancellation and persistence across all components. Commit only this implementation, its tests and this plan.

## Execution notes

- Work in the supplied checkout; leave unrelated untracked files untouched and stage explicit task paths only.
- Components have disjoint file ownership so backend, bootstrap and plugin work can proceed concurrently; protocol changes are coordinated before integration.
- Tests use temporary local projects and local model fixtures, with no real model credentials or running research projects.

## Implemented behavior and verification

- Model arguments and final result stay unchanged; the plugin uses DSH subprocess directly and leaves native shell/job tool access policies unchanged. No additional generic job manager is introduced.
- Short requests have a 10-second whole-exchange timeout and at most three attempts; the Gateway-to-Runner request timeout is eight seconds. Successful result publication polls until the owning execution is cancelled, without an arbitrary overall HTTP/publication timeout. Failure cleanup has its own bounded lifetime.
- One launch token owns the native spawn. A never-launched cancellation tombstone prevents a delayed prepare from admitting work. A lost claim acknowledgement can still be closed with that token's no-spawn receipt.
- Runner restart retains DSH process ownership. Graceful shutdown drains local evidence/publication workers before releasing Runner ownership; it does not declare native calculations dead merely because Runner restarted.
- Windows quota and process-tree tests cover aggregate descendant memory, CPU cap, non-inherited Job handle, normal exit, abrupt exit and nested owner Jobs. POSIX remains a development backend with per-process RLIMIT_AS and affinity, not aggregate memory enforcement.
- The real DSH fixture confirms native process ancestry, a single execution, registered output artifacts, and project-stop cleanup of a calculation and its descendant. A 311-second calculation passed in 322.85 seconds end to end. The model endpoint was local; no external model was called.

To repeat the long smoke on Windows, select a new temporary test directory for each run:

```powershell
$env:NO_PROXY = '127.0.0.1,localhost'
$env:AUTORESEARCH_TEST_LIGHT_SECONDS = '311'
.\.venv\Scripts\python.exe -m pytest tests/integration/test_sdk_fixture.py::test_official_full_sdk_tools_stream_resume_and_dedup -q -p no:cacheprovider --basetemp .test-data/light-long-smoke-new
Remove-Item Env:AUTORESEARCH_TEST_LIGHT_SECONDS
```

Default test duration uses a short computation through the same runtime and protocol. The legacy Runner execution API remains for direct callers and its existing recovery tests; model tools use only the new protocol.
