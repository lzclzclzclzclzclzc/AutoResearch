# AutoResearch

## Overview

AutoResearch is a local automated research workbench. AI team members collaborate on research exploration, design review, implementation, experiment verification, and report writing. Follow discussions, votes, progress, evidence, and historical runs in the web interface. Light and dark themes follow your system preference initially; an explicit selection is saved in your browser.

Each project runs one or more research tracks under a shared deadline:

- **Exploration and Critic** compare approaches and review experiment plans. Ending a discussion requires unanimous approval of the deliverable and agreement on the next step. After three failed ending votes, **God** produces the final deliverable and handoff.
- **Implementation and Verify** turn approved plans into code and review actual experiment results against the plan.
- **Boss** coordinates tracks, changes directions, maintains shared knowledge, and requests reports. **Organizer** coordinates machine resources, while **Paper** writes reports from frozen evidence snapshots.
- **Watchdog** independently checks for stalled work and can diagnose and repair recoverable execution problems. Its inspections and actions appear in the organization graph.

The application combines a **React web interface**, **FastAPI backend**, and **LangGraph worker**. An independent **Control Supervisor** handles execution permissions and immediate termination; the **Runner** supervises experiment processes. SQLite stores project state, messages, and workflow checkpoints. Files, logs, and evidence remain in the local `data/` directory by default. Live research uses the DeepSeek API through the official DSH SDK and runtime. Explicitly selected demo mode uses scripted agent responses and is not a source of research conclusions.

Formal experiments run through Organizer and Runner with resource authorization, logs, and retained artifacts. Light CPU analysis runs ordinary Python, including imports and subprocesses, with a one-core CPU budget and a **512 MiB limit for the entire process tree** on Windows. Each call has a writable workspace; role policy permits only read access to the supplied data directory. These file-access rules are instructions, not an operating-system filesystem sandbox. Larger jobs belong in the formal experiment workflow.

Reports preserve failed and negative results as well as successful evidence, and can describe an intermediate stage without completed experiments. Normal project completion waits for all tracks to finish, active tasks to settle, and a report to be published. If no Paper task exists, the system schedules one automatically when Boss ends the project or all tracks finish. An existing Paper task without a published report blocks completion until recovered; already completed projects are not reopened.

Watchdog inspects projects at a configurable interval, **10 minutes** by default, without calling a model for healthy tracks or normal waits. Confirmed stalls can trigger corrective instructions, task recovery, missing-task restoration, handoff redelivery, or experiment-state reconciliation. It preserves history and evidence, requires proof that an old execution exited before replacing it, and marks a repair only after later inspections observe progress. Watchdog uses DSH's `danger-full-access` mode and native local tools to read and modify local code and research records; run it under a Windows account whose access you intend to grant. Recovery respects pause, termination, direction changes, and the original deadline, and cannot supply missing external data or credentials.

## Deployment

Requirements: Windows x64, Git, x64 Python **3.12+** (**3.13 tested**), Node.js **22.12+**, and [uv](https://docs.astral.sh/uv/).

Run in PowerShell:

```powershell
git clone --branch release --single-branch https://github.com/lzclzclzclzclzclzc/AutoResearch.git
cd AutoResearch
powershell -ExecutionPolicy Bypass -File scripts/setup.ps1
powershell -ExecutionPolicy Bypass -File start.ps1
```

Setup installs the backend dependencies and official DSH runtime, then builds the frontend. For subsequent launches, run `start.ps1`; no separate frontend server is needed. If the initial runtime download times out, set `$env:UV_HTTP_TIMEOUT='300'` and rerun setup.

Open the [local workbench](http://127.0.0.1:8000):

1. Save your DeepSeek API key in **Model and credentials** and test the connection. A successful connection test verifies basic access, not an entire research workflow.
2. Configure the **Research team**, including tracks, members, reporting interval, and total runtime; check the available computing resources.
3. Create a research task with its question, constraints, and existing data or code directory. Follow its discussions, experiments, evidence, and reports in the workbench.

Services listen on localhost only. Default ports are `8000` (web/API), `8766` (Control), and `8767` (Runner). Ports must be distinct and available. Change ports or the data directory with:

```powershell
powershell -ExecutionPolicy Bypass -File start.ps1 --port 8080 --control-port 8866 --runner-port 8867 --data-dir D:/ResearchData --no-browser
```

Repeat custom arguments on later launches, including after upgrades; the launcher does not save them.

**Stopping and upgrading:** `Ctrl+C` stops the services and terminates active research. Pause prevents new work at safe boundaries while active experiments remain monitored; the project clock continues during pauses, queueing, and restart gaps. A Control restart invalidates old execution permissions and isolates unfinished projects. Terminated or expired research requires a new project to continue. Schedule upgrades accordingly: stop the launcher, back up the **entire data directory**, update the `release` checkout with `git pull --ff-only`, rerun `scripts/setup.ps1`, and launch again. Preserve databases, checkpoints, artifacts, and control records together.

**Credentials:** Keys are encrypted for the current Windows user. Configure them again after moving to another account or machine. Existing projects retain their frozen model configuration; replacing a key requires explicitly rebinding the project's credential version through its recovery controls.

**Startup diagnostics:** Runner may take time to recover historical work. The launcher keeps Control and the API available, continues checking Runner readiness, and starts the missing Worker once Runner is ready. An exited Worker is restarted with backoff and reconciles execution state before scheduling new work. Check the [default-port health endpoint](http://127.0.0.1:8000/api/health), substituting your web/API port if changed, and `control.log`, `api.log`, `runner.log`, and `worker.log` in your data directory. Health reports `degraded` for database or Control failures, incomplete control records, or a missing, invalid, or stale Worker heartbeat. Keep manual diagnostics and backups outside `data/control/`; this directory is reserved for application control records, and unrelated JSON files can close execution admission. Do not delete stop records to force a restart.

This branch contains runtime sources and deployment/build dependencies. Its README is maintained separately for deployment users.
