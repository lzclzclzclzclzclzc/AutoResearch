"""Independent project inspections and auditable, fenced online recovery."""
from __future__ import annotations

import asyncio
import json
import secrets
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

from pydantic import Field

from backend.adapters.dsh import ResearchStopped, RuntimeBlocked
from packages.contracts.research import Contract, digest


class WatchdogAction(Contract):
    action: Literal['inject_prompt', 'resume_task', 'restore_line_task', 'redeliver_handoff', 'reconcile_run']
    target_id: str
    content_markdown: str = ''


class WatchdogDecision(Contract):
    content_markdown: str = Field(min_length=1)
    actions: list[WatchdogAction] = Field(default_factory=list)


WATCHDOG_PROMPT = """你是独立的 Watch Dog。程序已发现一条研究线没有有效活动步骤，下面只提供定位线索和本地路径。请使用本地文件、搜索和命令工具自行调查原因，按需读取数据库、事件、会话、日志、代码和执行现场，再在线修复。
本地工具允许读写当前仓库与当前 data_dir（禁止访问 credentials/ 与 control/），仅允许只读访问 input_dir；不得读写作用域外路径或凭据。
business.sqlite 的 documents 表保存 kind/id/research_id/data(JSON)，events 和 messages 表保存事件和消息。可读取仓库里的 Store、Runner 和图执行代码了解记录及恢复接口。查询当前项目和方向，写入业务数据时优先复用现有事务及幂等操作。
五种修复动作可通过 apply_watchdog_action 使用，也可用本地工具采取其他合适的修复方式。注入提示和恢复任务的 target_id 是原任务ID；重建丢失任务用研究线ID，补送交接用outbox ID，同步运行用run ID。结合实际记录说明原因、动作和验证结果，保留原票和真实实验历史。用户停止、暂停、总截止时间及方向失效优先。
返回指定 JSON。actions 可为空，正文说明调查结果、本地工具已做的修复及待补条件。"""


def clock_time():
    return datetime.now(timezone.utc)


def parse_time(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')) if value else None


class WatchdogService:
    def __init__(self, engine, clock=clock_time):
        self.engine, self.store = engine, engine.store
        self.control, self.runner, self.clock = engine.control, engine.runner, clock
        self.active = {}

    def allowed(self, project):
        return project['status'] in {'running', 'blocked'} and not project.get('stop_reason') and (
                parse_time(project.get('deadline_at')) is not None and parse_time(project['deadline_at']) > self.clock())

    def diagnostic_context(self, project, event):
        line = self.store.get('line', project['id'] + ':' + event['line_id']) or {}
        root = self.store.data_dir
        observation = event.get('observation', {})
        return {'location': {'event_id': event['id'], 'research_id': project['id'],
            'project_title': project.get('title'), 'project_status': project['status'],
            'project_error': project.get('error'), 'line_id': event['line_id'],
            'direction_epoch': event['direction_epoch'], 'cycle_id': event.get('cycle_id'),
            'spec_id': line.get('active_spec_id'), 'deadline_at': project.get('deadline_at'),
            'phase': line.get('phase'), 'reason': observation.get('reason'),
            'tasks': observation.get('tasks', []), 'outbox_ids': observation.get('outboxes', []),
            'run_ids': [run.get('experiment_run_id', run.get('id')) for run in observation.get('runs', [])]},
            'paths': {'repository': str(Path(__file__).resolve().parents[2]),
                'data_dir': str(root), 'business_db': str(self.store.path),
                'checkpoints_db': str(root / 'checkpoints.sqlite'),
                'project_dir': str(root / 'projects' / project['id']),
                'input_dir': project.get('workspace_path'), 'python': sys.executable}}

    @staticmethod
    def _current_scope(item, line):
        if item.get('direction_epoch') is not None and item['direction_epoch'] != line['direction_epoch']:
            return False
        if item.get('cycle_id') is not None and item['cycle_id'] != line.get('cycle_id'):
            return False
        current_spec = line.get('active_spec_id')
        if current_spec and item.get('spec_id') != current_spec:
            return False
        # Legacy Runner records bind a spec rather than copying direction and
        # cycle. The line's frozen spec is the equivalent trusted scope binding.
        if line.get('cycle_id') and item.get('cycle_id') is None and not (current_spec and item.get('spec_id') == current_spec):
            return False
        return True

    @staticmethod
    def _same_run_identity(previous, current):
        return all(previous.get(key) is None or current.get(key) == previous[key] for key in
            ('research_id', 'line_id', 'experiment_run_id', 'allocation_id', 'start_operation_id', 'spec_id', 'code_version'))

    @staticmethod
    def _is_external_memory_starved(allocation, resources):
        if allocation.get('state') != 'queued':
            return False
        if allocation.get('queue_reason') == 'external_memory_pressure':
            return True
        capacity = resources.get('capacity') or {}
        allocatable_cap = capacity.get('allocatable_memory_bytes', resources.get('allocatable_memory_bytes'))
        held_memory = capacity.get('held_memory_bytes', resources.get('held_memory_bytes'))
        requested = allocation.get('memory_bytes')
        if requested is None:
            return False
        requested_bytes = int(requested)
        if allocatable_cap is None and capacity.get('memory_total_bytes') is not None:
            from backend.runtime.runner_resources import HELD, TERMINAL, allocatable_memory_cap
            if held_memory is None:
                held_memory = sum(
                    int(item.get('memory_bytes') or 0)
                    for item in resources.get('allocations', [])
                    if item.get('state') in HELD
                ) + sum(
                    int(job.get('memory_bytes') or 0)
                    for job in resources.get('light_cpu', [])
                    if job.get('state') not in TERMINAL
                )
            allocatable_cap = allocatable_memory_cap(capacity, int(held_memory))
        if allocatable_cap is not None and requested_bytes > int(allocatable_cap):
            return True
        if held_memory is not None and int(held_memory) <= 0:
            return True
        return False

    def inspect(self, project, line, active_tasks, runner_state, resources):
        rid, lid = project['id'], line['line_id']
        if line.get('finish_requested') or line.get('phase') == 'completed':
            return {'state': 'skip'}
        tasks = [t for t in self.store.list('task', rid) if t['kind'] != 'watchdog' and (
            t['kind'] in {'boss', 'organizer', 'supervisor'} or
            t.get('payload', {}).get('line_id') == lid and
            t['payload'].get('direction_epoch', line['direction_epoch']) == line['direction_epoch'] and
            t['payload'].get('cycle_id', line.get('cycle_id')) == line.get('cycle_id'))]
        live_tasks = [t for t in tasks if t['id'] in active_tasks]
        if live_tasks:
            return {'state': 'active', 'task_ids': [t['id'] for t in live_tasks]}
        for execution in self.store.list('execution', rid):
            agent = execution.get('agent_id', '')
            if execution.get('status') not in {'running', 'registered'} or not (agent == 'organizer' or agent.startswith('boss/')):
                continue
            owned = any(execution.get('task_id', '').startswith(task_id) for task_id in active_tasks)
            if execution.get('pid'):
                import psutil
                try:
                    owned = abs(psutil.Process(execution['pid']).create_time() - execution.get('pid_create_time', -1)) < .1
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    owned = False
            if owned:
                return {'state': 'active', 'shared_execution_id': execution['id']}
        runs = [r for r in runner_state.get('runs', []) if r.get('research_id') == rid and r.get('line_id') == lid
                and self._current_scope(r, line)
                and r.get('state') in {'starting', 'running', 'registered', 'reconciling', 'unknown'}]
        unresolved = []
        for index, run in enumerate(runs):
            if run.get('state') not in {'unknown', 'reconciling'}:
                continue
            run_id = run.get('experiment_run_id', run.get('id'))
            try:
                receipt = self.runner.status(run_id) if run_id else {}
            except Exception:
                receipt = {}
            if receipt and self._same_run_identity(run, receipt) and receipt.get('state') not in {None, 'unknown', 'reconciling'}:
                runs[index] = receipt
                if self.store.get('run', run_id):
                    self.store.put('run', run_id, receipt, rid)
            else:
                unresolved.append(run)
        if unresolved:
            # An unknown process is never healthy and never authorizes a new
            # run. Persist the blockage so diagnosis can inspect the receipts.
            return {'state': 'stalled', 'reason': 'runner_exit_unconfirmed', 'runs': unresolved,
                'line_phase': line.get('phase')}
        runs = [run for run in runs if run.get('state') in {'starting', 'running', 'registered'}]
        if runs:
            return {'state': 'active', 'runs': runs}
        allocations = [a for a in resources.get('allocations', []) if a.get('research_id') == rid and a.get('line_id') == lid
                       and self._current_scope(a, line)
                       and a.get('state') in {'queued', 'granted', 'starting'}]
        waiting_allocations = [a for a in allocations if not self._is_external_memory_starved(a, resources)]
        starved_allocations = [a for a in allocations if self._is_external_memory_starved(a, resources)]
        if waiting_allocations:
            return {'state': 'waiting_resources', 'allocations': [a['allocation_id'] for a in waiting_allocations]}
        for task in tasks:
            if task['status'] == 'retry_wait' and parse_time(task.get('retry_not_before')) and parse_time(task['retry_not_before']) > self.clock():
                return {'state': 'waiting_retry', 'until': task['retry_not_before']}
            if task['status'] == 'waiting_recovery':
                wait = self.store.get('recovery_wait', task.get('resume_token', '')) or {}
                dependency = self.store.get('dependency_wait', wait.get('dependency_wait_id', '')) or {}
                evidence = self.store.get('recovery_evidence', wait.get('evidence_job_id', '')) or {}
                plan = self.store.get('decomposition_plan', wait.get('plan_id', '')) or {}
                children = [t for t in self.store.list('task', rid) if t.get('payload', {}).get('parent_task_id') == task['id'] or
                    t['id'] in {dependency.get('boss_task_id'), evidence.get('child_task_id')} or
                    t.get('payload', {}).get('plan_id') == plan.get('id', '__missing__') or
                    t.get('payload', {}).get('line_id') in dependency.get('dependency_line_ids', [])]
                if any(t['id'] in active_tasks for t in children):
                    return {'state': 'waiting_dependency', 'task_id': task['id']}
        for outbox in self.store.list('outbox', rid):
            attempted = parse_time(outbox.get('dispatch_attempted_at'))
            if outbox.get('status') == 'pending' and attempted and self.clock() - attempted < timedelta(seconds=30):
                cycle = self.store.get('cycle', outbox.get('payload', {}).get('cycle_id', '')) or {}
                if cycle.get('line_id') == lid:
                    return {'state': 'delivering', 'outbox_id': outbox['id']}
        # A pending/running label alone does not establish activity. The Worker
        # gets another scheduling pass before the second independent inspection.
        reason = 'external_memory_starvation' if starved_allocations else 'no_live_step'
        observation = {'state': 'stalled', 'reason': reason, 'tasks': [
            {key: t.get(key) for key in ('id', 'kind', 'status', 'error', 'created_at', 'completed_at', 'retry_not_before')}
            for t in tasks if t['status'] not in {'completed', 'cancelled'}],
            'outboxes': [o['id'] for o in self.store.list('outbox', rid) if o.get('status') == 'pending'
                and (self.store.get('cycle', o.get('payload', {}).get('cycle_id', '')) or {}).get('line_id') == lid],
            'line_phase': line.get('phase')}
        if starved_allocations:
            observation['allocations'] = [a['allocation_id'] for a in starved_allocations]
        return observation

    def _assert_scope(self, connection, event, lease_token=None, *, control_allowed=None):
        rid = event['research_id']
        current = self.store._get(connection, 'watchdog_event', event['id'])
        project = self.store._project(connection, rid)
        line = self.store._get(connection, 'line', rid + ':' + event['line_id'])
        token = lease_token if lease_token is not None else event.get('lease_token')
        if (not self.allowed(project) or (control_allowed is not None and not control_allowed) or not line or
                line.get('finish_requested') or line.get('phase') == 'completed' or line['direction_epoch'] != event['direction_epoch'] or
                line.get('cycle_id') != event.get('cycle_id') or not current or
                token is not None and current.get('lease_token') != token):
            raise ResearchStopped('Watch Dog 原诊断范围或租约已失效')

    def _read_control_closure_state(self, research_id, generation):
        """Fetch Control status and progress gate outside SQLite write locks."""
        try:
            status = self.control.status(research_id)
            allowed = bool(self.control.allows_progress(research_id, generation))
        except Exception:
            # A missing Control receipt cannot establish benign closure.
            return None
        return {'status': status, 'generation': generation, 'allowed': allowed}

    def _actual_progress(self, operation):
        if operation.get('status') != 'applied':
            return False
        if operation.get('consumed_by'):
            return True
        action = operation.get('action', {}).get('action')
        before, after = operation.get('before', {}), operation.get('after', {})
        if action == 'reconcile_run':
            return (after.get('state') in {'completed', 'succeeded', 'failed', 'execution_failed', 'early_stopped', 'cancelled', 'terminated', 'interrupted'}
                    and before.get('state') != after.get('state'))
        if action == 'redeliver_handoff':
            rid = operation['research_id']
            inboxes = self.store.list('inbox', rid, outbox_id=before['id'])
            if any(inbox.get('consumed_at') or inbox.get('consumed_by') for inbox in inboxes):
                return True
            tasks = [task for task in self.store.list('task', rid) if task.get('outbox_id') == before['id']]
            return any(task.get('attempt', 0) > 0 and task['status'] in {'running', 'completed'} for task in tasks)
        if action in {'resume_task', 'restore_line_task'}:
            task = self.store.get('task', after.get('id', '')) or {}
            return (task.get('attempt', 0) > after.get('attempt', 0) and task.get('status') in {'running', 'completed'})
        return False

    def _close_scope(self, connection, event, error=None, *, control_snapshot=None):
        """Record observed closure, independently of who caused it."""
        current = self.store._get(connection, 'watchdog_event', event['id']) or {}
        if current.get('status') != 'diagnosing' or current.get('lease_token') != event.get('lease_token'):
            return None
        if control_snapshot is None:
            # A missing Control receipt cannot establish benign closure.
            return None
        rid = event['research_id']
        project = self.store._project(connection, rid)
        line = self.store._get(connection, 'line', rid + ':' + event['line_id']) or {}
        control = control_snapshot['status']
        status, reason = 'cancelled', None
        if project.get('stop_reason') or project.get('stop_id') or project['status'] in {'terminating', 'terminated', 'quarantined'} or (
                control.get('stopped') and control.get('state') != 'unknown'):
            reason = 'project_stopped'
        elif project['status'] == 'paused':
            reason = 'project_paused'
        elif not line:
            reason = 'line_removed'
        elif line['direction_epoch'] != event['direction_epoch']:
            reason = 'direction_changed'
        elif line.get('cycle_id') != event.get('cycle_id'):
            reason = 'cycle_changed'
        elif event.get('control_generation') is not None and project['control_generation'] != event['control_generation']:
            reason = 'control_generation_changed'
        elif project['status'] == 'completed' or control.get('completed'):
            status, reason = 'scope_closed', 'project_completed'
        elif parse_time(project.get('deadline_at')) and parse_time(project['deadline_at']) <= self.clock():
            reason = 'deadline_reached'
        elif (control.get('state') == 'unknown' or
              control_snapshot.get('generation') != project['control_generation'] or
              not control_snapshot.get('allowed')):
            # A closed gate alone does not prove either completion or stop.
            return None
        elif line.get('phase') == 'completed':
            status, reason = 'scope_closed', 'line_completed'
        elif line.get('finish_requested'):
            reason = 'line_finish_requested'
        if reason is None:
            return None
        unresolved = [item['id'] for item in self.store.list('execution', rid)
            if item.get('task_id') == event['id'] and item.get('status') in {'registered', 'running', 'unknown'}]
        evidence = {'scope': {key: event.get(key) for key in ('line_id', 'direction_epoch', 'cycle_id', 'control_generation')},
            'project': {key: project.get(key) for key in ('id', 'status', 'stop_reason', 'stop_id', 'deadline_at', 'control_generation')},
            'line': {key: line.get(key) for key in ('id', 'line_id', 'direction_epoch', 'cycle_id', 'phase', 'finish_requested')},
            'control': {key: control.get(key) for key in ('state', 'completed', 'stopped', 'stop_reason', 'stop_id', 'control_generation')},
            'unresolved_execution_ids': unresolved}
        if error is not None:
            evidence['diagnostic_stop'] = str(error)
        updated = self.store._put(connection, 'watchdog_event', event['id'], {**current,
            'status': status, 'closure_reason': reason, 'closure_evidence': evidence,
            'closed_at': self.clock().isoformat()}, rid)
        self.store._emit(connection, rid, 'watchdog.' + status, {'event': updated}, line_id=event['line_id'])
        return updated

    async def poll(self, active_tasks=()):
        for key, task in list(self.active.items()):
            if task.done():
                try:
                    await task
                except Exception as error:
                    control_snapshot = None
                    if isinstance(error, ResearchStopped):
                        snapshot_event = self.store.get('watchdog_event', key)
                        if snapshot_event:
                            snapshot_project = self.store.project(snapshot_event['research_id'])
                            control_snapshot = await asyncio.to_thread(
                                self._read_control_closure_state,
                                snapshot_event['research_id'],
                                snapshot_project['control_generation'],
                            )
                    with self.store.connect(True) as c:
                        current = self.store._get(c, 'watchdog_event', key)
                        if current and current.get('lease_token') == getattr(task, 'watchdog_lease_token', None) and current.get('status') == 'diagnosing':
                            if isinstance(error, ResearchStopped) and self._close_scope(c, current, error, control_snapshot=control_snapshot):
                                self.active.pop(key, None)
                                continue
                            event = self.store._put(c, 'watchdog_event', key, {**current, 'status': 'needs_attention', 'error': str(error)}, current['research_id'])
                            self.store._emit(c, event['research_id'], 'watchdog.diagnostic_failed', {'event': event}, line_id=event['line_id'])
                self.active.pop(key, None)
        for project in self.store.projects():
            if not self.allowed(project) or not await asyncio.to_thread(self.control.allows_progress, project['id'], project['control_generation']):
                continue
            rid = project['id']
            interval = project['config_snapshot']['team'].get('watchdog_interval_minutes', 10)
            with self.store.connect(True) as c:
                schedule = self.store._get(c, 'watchdog_schedule', rid)
                if schedule and parse_time(schedule['next_due_at']) > self.clock():
                    continue
                if not schedule:
                    self.store._put(c, 'watchdog_schedule', rid, {'next_due_at': (self.clock() + timedelta(minutes=interval)).isoformat()}, rid)
                    continue
                self.store._put(c, 'watchdog_schedule', rid, {'last_checked_at': self.clock().isoformat(),
                    'next_due_at': (self.clock() + timedelta(minutes=interval)).isoformat()}, rid)
            # All runtime facts are reread on each due inspection; a missed
            # interval after restart produces one check, never a catch-up burst.
            runner_state, resources = await asyncio.gather(asyncio.to_thread(self.runner.status), asyncio.to_thread(self.runner.resources))
            for line in self.store.lines(rid):
                observation = self.inspect(project, line, active_tasks, runner_state, resources)
                scoped_events = [e for e in self.store.list('watchdog_event', rid) if e['line_id'] == line['line_id']
                           and e['direction_epoch'] == line['direction_epoch'] and e.get('cycle_id') == line.get('cycle_id')]
                pending = [e for e in scoped_events if e['status'] not in {'repaired', 'scope_closed', 'cancelled'}]
                for event in list(pending):
                    operations = [self.store.get('watchdog_action', aid) or {} for aid in event.get('action_ids', [])]
                    progress = next((op for op in operations if self._actual_progress(op)), None)
                    native_progress = (event.get('status') == 'awaiting_progress'
                        and observation['state'] in {'active', 'skip'})
                    if progress or native_progress:
                        updated = self.store.patch('watchdog_event', event['id'], status='repaired',
                            verified_progress=progress['id'] if progress else observation)
                        self.store.emit(rid, 'watchdog.progress_verified', {'event': updated}, line_id=line['line_id'])
                        pending.remove(event)
                if observation['state'] != 'stalled':
                    continue
                terminal_ids = {e['id'] for e in scoped_events if e['status'] in {'repaired', 'scope_closed', 'cancelled'}}
                unresolved = [execution for execution in self.store.list('execution', rid)
                    if execution.get('status') in {'registered', 'running', 'unknown'}]
                unresolved_terminal_ids = {event_id for event_id in terminal_ids if any(
                    execution.get('task_id') == event_id or execution.get('task_id', '').startswith(event_id + ':')
                    for execution in unresolved)}
                if unresolved_terminal_ids:
                    # Closing the scope is not proof that its SDK owner exited.
                    # Reconcile on each due poll so later exit evidence releases
                    # the original owner without needing a Worker restart.
                    from backend.runtime.recovery import execution_exit_proven
                    exits = [await execution_exit_proven(self.store, self.control, {'research_id': rid, 'id': event_id})
                        for event_id in sorted(unresolved_terminal_ids)]
                    if not all(exits):
                        continue
                # Recheck scheduler/Runner after yielding, before claiming a blockage.
                await asyncio.sleep(0)
                fresh = self.store.project(rid)
                runner_again = await asyncio.to_thread(self.runner.status)
                if not self.allowed(fresh) or self.inspect(fresh, line, active_tasks, runner_again, resources)['state'] != 'stalled':
                    continue
                event_id = pending[0]['id'] if pending else 'watchdog-' + digest([rid, line['line_id'], line['direction_epoch'], line.get('cycle_id'), observation])[:32]
                with self.store.connect(True) as c:
                    event = self.store._get(c, 'watchdog_event', event_id)
                    if event and event.get('status') in {'repaired', 'scope_closed', 'cancelled'}:
                        # A resumed scope receives a new diagnosis identity;
                        # terminal leases and generation budgets stay closed.
                        event_id = 'watchdog-' + digest([event_id, event.get('lease_token'), self.clock().isoformat()])[:32]
                        event = self.store._get(c, 'watchdog_event', event_id)
                    if event and event.get('status') == 'diagnosing' and event_id in self.active:
                        continue
                    if not event:
                        event = self.store._put(c, 'watchdog_event', event_id, {'line_id': line['line_id'], 'direction_epoch': line['direction_epoch'],
                            'cycle_id': line.get('cycle_id'), 'observation': observation, 'status': 'pending', 'action_ids': [], 'diagnosis_round': 0}, rid)
                        self.store._emit(c, rid, 'watchdog.blocked', {'watchdog_event_id': event_id, 'observation': observation, 'event': event}, line_id=line['line_id'])
                    # Cross-poller claim is durable. Startup separately reconciles
                    # executions before releasing an abandoned diagnostic lease.
                    if event.get('status') == 'diagnosing':
                        executions = [x for x in self.store.list('execution', rid) if x.get('task_id') == event_id]
                        if any(x.get('status') in {'registered', 'running', 'unknown'} for x in executions):
                            continue
                        if parse_time(event.get('lease_until')) and parse_time(event['lease_until']) > self.clock():
                            continue
                    event = self.store._put(c, 'watchdog_event', event_id, {**event, 'status': 'diagnosing', 'observation': observation,
                        'control_generation': project['control_generation'],
                        'lease_token': secrets.token_hex(16),
                        'lease_until': (self.clock() + timedelta(minutes=interval)).isoformat()}, rid)
                    self.store._emit(c, rid, 'watchdog.diagnosing', {'event': event}, line_id=line['line_id'])
                self.active[event_id] = asyncio.create_task(self.diagnose(event))
                self.active[event_id].watchdog_lease_token = event['lease_token']

    def _diagnostic_current(self, event):
        current = self.store.get('watchdog_event', event['id']) or {}
        return current.get('status') == 'diagnosing' and current.get('lease_token') == event.get('lease_token')

    def _commit_diagnostic(self, event, **changes):
        """Only the diagnostic lease that observed this scope can finish it."""
        rid = event['research_id']
        project = self.store.project(rid)
        control_allowed = bool(self.control.allows_progress(rid, project['control_generation']))
        control_snapshot = self._read_control_closure_state(rid, project['control_generation'])
        with self.store.connect(True) as connection:
            current = self.store._get(connection, 'watchdog_event', event['id']) or {}
            if current.get('status') != 'diagnosing' or current.get('lease_token') != event.get('lease_token'):
                return None
            try:
                self._assert_scope(connection, event, event.get('lease_token'), control_allowed=control_allowed)
            except ResearchStopped as error:
                self._close_scope(connection, event, error, control_snapshot=control_snapshot)
                return None
            return self.store._put(connection, 'watchdog_event', event['id'], {**current, **changes}, rid)

    async def diagnose(self, event):
        from backend.runtime.generation_budget import GenerationBudget
        rid, eid = event['research_id'], event['id']
        project = self.store.project(rid)
        if not self.allowed(project):
            control_snapshot = await asyncio.to_thread(self._read_control_closure_state, rid, project['control_generation'])
            with self.store.connect(True) as connection:
                self._close_scope(connection, event, control_snapshot=control_snapshot)
            return
        conversation = eid + ':watchdog'
        self.store.create_conversation(rid, conversation, title='Watch Dog 诊断与在线修复', kind='watchdog', participants=[{'type': 'agent', 'id': 'watchdog'}], line_id=event['line_id'])
        round_no = event.get('diagnosis_round', 0) + 1
        binding = {'kind': 'watchdog_generation', 'key': [eid, round_no]}
        budget = GenerationBudget(self.store, rid, binding)
        context = self.diagnostic_context(project, event)
        adapter = self.engine.demo if project['mode'] == 'demo' else self.engine.live
        prompt = WATCHDOG_PROMPT + '\n' + json.dumps(context, ensure_ascii=False, default=str) + '\n' + json.dumps(WatchdogDecision.model_json_schema(), ensure_ascii=False)
        base_prompt = prompt
        if budget.corrections():
            prompt += '\n先前诊断回复未获采纳，请根据字段错误纠正完整 JSON：' + json.dumps(budget.corrections()[-1:], ensure_ascii=False)
        from backend.adapters.token_limits import MAX_OUTPUT_TOKENS, output_tokens
        token_limit = output_tokens()
        while True:
            await asyncio.sleep(0)
            attempt, raw = None, None
            try:
                if not self._diagnostic_current(event):
                    return
                latest = self.store.project(rid)
                latest_line = self.store.get('line', rid + ':' + event['line_id'])
                if (not self.allowed(latest) or not self.control.allows_progress(rid, latest['control_generation']) or
                        not latest_line or latest_line.get('finish_requested') or latest_line.get('phase') == 'completed' or
                        latest_line['direction_epoch'] != event['direction_epoch'] or latest_line.get('cycle_id') != event.get('cycle_id')):
                    raise ResearchStopped('Watch Dog 诊断范围已停止或失效')
                attempt, cached = budget.acquire('watchdog', eid, 'diagnose-' + str(round_no))
                raw = cached if cached is not None else await adapter.execute_turn(research_id=rid, agent_id='watchdog', role='watchdog', task_id=eid,
                    turn_id=attempt['turn_id'], schema=WatchdogDecision, prompt=prompt, context=context, direction_epoch=event['direction_epoch'], model=project['config_snapshot']['provider'],
                    runtime_context={'conversation_id': conversation, 'watchdog_event_id': eid,
                        'watchdog_lease_token': event.get('lease_token'), 'line_id': event['line_id'], 'max_output_tokens': token_limit})
                budget.record(attempt, 'returned', output=raw)
                decision = WatchdogDecision.model_validate(raw).model_dump()
                for action in decision['actions']:
                    if not self._diagnostic_current(event):
                        return
                    await asyncio.to_thread(self.apply, eid, action, event.get('lease_token'))
                budget.record(attempt, 'accepted', output=decision)
                break
            except (ConnectionError, TimeoutError) as error:
                if attempt:
                    budget.release_unstarted_service_failure(attempt, error)
                raise
            except RuntimeBlocked as error:
                if error.code == 'execution_unknown':
                    # Keep the diagnostic lease and its generation binding.
                    # Recheck scope/Control on every pass while the original
                    # SDK owner is pending, then resume after exit is proven.
                    from backend.runtime.recovery import execution_exit_proven
                    await execution_exit_proven(self.store, self.control, {'research_id': rid, 'id': eid})
                    await asyncio.sleep(0.2)
                    continue
                if attempt:
                    unstarted = error.code in {'rate_limited', 'model_transport_error', 'model_timeout'} and budget.release_unstarted_service_failure(attempt, error)
                    if not unstarted:
                        budget.record(attempt, 'rejected', error=str(error), error_code=error.code)
                if error.code not in {'invalid_output', 'model_response_invalid', 'model_output_truncated'}:
                    raise
                if error.code == 'model_output_truncated':
                    token_limit = min(MAX_OUTPUT_TOKENS, token_limit * 2)
                prompt = base_prompt + '\n上次诊断未获采纳，请纠正并返回完整 JSON：' + str(error)
            except ValueError as error:
                if attempt:
                    budget.record(attempt, 'rejected', output=raw, error=str(error))
                prompt = base_prompt + '\n上次诊断字段校验失败，请纠正并返回完整 JSON：' + str(error)
        if not self._diagnostic_current(event):
            return
        self.store.create_message(rid, conversation, 'watchdog', decision['content_markdown'], source_event_id=eid + ':' + str(round_no), kind='watchdog')
        action_ids = [a['id'] for a in self.store.list('watchdog_action', rid, event_id=eid)]
        updated = self._commit_diagnostic(event, status='awaiting_progress', diagnosis_round=round_no,
                         action_ids=list(dict.fromkeys(event.get('action_ids', []) + action_ids)))
        if updated:
            self.store.emit(rid, 'watchdog.diagnosed', {'event': updated}, line_id=event['line_id'])

    def apply(self, event_id, action, lease_token=None):
        event = self.store.get('watchdog_event', event_id)
        rid = event['research_id']
        project = self.store.project(rid)
        line = self.store.get('line', rid + ':' + event['line_id'])
        if (not self.allowed(project) or not self.control.allows_progress(rid, project['control_generation']) or not line
                or line.get('finish_requested') or line['direction_epoch'] != event['direction_epoch'] or line.get('cycle_id') != event.get('cycle_id')):
            raise ResearchStopped('Watch Dog 修复范围已停止或失效')
        action = WatchdogAction.model_validate(action).model_dump()
        aid = 'watchdog-action-' + digest([event_id, action])[:32]
        prior = self.store.get('watchdog_action', aid)
        if prior and prior['status'] == 'applied':
            return prior
        kind = {'inject_prompt': 'task', 'resume_task': 'task', 'restore_line_task': 'line', 'redeliver_handoff': 'outbox', 'reconcile_run': 'run'}[action['action']]
        target = self.store.get(kind, action['target_id'])
        if not target or target.get('research_id') != rid:
            raise ValueError('Watch Dog target must exist in the current project')
        if kind == 'task' and target['kind'] == 'watchdog':
            raise ValueError('Watch Dog cannot repair itself')
        with self.store.connect(True) as c:
            self._assert_scope(c, event, lease_token, control_allowed=True)
            operation = self.store._get(c, 'watchdog_action', aid)
            if operation and operation['status'] == 'applied':
                return operation
            if not operation:
                operation = self.store._put(c, 'watchdog_action', aid, {'event_id': event_id, 'action': action, 'before': target, 'status': 'pending'}, rid)
        if kind == 'line':
            if target['id'] != line['id'] or not line.get('cycle_id'):
                raise ValueError('恢复研究线必须有原方向和周期检查点绑定')
            latest_project = self.store.project(rid)
            if not self.allowed(latest_project) or not self.control.allows_progress(rid, latest_project['control_generation']):
                raise ResearchStopped('恢复提交前范围已失效')
            with self.store.connect(True) as c:
                self._assert_scope(c, event, lease_token, control_allowed=True)
                current_project = self.store._project(c, rid)
                current_line = self.store._get(c, 'line', line['id'])
                if (not self.allowed(current_project) or
                        current_line.get('finish_requested') or current_line['direction_epoch'] != event['direction_epoch'] or
                        current_line.get('cycle_id') != event.get('cycle_id')):
                    raise ResearchStopped('恢复提交前范围已失效')
                existing = [t for t in self.store.list('task', rid) if t['kind'] == 'line' and
                    t.get('payload', {}).get('line_id') == line['line_id'] and
                    t['payload'].get('cycle_id') == line['cycle_id'] and t['payload'].get('direction_epoch') == line['direction_epoch']]
                if existing:
                    raise ValueError('原任务仍存在，使用 resume_task 接续原身份')
                task_id = 'watchdog-restored-' + digest([rid, line['line_id'], line['direction_epoch'], line['cycle_id']])[:32]
                after = self.store._get(c, 'task', task_id) or self.store._put(c, 'task', task_id, {'kind': 'line', 'status': 'pending',
                    'owner': None, 'attempt': 0, 'control_generation': project['control_generation'],
                    'payload': {key: line[key] for key in ('line_id', 'cycle_id', 'direction_epoch')}}, rid)
                self.store._put(c, 'watchdog_action', aid, {**operation, 'status': 'applied', 'after': after}, rid)
                if current_project['status'] == 'blocked':
                    self.store._update_project(c, rid, status='running', blocked_reason=None, error=None)
        elif kind == 'task':
            latest_project = self.store.project(rid)
            if not self.allowed(latest_project) or not self.control.allows_progress(rid, latest_project['control_generation']):
                raise ResearchStopped('修复提交前研究已停止')
            with self.store.connect(True) as c:
                self._assert_scope(c, event, lease_token, control_allowed=True)
                operation = self.store._get(c, 'watchdog_action', aid)
                if operation['status'] == 'applied':
                    return operation
                project = self.store._project(c, rid)
                if not self.allowed(project):
                    raise ResearchStopped('修复提交前研究已停止')
                current = self.store._get(c, kind, target['id'])
                target_line = self.store._get(c, 'line', rid + ':' + current.get('payload', {}).get('line_id', ''))
                if target_line and (target_line.get('finish_requested') or
                        current['payload'].get('direction_epoch', target_line['direction_epoch']) != target_line['direction_epoch'] or
                        current['payload'].get('cycle_id', target_line.get('cycle_id')) != target_line.get('cycle_id')):
                    raise ResearchStopped('原任务方向或周期已失效')
                if current['status'] in {'completed', 'cancelled'}:
                    after = current
                else:
                    # A running execution must be reconciled before any resumption.
                    executions = [x for x in self.store.list('execution', rid) if x.get('task_id', '').startswith(current['id'])]
                    if any(x.get('status') in {'running', 'registered', 'unknown'} for x in executions):
                        raise ValueError('原执行尚未确认退出，先对账')
                    prompts = list(current.get('watchdog_prompts', []))
                    if action['action'] == 'inject_prompt' and not any(p['operation_id'] == aid for p in prompts):
                        if not action['content_markdown'].strip():
                            raise ValueError('注入必须说明具体字段或修订要求')
                        prompts.append({'operation_id': aid, 'content_markdown': action['content_markdown']})
                    generation = current.get('watchdog_recovery_generation', 0)
                    if action['action'] == 'inject_prompt' or current['status'] in {'failed', 'blocked'}:
                        generation += 1
                    after = self.store._put(c, 'task', current['id'], {**current, 'status': 'pending', 'owner': None,
                        'error': None, 'watchdog_prompts': prompts, 'watchdog_recovery_generation': generation}, rid)
                self.store._put(c, 'watchdog_action', aid, {**operation, 'status': 'applied', 'after': after}, rid)
                if project['status'] == 'blocked':
                    self.store._update_project(c, rid, status='running', blocked_reason=None, error=None)
        elif kind == 'run':
            after = self.runner.status(target.get('experiment_run_id', target['id']))
            if after.get('state') == 'unknown' or after.get('research_id') != rid:
                raise ValueError('Runner 尚未确认运行身份或真实终态')
            latest_project = self.store.project(rid)
            control_allowed = bool(self.control.allows_progress(rid, latest_project['control_generation']))
            with self.store.connect(True) as c:
                self._assert_scope(c, event, lease_token, control_allowed=control_allowed)
                after = self.store._put(c, 'run', target['id'], after, rid)
                self.store._put(c, 'watchdog_action', aid, {**operation, 'status': 'applied', 'after': after}, rid)
        else:
            self.store.dispatch_outbox(self.control, 100, rid, only_outbox_id=target['id'],
                scope_guard=lambda connection: self._assert_scope(connection, event, lease_token))
            after = self.store.get('outbox', target['id'])
            latest_project = self.store.project(rid)
            control_allowed = bool(self.control.allows_progress(rid, latest_project['control_generation']))
            with self.store.connect(True) as c:
                self._assert_scope(c, event, lease_token, control_allowed=control_allowed)
                self.store._put(c, 'watchdog_action', aid, {**operation, 'status': 'applied', 'after': after}, rid)
        self.store.emit(rid, 'watchdog.action_applied', {'operation_id': aid, 'action': action,
            'operation': self.store.get('watchdog_action', aid)}, line_id=event['line_id'])
        return self.store.get('watchdog_action', aid)

    async def close(self):
        for task in self.active.values():
            task.cancel()
        await asyncio.gather(*self.active.values(), return_exceptions=True)
