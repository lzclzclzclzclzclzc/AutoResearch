"""Short durable control operations for Python owned by the DSH subprocess service.

This module prepares and publishes work; it never creates or terminates a process.
The bootstrap's exclusive claim fences a replay of an acknowledged launch token.
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import shutil
import stat
import sys
import threading
import time
from pathlib import Path

from .control import ControlUnavailable, _canonical, iso_now, timestamp
from .light_cpu_dsh_child import MAX_RESULT_JSON_BYTES, read_bounded_result_text
from .processes import identity_alive, sanitized_environment
from .scientific_json import loads as scientific_loads, numeric_status

TERMINAL = {'completed', 'execution_failed', 'cancelled', 'interrupted'}
OPERATIONS = {'prepare', 'claim', 'status', 'complete', 'cancel'}
_INTERNAL_JOB_KEYS = {'code', 'launch_token', '_pending_db_sync', '_pending_record_cancellation'}
_MEMORY_ONLY_KEYS = {'_pending_db_sync', '_pending_record_cancellation'}


def _log_diagnostic(event: str, **fields) -> None:
    """Emit structured diagnostic JSON to stderr without raising."""
    try:
        payload = {'event': event, 'timestamp': iso_now(), **fields}
        sys.stderr.write(json.dumps(payload, ensure_ascii=False, default=str) + '\n')
    except Exception:
        pass


def _clean_job_for_db(job: dict) -> dict:
    """Return a copy of job without memory-only reconciliation flags."""
    return {key: value for key, value in job.items() if key not in _MEMORY_ONLY_KEYS}


def _write_json(path: Path, value: dict) -> None:
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')
    temporary.replace(path)


def _identity_exited(pid, created) -> bool:
    """Inspection errors are unknown, never proof that an owner has exited."""
    if not pid or created is None:
        return False
    import psutil
    try:
        process = psutil.Process(pid)
        return abs(process.create_time() - created) >= .02 or process.status() == psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return True
    except (OSError, psutil.Error):
        return False


class DshLightCpuProtocol:
    def __init__(self, service):
        self.service = service
        self.workers = {}
        self._reserving: dict[str, threading.Event] = {}
        self._restored: set[str] = set()
        self._maintain_lock = threading.Lock()

    @staticmethod
    def fingerprint(payload):
        return hashlib.sha256(_canonical({key: payload.get(key, [] if key == 'evidence_ids' else None)
            for key in ('research_id', 'agent_id', 'role', 'code', 'evidence_ids')})).hexdigest()

    def _allowed(self, job):
        service = self.service
        try:
            return (not service.closed.is_set() and job['research_id'] not in service.stopped
                and job.get('parent_execution_id') not in service.cancelled_parents
                and service.admission_check(job['research_id']) and service._parent_alive(job)
                and time.time() < job['deadline_at']
                and service.control.allows_progress(job['research_id'], job['control_generation'], job.get('control_epoch')))
        except ControlUnavailable:
            return False

    def operation(self, payload, *, process_owner='dsh'):
        service = self.service
        operation = payload.get('operation')
        if operation not in OPERATIONS:
            raise ValueError('Unknown light CPU operation')
        execution_id, token = payload.get('execution_id'), payload.get('launch_token')
        if not isinstance(execution_id, str) or not execution_id:
            raise ValueError('Light CPU requires a stable execution identity')
        if not isinstance(token, str) or not token or len(token) > 256:
            raise ValueError('Light CPU requires a launch token')
        fingerprint = self.fingerprint(payload)
        reserving = None
        while True:
            with service.lock:
                event = self._reserving.get(execution_id)
                if event is None:
                    if service.closed.is_set():
                        raise ControlUnavailable('Runner is closing; retry with its current owner')
                    job = service.jobs.get(execution_id)
                    if job is not None:
                        break
                    if operation not in {'prepare', 'cancel'}:
                        raise ValueError('Unknown lightweight execution')
                    reserving = threading.Event()
                    self._reserving[execution_id] = reserving
                    break
            event.wait()

        if reserving is not None:
            try:
                job = self._reserve(payload, fingerprint, cancelled=operation == 'cancel', process_owner=process_owner)
            finally:
                with service.lock:
                    self._reserving.pop(execution_id, None)
                    reserving.set()

        with service.lock:
            if service.closed.is_set():
                raise ControlUnavailable('Runner is closing; retry with its current owner')
            job = service.jobs[execution_id]
            if reserving is None:
                if job.get('execution_backend') != 'dsh':
                    raise ValueError('Execution belongs to a different backend')
                if job['content_hash'] != fingerprint:
                    raise ValueError('执行 ID 不能用于不同内容')
                for key in ('research_id', 'agent_id', 'role', 'parent_execution_id', 'control_generation'):
                    if job.get(key) != payload.get(key):
                        raise PermissionError('Execution identity binding mismatch')
            if operation == 'cancel':
                self._cancel(job, 'tool_cancelled')
            elif operation == 'complete':
                self._complete(job, payload)
            else:
                self._inspect(job)
                if operation == 'claim' and job['state'] == 'prepared' and not job.get('stop_requested'):
                    # Persist the winner before issuing any spawn descriptor. A
                    # failed ACK may replay only this same token, never a new one.
                    claimed = {**job, 'state': 'claimed', 'launch_token': token, 'process_creation_started': True}
                    service.resources.update_light(claimed)
                    job.update(claimed)
                    self._write_spec(job)
            self._schedule(job)
            return self._response(job, token, operation == 'claim')

    def _reserve(self, payload, fingerprint, cancelled=False, process_owner='dsh'):
        from backend.persistence.store import Store
        from .light_cpu import LIGHT_CPU_MEMORY_BYTES, ROLES, validate_numeric_code
        service = self.service
        role, rid, agent = payload['role'], payload['research_id'], payload['agent_id']
        if role not in ROLES:
            raise PermissionError('该角色无轻量 CPU 执行权限')
        ids = payload.get('evidence_ids', [])
        if not isinstance(ids, list) or any(not isinstance(eid, str) or not eid for eid in ids):
            raise ValueError('Evidence IDs must be a list of identities')
        if role == 'verify' and not ids:
            raise ValueError('Verify 只能分析已有证据，至少提供一个 evidence_id')
        code = payload.get('code')
        if not isinstance(code, str):
            raise ValueError('Python code must be text')
        validate_numeric_code(code)
        if (payload.get('parent_pid') is not None or payload.get('parent_create_time') is not None) and not payload.get('parent_execution_id'):
            raise ValueError('父进程监督身份必须绑定父执行 ID')
        if not cancelled and (service.closed.is_set() or rid in service.stopped
                or payload.get('parent_execution_id') in service.cancelled_parents
                or not service.admission_check(rid) or not service._parent_alive(payload)):
            raise ControlUnavailable('研究停止、到期或控制服务不可用')
        store = Store(service.data_dir)
        agent_record = store.get('agent', f'{rid}:{agent}')
        if not agent_record or agent_record.get('role') not in (role, f'{role}_member'):
            raise PermissionError('Agent 身份与研究角色不匹配')
        project = store.project(rid)
        control = {'control_epoch': None} if cancelled else service.control.status(rid)
        job = {key: payload.get(key) for key in ('research_id', 'agent_id', 'role', 'line_id',
            'execution_id', 'parent_execution_id', 'parent_pid', 'parent_create_time')}
        directory = service.directory / hashlib.sha256(job['execution_id'].encode()).hexdigest()[:24]
        initial_state = 'starting' if process_owner == 'runner' and not cancelled else 'preparing'
        job.update(content_hash=fingerprint, execution_backend='dsh', process_owner=process_owner,
            state=initial_state, light_cpu=True, cpu_cores=1, memory_bytes=LIGHT_CPU_MEMORY_BYTES, gpu_uuids=[],
            control_generation=payload.get('control_generation', 1), control_epoch=control['control_epoch'],
            deadline_at=timestamp(project['deadline_at']), runner_instance_id=service.instance_id,
            runner_generation=service.generation, started_at=iso_now(), pid=None,
            process_creation_started=False, reconciliation_pending=False, code=code, evidence_ids=ids,
            workspace_dir=str(directory), data_dir=str(Path(project['workspace_path']).expanduser().resolve())
                if project.get('workspace_path') else None, log_path=str(directory / 'stdout.log'),
            result_path=str(directory / 'result.json'))
        if not cancelled and not self._allowed(job):
            raise ControlUnavailable('研究停止、到期或控制服务不可用')
        # Keep in-flight admission observable without holding service.lock across SQLite I/O;
        # revert immediately if reservation does not commit.
        if not cancelled:
            with service.lock:
                service.jobs[job['execution_id']] = job
        try:
            if cancelled:
                job.update(state='cancelled', stop_requested=True, stop_reason='tool_cancelled_before_admission',
                    process_tree_exited=True, ended_at=iso_now())
                try:
                    saved = service.resources.record_light_cancellation(job)
                except Exception as exc:
                    job.update(reconciliation_pending=True, _pending_db_sync=True, _pending_record_cancellation=True)
                    saved = job
                    _log_diagnostic('light_cpu_record_cancellation_deferred', execution_id=job.get('execution_id'), error=exc)
            else:
                saved = service.resources.reserve_light(job)
            if saved.get('execution_backend') != 'dsh':
                raise ValueError('Execution belongs to a different backend')
        except BaseException:
            if not cancelled:
                with service.lock:
                    service.jobs.pop(job['execution_id'], None)
            raise
        with service.lock:
            service.jobs[job['execution_id']] = saved
        return saved

    def _start_worker(self, job, action):
        service = self.service
        eid = job['execution_id']
        if eid in self.workers or service.closed.is_set():
            return
        def run():
            try:
                action(job)
            finally:
                with service.lock:
                    self.workers.pop(eid, None)
                    if action is self._prepare and job['state'] == 'finalizing' and not service.closed.is_set():
                        self._schedule(job)
        worker = threading.Thread(target=run, name=f'light-dsh-{eid[-24:]}', daemon=True)
        self.workers[eid] = worker
        worker.start()

    def _schedule(self, job):
        if job['state'] in {'preparing', 'starting'} and not job.get('process_creation_started'):
            self._start_worker(job, self._prepare)
        elif job['state'] == 'finalizing' or (job['state'] in TERMINAL and job.get('reconciliation_pending')):
            self._start_worker(job, self._publish)

    def _prepare(self, job):
        from backend.persistence.store import Store
        service = self.service
        try:
            store = Store(service.data_dir)
            directory = Path(job['workspace_dir'])
            directory.mkdir(parents=True, exist_ok=True)
            inputs = directory / 'evidence'
            inputs.mkdir(exist_ok=True)
            evidence = {}
            for eid in job['evidence_ids']:
                if job.get('stop_requested') or service.closed.is_set():
                    raise ControlUnavailable('Evidence preparation cancelled')
                metadata, source = store.artifact(eid)
                if metadata.get('research_id') != job['research_id']:
                    raise PermissionError('证据不属于当前研究')
                target = inputs / (hashlib.sha256(eid.encode()).hexdigest()[:24] + source.suffix)
                if target.exists():
                    target.chmod(stat.S_IWRITE | stat.S_IREAD)
                shutil.copyfile(source, target)
                with target.open('rb') as stream:
                    actual = hashlib.file_digest(stream, 'sha256').hexdigest()
                if actual != metadata['sha256']:
                    raise ValueError('证据完整性检查失败')
                target.chmod(stat.S_IREAD)
                evidence[eid] = {'name': metadata['name'], 'sha256': actual, 'path': str(target)}
            _write_json(directory / 'inputs.json', {'evidence': evidence,
                'workspace_dir': str(directory), 'data_dir': job.get('data_dir')})
            (directory / 'analysis.py').write_text(job['code'], encoding='utf-8')
            shutil.copyfile(Path(__file__).with_name('light_cpu_child.py'), directory / 'run_numeric.py')
            with service.lock:
                if job.get('stop_requested') or not self._allowed(job):
                    raise ControlUnavailable('准备完成前控制门禁已关闭')
                service.control.register_process(job['research_id'], job['execution_id'], kind='light_cpu_dsh',
                    control_epoch=job['control_epoch'], control_generation=job['control_generation'],
                    supervisor_id=service.instance_id)
                prepared = {**job, 'state': 'prepared'}
                service.resources.update_light(prepared)
                job.update(prepared)
        except Exception as error:
            with service.lock:
                # No launch descriptor is ever returned while preparation runs.
                job.update(state='finalizing', terminal_state='cancelled' if isinstance(error, ControlUnavailable)
                    or job.get('stop_requested') else 'execution_failed', error=str(error),
                    process_tree_exited=True, reconciliation_pending=True, ended_at=iso_now())
                try:
                    service.resources.update_light(job)
                except Exception:
                    pass

    def _write_spec(self, job):
        from .processes import process_identity
        directory = Path(job['workspace_dir'])
        spec = {key: job.get(key) for key in (
            'execution_id', 'launch_token', 'deadline_at', 'parent_pid', 'parent_create_time', 'memory_bytes', 'cpu_cores')}
        if (job.get('process_owner') == 'runner'
                and spec.get('parent_pid') is None and spec.get('parent_create_time') is None):
            pid = os.getpid()
            spec['parent_pid'] = pid
            spec['parent_create_time'] = process_identity(pid)
        _write_json(directory / 'dsh-context.json', spec | {
            'inputs_path': str(directory / 'inputs.json'), 'result_path': job['result_path'],
            'identity_path': str(directory / 'bootstrap.receipt.json'),
            'gate_path': str(directory / 'launch-gate.json'), 'cancel_path': str(directory / 'cancel.json'),
            'claim_path': str(directory / 'bootstrap.claim'),
            'workspace_dir': str(directory), 'log_path': job['log_path']})

    def _response(self, job, token, include_spawn=False):
        ready = job['state'] in TERMINAL and not job.get('reconciliation_pending')
        may_spawn = bool(job.get('launch_token') == token
            and job['state'] == 'claimed' and not job.get('stop_requested') and not job.get('pid'))
        response = {'execution_id': job['execution_id'], 'state': job['state'],
            'result_ready': ready, 'ready_to_spawn': may_spawn or job['state'] == 'prepared',
            'owns_launch': job.get('launch_token') == token, 'stop_requested': bool(job.get('stop_requested')),
            'deadline_at': job['deadline_at']}
        if may_spawn and include_spawn:
            # Repair a spec write whose ACK was lost after the durable claim.
            self._write_spec(job)
            directory = Path(job['workspace_dir'])
            env = sanitized_environment({'OPENBLAS_NUM_THREADS': '1', 'OMP_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})
            env['TMP'] = env['TEMP'] = str(directory)
            response['spawn'] = {'argv': [sys.executable, str(Path(__file__).with_name('light_cpu_dsh_child.py')),
                str(directory / 'dsh-context.json')], 'cwd': str(directory), 'env': env}
        if ready:
            response['result'] = copy.deepcopy({key: value for key, value in job.items() if key not in _INTERNAL_JOB_KEYS})
        return response

    def _cancel_db_independent(self, job, reason) -> bool:
        if job['state'] in TERMINAL or job['state'] in {'finalizing', 'reconciling'} or job.get('stop_requested'):
            return False
        cancelled = {**_clean_job_for_db(job), 'stop_requested': True, 'stop_reason': reason, 'terminal_state': 'cancelled'}
        if not job.get('launch_token'):
            cancelled.update(state='finalizing', process_tree_exited=True, ended_at=iso_now(), reconciliation_pending=True)
        else:
            cancelled['state'] = 'stopping'
        cancelled['_pending_db_sync'] = True
        # DB-independent stop actions FIRST: update in-memory state and write cancel.json.
        job.update(cancelled)
        workspace = job.get('workspace_dir')
        if workspace:
            directory = Path(workspace)
            try:
                directory.mkdir(parents=True, exist_ok=True)
                _write_json(directory / 'cancel.json', {'launch_token': job.get('launch_token'), 'reason': reason})
            except OSError as exc:
                _log_diagnostic('light_cpu_cancel_marker_failed', execution_id=job.get('execution_id'), error=exc)
        return True

    def _cancel(self, job, reason):
        if not self._cancel_db_independent(job, reason):
            return
        try:
            self.service.resources.update_light(_clean_job_for_db(job))
            job.pop('_pending_db_sync', None)
        except Exception as exc:
            _log_diagnostic('light_cpu_cancel_db_sync_deferred', execution_id=job.get('execution_id'), error=exc)
        self._schedule(job)

    def _complete(self, job, payload):
        if not job.get('launch_token') or payload['launch_token'] != job['launch_token']:
            raise PermissionError('Only the bound DSH launch owner may complete an execution')
        if job['state'] in TERMINAL or job['state'] == 'finalizing':
            return
        exit_code = payload.get('exit_code')
        if exit_code is not None and type(exit_code) is not int:
            raise ValueError('Exit code must be an integer or null')
        if payload.get('process_tree_exited') is not True:
            already_deferred = bool(job.get('_pending_db_sync'))
            uncertain = {**_clean_job_for_db(job), 'state': 'stopping', 'completion_unconfirmed': True}
            job.update(uncertain)
            if not already_deferred:
                try:
                    self.service.resources.update_light(uncertain)
                    job.pop('_pending_db_sync', None)
                except Exception as exc:
                    job['_pending_db_sync'] = True
                    _log_diagnostic('light_cpu_complete_db_sync_deferred', execution_id=job.get('execution_id'), error=exc)
            return
        # A live receipt contradicts an exit claim even from the bound caller.
        if job.get('pid') and not _identity_exited(job['pid'], job.get('process_create_time')):
            raise ValueError('DSH process exit has not been confirmed')
        terminal = ('cancelled' if job.get('stop_requested') or payload.get('cancelled') or not self._allowed(job)
            else 'completed' if exit_code == 0 and not payload.get('error') else 'execution_failed')
        already_deferred = bool(job.get('_pending_db_sync'))
        finalizing = {**_clean_job_for_db(job), 'state': 'finalizing', 'terminal_state': terminal,
            'exit_code': exit_code, 'process_tree_exited': True, 'ended_at': iso_now(),
            'reconciliation_pending': True, 'recovery_proof_reason': 'dsh_owner_confirmed_exit'}
        if payload.get('error'):
            finalizing['error'] = str(payload['error'])[:4000]
        job.update(finalizing)
        if not already_deferred:
            try:
                self.service.resources.update_light(finalizing)
                job.pop('_pending_db_sync', None)
            except Exception as exc:
                job['_pending_db_sync'] = True
                _log_diagnostic('light_cpu_complete_db_sync_deferred', execution_id=job.get('execution_id'), error=exc)

    def _inspect(self, job):
        service = self.service
        if service.closed.is_set() or job['state'] in TERMINAL or job['state'] == 'finalizing':
            return
        workspace = job.get('workspace_dir')
        if workspace and not job.get('stop_requested'):
            cancel_path = Path(workspace) / 'cancel.json'
            if cancel_path.exists():
                try:
                    marker = json.loads(cancel_path.read_text(encoding='utf-8'))
                    cancel_reason = marker.get('reason') or 'cancel_marker_present'
                except (OSError, ValueError):
                    cancel_reason = 'cancel_marker_present'
                self._cancel(job, cancel_reason)
        if not self._allowed(job):
            self._cancel(job, 'progress_gate_closed')
        if job['state'] == 'claimed' and not job.get('stop_requested'):
            receipt = Path(job['workspace_dir']) / 'bootstrap.receipt.json'
            try:
                identity = json.loads(receipt.read_text(encoding='utf-8'))
            except (OSError, ValueError):
                identity = None
            if identity and identity.get('launch_token') == job.get('launch_token'):
                pid, created = identity.get('pid'), identity.get('create_time')
                if type(pid) is not int or not isinstance(created, (int, float)) or not identity_alive(pid, created):
                    return
                service.control.register_process(job['research_id'], job['execution_id'], pid=pid, create_time=created,
                    kind='light_cpu_dsh', control_epoch=job['control_epoch'], control_generation=job['control_generation'],
                    supervisor_id=service.instance_id)
                running = {**job, 'pid': pid, 'process_create_time': created, 'state': 'running',
                    'containment': identity.get('containment')}
                service.resources.update_light(running)
                job.update(running)
                if self._allowed(job):
                    _write_json(Path(job['workspace_dir']) / 'launch-gate.json', {'launch_token': job['launch_token']})
                else:
                    self._cancel(job, 'progress_gate_closed')
        if job['state'] == 'running' and not job.get('stop_requested'):
            gate = Path(job['workspace_dir']) / 'launch-gate.json'
            if not gate.exists() and identity_alive(job.get('pid'), job.get('process_create_time')) and self._allowed(job):
                _write_json(gate, {'launch_token': job['launch_token']})
        # Only the actual contained SDK owner's exit can fence a late DSH
        # spawn. The unrelated Runner lock is deliberately absent here.
        if (os.name == 'nt' and job.get('process_owner', 'dsh') != 'runner' and job.get('launch_token')
                and _identity_exited(job.get('parent_pid'), job.get('parent_create_time'))
                and (not job.get('pid') or _identity_exited(job['pid'], job.get('process_create_time')))):
            finalizing = {**job, 'state': 'finalizing', 'terminal_state': job.get('terminal_state', 'interrupted'),
                'process_tree_exited': True, 'reconciliation_pending': True, 'ended_at': iso_now(),
                'recovery_proof_reason': 'contained_sdk_owner_exited'}
            service.resources.update_light(finalizing)
            job.update(finalizing)

    def _publish(self, job):
        from backend.persistence.store import Store
        service = self.service
        try:
            final = copy.deepcopy(_clean_job_for_db(job))
            final['state'] = final.get('terminal_state', final['state'])
            if final['state'] == 'completed' and final.get('result_path'):
                path = Path(final['result_path'])
                if path.exists():
                    try:
                        final['result'] = scientific_loads(read_bounded_result_text(path, MAX_RESULT_JSON_BYTES))['result']
                        final['result_numeric_status'] = numeric_status(final['result'])
                    except (ValueError, KeyError, TypeError) as error:
                        final.update(state='execution_failed', terminal_state='execution_failed',
                            error='Invalid calculation result preview: ' + str(error)[:400])
                preview = path.with_suffix('.txt')
                if preview.exists():
                    try:
                        final['result_text'] = read_bounded_result_text(preview, MAX_RESULT_JSON_BYTES)
                    except ValueError:
                        with preview.open('rb') as stream:
                            final['result_text'] = stream.read(65536).decode('utf-8', errors='replace')
            if final['state'] != 'completed' or final.get('workspace_dir'):
                service._artifacts(Store(service.data_dir), final)
            # Persist all artifacts before releasing capacity or acknowledging
            # completion. Observers see finalizing until this entire commit ends.
            service.resources.update_light(final, terminal_proof=True)
            with service.lock:
                job.update(final)
            service.control.complete_execution(final['execution_id'])
            final['reconciliation_pending'] = False
            service.resources.update_light(final, terminal_proof=True)
            with service.lock:
                job.update(final)
                job.pop('_pending_db_sync', None)
                job.pop('_pending_record_cancellation', None)
        except Exception:
            # Keep the immutable completion receipt for retries across restarts.
            pass

    @staticmethod
    def _is_runner_owned(job) -> bool:
        return job.get('execution_backend') != 'dsh' or job.get('process_owner') == 'runner'

    def _runner_exit_proven(self, job) -> tuple[bool, str | None]:
        from . import light_cpu
        if job.get('process_tree_exited'):
            return True, job.get('recovery_proof_reason')
        if job.get('pid'):
            # Missing creation identity or an OS inspection failure is unknown,
            # not proof that a process (and its descendants) has exited.
            if light_cpu.terminate_identity(job['pid'], job.get('process_create_time')):
                return True, 'verified_process_exit'
            return False, None
        if job['execution_id'] not in self._restored or not self.service.owns_runner_lock:
            return False, None
        # The exclusive Runner lock excludes late creates by the old owner.
        # ManagedProcess installs STARTUPINFOEX JOB_LIST before CreateProcess;
        # on Windows its private KILL_ON_JOB_CLOSE handle covers a crash
        # between CreateProcess and persisting the PID.
        if job.get('process_creation_started') is False:
            return True, 'previous_runner_exited_before_creation'
        if os.name == 'nt':
            return True, 'previous_runner_exited_and_job_closed'
        return False, None

    def _reconcile_runner_job(self, job) -> None:
        job['reconciliation_pending'] = True
        try:
            if job['state'] not in TERMINAL:
                job.update(state='reconciling', terminal_state=job.get('terminal_state') or 'interrupted')
                proven, reason = self._runner_exit_proven(job)
                if not proven:
                    self.service.resources.update_light(job)
                    return
                job.update(process_tree_exited=True, ended_at=job.get('ended_at') or iso_now())
                if reason:
                    job['recovery_proof_reason'] = reason
            self._publish(job)
        except Exception:
            job['reconciliation_pending'] = True

    def reconcile_on_startup(self) -> None:
        service = self.service
        for job in service.resources.light_jobs():
            eid = job['execution_id']
            service.jobs[eid] = job
            if job['state'] in TERMINAL:
                # Rows missing reconciliation_pending (including older rows) may
                # precede a lost Control completion ACK.
                if job.get('reconciliation_pending') is not False:
                    job['reconciliation_pending'] = True
                    self._publish(job)
                continue
            if self._is_runner_owned(job):
                self._restored.add(eid)
                job['reconciliation_pending'] = True
                job.update(state='reconciling', terminal_state='interrupted')
                self._reconcile_runner_job(job)
                continue
            try:
                self._inspect(job)
                self._schedule(job)
            except Exception:
                continue

    def _sync_pending_db(self, job) -> None:
        service = self.service
        with service.lock:
            if not job.get('_pending_db_sync'):
                return
            clean = copy.deepcopy(_clean_job_for_db(job))
            pending_record = bool(job.get('_pending_record_cancellation'))
        if pending_record:
            clean['reconciliation_pending'] = False
            saved = service.resources.record_light_cancellation(clean)
            with service.lock:
                job.update(saved)
                job.pop('_pending_db_sync', None)
                job.pop('_pending_record_cancellation', None)
            return
        terminal_proof = bool(clean.get('state') in TERMINAL and clean.get('process_tree_exited'))
        service.resources.update_light(clean, terminal_proof=terminal_proof)
        with service.lock:
            if job.get('state') == clean.get('state') and bool(job.get('stop_requested')) == bool(clean.get('stop_requested')):
                job.pop('_pending_db_sync', None)

    def maintain(self):
        if not self._maintain_lock.acquire(blocking=False):
            return
        try:
            service = self.service
            with service.lock:
                if service.closed.is_set():
                    return
                jobs = list(service.jobs.values())
            for job in jobs:
                eid = job['execution_id']
                if eid in service._active or eid in self._reserving:
                    continue
                if job.get('_pending_db_sync'):
                    try:
                        self._sync_pending_db(job)
                    except Exception as exc:
                        _log_diagnostic('light_cpu_pending_db_sync_retry', execution_id=eid, error=exc)
                        continue
                if eid in self._restored or job.get('execution_backend') != 'dsh':
                    if job.get('reconciliation_pending'):
                        self._reconcile_runner_job(job)
                    continue
                with service.lock:
                    if service.closed.is_set() or eid in service._active or eid in self._reserving:
                        continue
                    try:
                        self._inspect(job)
                        self._schedule(job)
                    except Exception:
                        # Failed control/storage reads cannot prove exit or release.
                        continue
        finally:
            self._maintain_lock.release()

    def cancel_matching(self, predicate, reason):
        cancelled = []
        matched_jobs = []
        with self.service.lock:
            # An old Runner may receive a late stop callback after handing its
            # lock to a replacement. Its stale snapshots cannot prove exit.
            if self.service.closed.is_set():
                return cancelled
            for job in self.service.jobs.values():
                if job['execution_id'] in self._reserving:
                    continue
                if job.get('execution_backend') == 'dsh' and predicate(job):
                    try:
                        if self._cancel_db_independent(job, reason):
                            matched_jobs.append(job)
                        cancelled.append(job['execution_id'])
                    except Exception as exc:
                        _log_diagnostic('light_cpu_cancel_matching_error', execution_id=job.get('execution_id'), reason=reason, error=exc)
        if matched_jobs:
            def sync_cancelled():
                for job in matched_jobs:
                    try:
                        self._sync_pending_db(job)
                    except Exception as exc:
                        _log_diagnostic('light_cpu_cancel_db_sync_deferred', execution_id=job.get('execution_id'), error=exc)
                    with self.service.lock:
                        if not self.service.closed.is_set():
                            self._schedule(job)

            threading.Thread(target=sync_cancelled, name='light-cpu-cancel-sync', daemon=True).start()
        return cancelled

    def close(self):
        # Runner must retain its exclusive owner lock until local workspace and
        # ledger writers drain. DSH processes are independent and remain alive.
        with self.service.lock:
            workers = list(self.workers.values())
        for worker in workers:
            worker.join()


LightCpuDshService = DshLightCpuProtocol
