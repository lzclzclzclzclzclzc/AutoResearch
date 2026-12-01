"""Scope closure is observed durably without claiming repair ownership."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from backend.adapters.dsh import ResearchStopped
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.watchdog import WatchdogService


@pytest.fixture
def scene(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        'topic': 'closure', 'client_request_id': 'watchdog-closure', 'mode': 'demo'})['id'])
    control = ControlSupervisor(tmp_path / 'control')
    control.register_project(project['id'], project['deadline_at'])
    store.update_line(project['id'], 'line-01', cycle_id='cycle-1')
    event = store.put('watchdog_event', 'event', {'line_id': 'line-01',
        'direction_epoch': 1, 'cycle_id': 'cycle-1', 'control_generation': 1,
        'status': 'diagnosing', 'lease_token': 'first', 'diagnosis_round': 0,
        'action_ids': []}, project['id'])
    runner = SimpleNamespace(status=lambda: {'runs': []}, resources=lambda: {'allocations': []})
    async def reply(**arguments):
        return {'content_markdown': 'Inspect local receipts.', 'actions': []}
    engine = SimpleNamespace(store=store, control=control, runner=runner,
        demo=SimpleNamespace(execute_turn=reply), live=SimpleNamespace(execute_turn=reply))
    service = WatchdogService(engine)
    yield service, store, project, event
    control.close()


async def run_diagnostic(scene, mutate, error=None):
    service, store, project, event = scene
    class Adapter:
        async def execute_turn(self, **arguments):
            mutate(service, store, project, event)
            if error is not None:
                raise error
            return {'content_markdown': 'Native tools have updated the line.', 'actions': []}
    service.engine.demo = Adapter()
    task = asyncio.create_task(service.diagnose(event))
    task.watchdog_lease_token = event['lease_token']
    service.active[event['id']] = task
    await asyncio.wait({task})
    await service.poll()
    return store.get('watchdog_event', event['id'])


def emitted_types(store, project):
    return [event['type'] for event in store.events(project['id'])]


@pytest.mark.asyncio
@pytest.mark.parametrize('raises', [False, True])
async def test_native_line_completion_closes_diagnosis_without_failure_or_repair_claim(scene, raises):
    service, store, project, _ = scene
    current = await run_diagnostic(scene,
        lambda service, store, project, event: store.update_line(project['id'], 'line-01',
            phase='completed', finish_requested=True),
        ResearchStopped('original arbitration scope closed') if raises else None)
    assert current['status'] == 'scope_closed'
    assert current['closure_reason'] == 'line_completed'
    assert current['closure_evidence']['line']['cycle_id'] == 'cycle-1'
    assert current['closure_evidence']['line']['direction_epoch'] == 1
    assert current['closure_evidence']['line']['phase'] == 'completed'
    assert 'verified_progress' not in current
    assert 'watchdog.scope_closed' in emitted_types(store, project)
    assert 'watchdog.diagnostic_failed' not in emitted_types(store, project)
    assert not service.active


@pytest.mark.asyncio
@pytest.mark.parametrize('control_only', [False, True])
async def test_normally_completed_project_closes_diagnosis(scene, control_only):
    service, store, project, _ = scene
    def complete(service, store, project, event):
        service.control.complete_project(project['id'])
        if not control_only:
            store.update_project(project['id'], status='completed')
    current = await run_diagnostic(scene, complete, ResearchStopped('project scope closed'))
    assert current['status'] == 'scope_closed'
    assert current['closure_reason'] == 'project_completed'
    assert current['closure_evidence']['control']['completed'] is True
    assert 'watchdog.diagnostic_failed' not in emitted_types(store, project)
    assert not store.list('watchdog_action', project['id'])


@pytest.mark.asyncio
@pytest.mark.parametrize(('changed', 'reason'), [
    ({'direction_epoch': 2, 'phase': 'completed', 'finish_requested': True}, 'direction_changed'),
    ({'cycle_id': 'cycle-2', 'phase': 'completed', 'finish_requested': True}, 'cycle_changed'),
    ({'finish_requested': True}, 'line_finish_requested'),
])
async def test_superseded_or_requested_line_closure_is_cancellation(scene, changed, reason):
    service, store, project, _ = scene
    current = await run_diagnostic(scene,
        lambda service, store, project, event: store.update_line(project['id'], 'line-01', **changed),
        ResearchStopped('scope changed'))
    assert current['status'] == 'cancelled'
    assert current['closure_reason'] == reason
    assert current['closure_evidence']['scope']['direction_epoch'] == 1
    assert current['closure_evidence']['scope']['cycle_id'] == 'cycle-1'
    assert 'verified_progress' not in current
    assert 'watchdog.cancelled' in emitted_types(store, project)
    assert 'watchdog.diagnostic_failed' not in emitted_types(store, project)


@pytest.mark.asyncio
@pytest.mark.parametrize('sync_stop', [False, True])
async def test_user_stop_cancels_even_when_line_has_completion_marker(scene, sync_stop):
    service, store, project, _ = scene
    def stop(service, store, project, event):
        store.update_line(project['id'], 'line-01', phase='completed', finish_requested=True)
        status = service.control.terminate(project['id'], 'user_requested')
        if sync_stop:
            store.sync_stop(project['id'], status)
    current = await run_diagnostic(scene, stop, ResearchStopped('user stopped'))
    assert current['status'] == 'cancelled'
    assert current['closure_reason'] == 'project_stopped'
    assert current['closure_evidence']['control']['stop_reason'] == 'user_requested'
    assert not service.control.allows_progress(project['id'], 1)
    assert 'watchdog.diagnostic_failed' not in emitted_types(store, project)


@pytest.mark.asyncio
@pytest.mark.parametrize('error', [RuntimeError('database write failed'), ResearchStopped('unexplained abort')])
async def test_real_error_or_still_live_scope_abort_needs_attention(scene, error):
    _, store, project, _ = scene
    current = await run_diagnostic(scene, lambda *args: None, error)
    assert current['status'] == 'needs_attention'
    assert current['error'] == str(error)
    assert 'closure_reason' not in current
    assert 'watchdog.diagnostic_failed' in emitted_types(store, project)


@pytest.mark.asyncio
async def test_real_error_is_not_hidden_by_concurrent_line_completion(scene):
    _, store, project, _ = scene
    current = await run_diagnostic(scene,
        lambda service, store, project, event: store.update_line(project['id'], 'line-01',
            phase='completed', finish_requested=True), RuntimeError('database write failed'))
    assert current['status'] == 'needs_attention'
    assert 'watchdog.diagnostic_failed' in emitted_types(store, project)


@pytest.mark.asyncio
@pytest.mark.parametrize('error', [ResearchStopped('scope closed'), RuntimeError('old lease failure')])
async def test_old_lease_cannot_close_or_fail_replacement_diagnosis(scene, error):
    _, store, project, _ = scene
    def replace(service, store, project, event):
        store.update_line(project['id'], 'line-01', phase='completed', finish_requested=True)
        store.patch('watchdog_event', event['id'], lease_token='replacement', status='diagnosing')
    current = await run_diagnostic(scene, replace, error)
    assert current['status'] == 'diagnosing' and current['lease_token'] == 'replacement'
    assert 'closure_reason' not in current and 'error' not in current
    assert not any(kind in {'watchdog.scope_closed', 'watchdog.cancelled',
        'watchdog.diagnostic_failed'} for kind in emitted_types(store, project))


@pytest.mark.asyncio
async def test_unknown_execution_receipt_is_retained_when_scope_closes(scene):
    _, store, project, event = scene
    store.put('execution', 'unknown-owner', {'task_id': event['id'], 'status': 'unknown'}, project['id'])
    current = await run_diagnostic(scene,
        lambda service, store, project, event: store.update_line(project['id'], 'line-01',
            phase='completed', finish_requested=True), ResearchStopped('scope closed'))
    assert current['status'] == 'scope_closed'
    assert current['closure_evidence']['unresolved_execution_ids'] == ['unknown-owner']
    assert store.get('execution', 'unknown-owner')['status'] == 'unknown'
    assert not store.list('watchdog_action', project['id'])


@pytest.mark.asyncio
async def test_cancelled_event_is_not_reclaimed_on_due_poll(scene):
    service, store, project, event = scene
    store.patch('watchdog_event', event['id'], status='cancelled', closure_reason='project_paused')
    now = datetime.now(timezone.utc).isoformat()
    store.put('watchdog_schedule', project['id'], {'next_due_at': now}, project['id'])
    await service.poll()
    current = store.get('watchdog_event', event['id'])
    assert current['status'] == 'cancelled' and current['lease_token'] == 'first'
    # A still-stalled scope may produce a fresh event after resumption, but the
    # cancelled diagnostic and its generation identity must remain terminal.
    await service.close()


@pytest.mark.asyncio
async def test_phase_completion_without_finish_flag_closes_successful_diagnosis(scene):
    current = await run_diagnostic(scene,
        lambda service, store, project, event: store.update_line(project['id'], 'line-01', phase='completed'))
    assert current['status'] == 'scope_closed'
    assert current['closure_reason'] == 'line_completed'


@pytest.mark.asyncio
@pytest.mark.parametrize(('status', 'reason'), [('completed', 'project_completed'),
    ('paused', 'project_paused'), ('terminated', 'project_stopped')])
async def test_project_closed_before_diagnosis_starts_has_terminal_record(scene, status, reason):
    _, store, project, _ = scene
    store.update_project(project['id'], status=status)
    current = await run_diagnostic(scene, lambda *args: None)
    assert current['status'] == ('scope_closed' if status == 'completed' else 'cancelled')
    assert current['closure_reason'] == reason


@pytest.mark.asyncio
async def test_missing_control_identity_does_not_prove_completion(scene):
    def lose_control(service, store, project, event):
        store.update_line(project['id'], 'line-01', phase='completed', finish_requested=True)
        with service.control._lock:
            service.control.projects.pop(project['id'])
    current = await run_diagnostic(scene, lose_control, ResearchStopped('control unknown'))
    assert current['status'] == 'needs_attention'
    assert 'closure_reason' not in current


@pytest.mark.asyncio
async def test_generated_cancelled_event_keeps_original_identity_after_resumption(scene):
    service, store, project, _ = scene
    store.put('watchdog_schedule', project['id'], {'next_due_at': datetime.now(timezone.utc).isoformat()}, project['id'])
    await service.poll()
    # line-02 has no manually seeded event, so this is the scheduler's own ID.
    old = store.list('watchdog_event', project['id'], line_id='line-02')[0]
    await service.close()
    service.active.clear()
    store.patch('watchdog_event', old['id'], status='cancelled', closure_reason='project_paused')
    store.patch('watchdog_schedule', project['id'], next_due_at=datetime.now(timezone.utc).isoformat())
    await service.poll()
    await service.close()
    assert store.get('watchdog_event', old['id'])['status'] == 'cancelled'
    newer = [event for event in store.list('watchdog_event', project['id'], line_id='line-02') if event['id'] != old['id']]
    assert len(newer) == 1 and newer[0]['lease_token'] != old['lease_token']


@pytest.mark.asyncio
async def test_cancelled_scope_with_unknown_sdk_owner_cannot_launch_replacement(scene):
    service, store, project, event = scene
    store.patch('watchdog_event', event['id'], status='cancelled', closure_reason='project_paused')
    service.control.register_process(project['id'], 'unknown-owner')
    store.put('execution', 'unknown-owner', {'task_id': event['id'], 'status': 'unknown'}, project['id'])
    store.put('watchdog_schedule', project['id'], {'next_due_at': datetime.now(timezone.utc).isoformat()}, project['id'])
    await service.poll()
    await service.close()
    events = store.list('watchdog_event', project['id'], line_id='line-01')
    assert len(events) == 1 and events[0]['status'] == 'cancelled'
    assert store.get('execution', 'unknown-owner')['status'] == 'unknown'


@pytest.mark.asyncio
@pytest.mark.parametrize('proof', ['control_receipt', 'cleanup_receipt'])
async def test_cancelled_diagnosis_reconciles_exit_and_resumes_without_worker_restart(scene, proof):
    service, store, project, event = scene
    store.patch('watchdog_event', event['id'], status='cancelled', closure_reason='project_paused')
    service.control.register_process(project['id'], 'unknown-owner')
    store.put('execution', 'unknown-owner', {'task_id': event['id'], 'status': 'unknown'}, project['id'])
    store.update_line(project['id'], 'line-02', phase='completed', finish_requested=True)
    store.put('watchdog_schedule', project['id'], {'next_due_at': datetime.now(timezone.utc).isoformat()}, project['id'])
    await service.poll()
    assert not service.active
    assert store.get('execution', 'unknown-owner')['status'] == 'unknown'
    assert len(store.list('watchdog_event', project['id'], line_id='line-01')) == 1

    if proof == 'control_receipt':
        service.control.complete_execution('unknown-owner')
    else:
        store.patch('execution', 'unknown-owner', exit_confirmed=True)
    store.patch('watchdog_schedule', project['id'], next_due_at=datetime.now(timezone.utc).isoformat())
    await service.poll()
    await asyncio.gather(*service.active.values())
    await service.poll()
    execution = store.get('execution', 'unknown-owner')
    assert execution['status'] == 'interrupted'
    assert execution['exit_reconciled'] is True and execution['exit_confirmed'] is True
    assert store.get('watchdog_event', event['id'])['status'] == 'cancelled'
    assert store.get('watchdog_event', event['id'])['lease_token'] == 'first'
    newer = [item for item in store.list('watchdog_event', project['id'], line_id='line-01') if item['id'] != event['id']]
    assert len(newer) == 1 and newer[0]['status'] == 'awaiting_progress'
    assert newer[0]['lease_token'] != 'first'
    assert 'output' not in execution
    await service.close()


@pytest.mark.asyncio
async def test_control_receipt_failure_does_not_abort_poller_or_prove_closure(scene, monkeypatch):
    def lose_receipt(service, store, project, event):
        store.update_line(project['id'], 'line-01', phase='completed', finish_requested=True)
        def unavailable(*args):
            raise ConnectionError('control receipt unavailable')
        monkeypatch.setattr(service.control, 'status', unavailable)
    current = await run_diagnostic(scene, lose_receipt, ResearchStopped('scope gate unavailable'))
    assert current['status'] == 'needs_attention'
    assert 'closure_reason' not in current
