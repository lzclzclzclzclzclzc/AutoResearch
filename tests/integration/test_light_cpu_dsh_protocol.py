"""Durable light CPU protocol: admission, launch ownership and publication."""
import concurrent.futures
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil
import pytest

from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor, ControlUnavailable
from backend.runtime.light_cpu import LightCpuService
from backend.runtime.runner import ResourceConflict, ResourceService


def eventually(predicate, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.02)
    assert predicate()


@pytest.fixture
def runtime(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        'topic': 'DSH light CPU', 'mode': 'demo', 'client_request_id': 'dsh-light',
        'max_runtime_seconds': 120,
    })['id'])
    control = ControlSupervisor(tmp_path / 'control')
    control.register_project(project['id'], project['deadline_at'])
    store.put('agent', project['id'] + ':line-01/implementation', {'role': 'implementation'}, project['id'])
    resources = ResourceService(store.path, control, {
        'cpu_cores': 4, 'memory_total_bytes': 512 * 1024**2,
        'memory_available_bytes': 512 * 1024**2, 'gpus': [],
    })
    services = []
    def make_service():
        service = LightCpuService(tmp_path, control, resources, 'runner', 'generation', owns_runner_lock=True)
        services.append(service)
        return service
    try:
        yield tmp_path, store, project, control, resources, make_service
    finally:
        for service in services:
            service.close()
        control.close()


def request(project, **changes):
    return {
        'research_id': project['id'], 'agent_id': 'line-01/implementation', 'role': 'implementation',
        'line_id': 'line-01', 'execution_id': 'owner:light:call', 'parent_execution_id': 'owner',
        'control_generation': 1, 'code': 'result = 42', 'evidence_ids': [],
        'operation': 'prepare', 'launch_token': 'invocation-one', **changes,
    }


def prepared(service, payload):
    service.operation(payload)
    return eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['state'] == 'prepared' else None))


def test_prepare_returns_while_evidence_copy_is_blocked_and_reserves_memory(runtime, monkeypatch):
    _, store, project, _, resources, make_service = runtime
    import shutil
    original = shutil.copyfile
    entered, release = threading.Event(), threading.Event()
    source = store.data_dir / 'evidence.txt' if hasattr(store, 'data_dir') else Path(store.path).parent / 'evidence.txt'
    source.write_text('input')
    artifact = store.register_artifact(project['id'], source, line_id='line-01')
    def delayed_copy(source, destination, *args, **kwargs):
        if Path(source).name != 'light_cpu_child.py':
            entered.set()
            assert release.wait(5)
        return original(source, destination, *args, **kwargs)
    monkeypatch.setattr(shutil, 'copyfile', delayed_copy)
    service = make_service()
    payload = request(project, evidence_ids=[artifact['id']])
    try:
        response = service.operation(payload)
        assert response['state'] == 'preparing' and not response['result_ready']
        assert entered.wait(2)
        assert resources.light_jobs()[0]['execution_backend'] == 'dsh'
        with pytest.raises(ResourceConflict, match='内存'):
            service.operation(request(project, execution_id='second-call'))
        assert 'second-call' not in service.jobs
    finally:
        release.set()
    eventually(lambda: service.operation({**payload, 'operation': 'status'})['state'] == 'prepared')


def test_parallel_replays_claim_one_launch_token_and_preserve_stable_identity(runtime):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        responses = list(pool.map(service.operation, [payload] * 6))
    assert {value['execution_id'] for value in responses} == {'owner:light:call'}
    assert len(resources.light_jobs()) == 1
    prepared(service, payload)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(service.operation, [{**payload, 'operation': 'claim', 'launch_token': token}
            for token in ('one', 'two')]))
    assert sum(claim['ready_to_spawn'] for claim in claims) == 1
    winner = next(index for index, claim in enumerate(claims) if claim['ready_to_spawn'])
    token = ('one', 'two')[winner]
    assert service.operation({**payload, 'operation': 'claim', 'launch_token': token})['spawn'] == claims[winner]['spawn']
    assert claims[winner]['spawn']['argv'][0] == sys.executable
    with pytest.raises(ValueError, match='内容'):
        service.operation({**payload, 'code': 'result=99'})


def test_failed_admission_leaves_no_phantom_job_and_retry_can_reserve(runtime, monkeypatch):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    original = resources.reserve_light
    with monkeypatch.context() as patch:
        patch.setattr(resources, 'reserve_light', lambda job: (_ for _ in ()).throw(ResourceConflict('busy')))
        with pytest.raises(ResourceConflict):
            service.operation(payload)
        assert not service.jobs
    assert service.operation(payload)['execution_id'] == payload['execution_id']
    assert len(resources.light_jobs()) == 1


def test_cancel_before_claim_is_durable_and_replay_never_spawns(runtime):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'cancel'})
    result = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert result['state'] == 'cancelled' and result['result']['process_tree_exited']
    assert not service.operation({**payload, 'operation': 'claim'})['ready_to_spawn']
    service.close()
    restored = make_service()
    assert restored.operation(payload)['state'] == 'cancelled'
    assert resources.light_jobs()[0]['state'] == 'cancelled'


def test_complete_requires_launch_owner_and_exit_proof_and_waits_for_publication(runtime, monkeypatch):
    _, _, project, control, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    claim = service.operation({**payload, 'operation': 'claim'})
    directory = Path(claim['spawn']['cwd'])
    (directory / 'result.json').write_text('{"result": 42}')
    entered, release = threading.Event(), threading.Event()
    original = service._artifacts
    def delayed_artifacts(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)
    monkeypatch.setattr(service, '_artifacts', delayed_artifacts)
    completion = {**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True}
    with pytest.raises(PermissionError):
        service.operation({**completion, 'launch_token': 'wrong-owner'})
    unproven = service.operation({**completion, 'process_tree_exited': False})
    assert not unproven['result_ready'] and resources.light_jobs()[0]['state'] not in {'completed', 'cancelled'}
    try:
        value = service.operation(completion)
        assert not value['result_ready']
        assert entered.wait(2)
        assert not service.operation({**payload, 'operation': 'status'})['result_ready']
        assert resources.light_jobs()[0]['state'] == 'finalizing'
    finally:
        release.set()
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == 'completed' and done['result']['result'] == 42
    assert done['result']['artifact']['name'] == 'result.json'
    assert control.status(project['id'])['unfinished'] == []
    assert service.operation(completion)['result']['artifact']['id'] == done['result']['artifact']['id']


def test_runner_restart_keeps_claim_without_pid_reserved_and_never_regrants(runtime):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'claim'})
    service.close()
    restored = make_service()
    observed = restored.operation({**payload, 'operation': 'status', 'launch_token': 'new-invocation'})
    assert not observed['result_ready'] and not observed['ready_to_spawn']
    assert not resources.light_jobs()[0].get('process_tree_exited')
    assert not restored.operation({**payload, 'operation': 'claim', 'launch_token': 'new-invocation'})['ready_to_spawn']
    with pytest.raises(ResourceConflict, match='内存'):
        restored.operation(request(project, execution_id='another-job'))


def test_runner_restart_does_not_terminate_live_dsh_process(runtime):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    claim = service.operation({**payload, 'operation': 'claim'})
    child = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'],
        creationflags=0x08000000 if os.name == 'nt' else 0)
    try:
        directory = Path(claim['spawn']['cwd'])
        (directory / 'bootstrap.receipt.json').write_text(json.dumps({
            'pid': child.pid, 'create_time': psutil.Process(child.pid).create_time(),
            'launch_token': payload['launch_token'], 'ready': True,
        }))
        assert service.operation({**payload, 'operation': 'status'})['state'] == 'running'
        # Simulate a crash after identity persistence but before writing the
        # bootstrap gate. Recovery must finish that handshake without spawning.
        (directory / 'launch-gate.json').unlink()
        service.close()
        restored = make_service()
        eventually(lambda: (directory / 'launch-gate.json').exists())
        assert child.poll() is None
        observed = restored.operation({**payload, 'operation': 'status'})
        assert observed['state'] == 'running' and not observed['result_ready']
        assert not resources.light_jobs()[0].get('process_tree_exited')
    finally:
        child.kill()
        child.wait(timeout=5)


def test_status_and_completion_remain_available_after_progress_gate_closes(runtime):
    _, _, project, control, _, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'claim'})
    control.terminate(project['id'])
    value = service.operation({**payload, 'operation': 'status'})
    assert value['stop_requested']
    service.operation({**payload, 'operation': 'complete', 'exit_code': 1, 'process_tree_exited': True})
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == 'cancelled'


def test_completion_checks_stop_gate_without_waiting_for_broadcast_or_status(runtime):
    _, _, project, control, _, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'claim'})
    control.terminate(project['id'])
    service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == 'cancelled'


def test_cancel_before_delayed_prepare_is_durable_and_does_not_consume_capacity(runtime):
    _, _, project, control, resources, make_service = runtime
    service, payload = make_service(), request(project)
    cancelled = service.operation({**payload, 'operation': 'cancel'})
    assert cancelled['state'] == 'cancelled' and cancelled['result_ready']
    service.close()
    restored = make_service()
    replay = restored.operation(payload)
    assert replay['state'] == 'cancelled' and not replay['ready_to_spawn']
    assert control.status(project['id'])['unfinished'] == []
    assert resources.light_jobs()[0]['process_creation_started'] is False
    prepared(restored, request(project, execution_id='new-independent-call'))
    with pytest.raises(ValueError, match='内容'):
        restored.operation({**payload, 'code': 'result = 99'})
    with pytest.raises(PermissionError, match='binding'):
        restored.operation({**payload, 'parent_execution_id': 'different-parent'})


def test_pre_admission_cancellation_does_not_require_control_transport(runtime, monkeypatch):
    _, _, project, control, _, make_service = runtime
    service, payload = make_service(), request(project)
    with monkeypatch.context() as patch:
        def unavailable(*args, **kwargs):
            raise ControlUnavailable('transport offline')
        patch.setattr(control, 'status', unavailable)
        value = service.operation({**payload, 'operation': 'cancel'})
    assert value['state'] == 'cancelled' and value['result_ready']
    assert service.operation(payload)['state'] == 'cancelled'


def test_lost_completion_ack_recovers_after_restart_without_relaunch(runtime, monkeypatch):
    _, _, project, control, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    claim = service.operation({**payload, 'operation': 'claim'})
    (Path(claim['spawn']['cwd']) / 'result.json').write_text('{"result":42}')
    original = control.complete_execution
    with monkeypatch.context() as patch:
        def lost_ack(execution_id):
            original(execution_id)
            raise ControlUnavailable('completion ACK lost')
        patch.setattr(control, 'complete_execution', lost_ack)
        service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
        eventually(lambda: resources.light_jobs()[0]['state'] == 'completed')
        assert not service.operation({**payload, 'operation': 'status'})['result_ready']
        service.close()
    restored = make_service()
    done = eventually(lambda: (value if (value := restored.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['result']['result'] == 42
    assert not restored.operation({**payload, 'operation': 'claim', 'launch_token': 'new-invocation'})['ready_to_spawn']
    assert control.status(project['id'])['unfinished'] == []


def test_closed_runner_rejects_late_completion_writes(runtime):
    _, _, project, _, resources, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'claim'})
    service.close()
    restored = make_service()
    with pytest.raises(ControlUnavailable):
        service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
    assert resources.light_jobs()[0]['state'] == 'claimed'
    assert not restored.operation({**payload, 'operation': 'status'})['result_ready']


def test_invalid_result_preview_finishes_as_failure_instead_of_stalling_publication(runtime):
    _, _, project, _, _, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    claim = service.operation({**payload, 'operation': 'claim'})
    (Path(claim['spawn']['cwd']) / 'result.json').write_text('invalid preview')
    service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == 'execution_failed'
    assert done['result']['process_tree_exited']


def test_bootstrap_metadata_and_temporary_files_are_never_published_as_artifacts(runtime):
    _, _, project, _, _, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    claim = service.operation({**payload, 'operation': 'claim'})
    directory = Path(claim['spawn']['cwd'])
    (directory / 'result.json').write_text('{"result":42}')
    (directory / 'dsh-context.json.tmp').write_text('private launch metadata')
    (directory / 'bootstrap.receipt.json.999.pending').write_text('private identity')
    service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert [artifact['name'] for artifact in done['result']['output_artifacts']] == ['result.json']


def test_failed_observation_after_native_success_is_not_published_as_success(runtime):
    _, _, project, _, _, make_service = runtime
    service, payload = make_service(), request(project)
    prepared(service, payload)
    service.operation({**payload, 'operation': 'claim'})
    service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True,
        'error': 'Control observation failed'})
    done = eventually(lambda: (value if (value := service.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == 'execution_failed'


@pytest.mark.parametrize('phase', ['prepare', 'publish'])
def test_close_waits_for_workspace_workers_before_releasing_runner_ownership(runtime, monkeypatch, phase):
    _, _, project, _, _, make_service = runtime
    service, payload = make_service(), request(project)
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    if phase == 'prepare':
        import shutil
        original = shutil.copyfile
        def block(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            return original(*args, **kwargs)
        monkeypatch.setattr(shutil, 'copyfile', block)
        service.operation(payload)
    else:
        prepared(service, payload)
        service.operation({**payload, 'operation': 'claim'})
        original = service._artifacts
        def block(*args, **kwargs):
            entered.set()
            assert release.wait(5)
            return original(*args, **kwargs)
        monkeypatch.setattr(service, '_artifacts', block)
        service.operation({**payload, 'operation': 'complete', 'exit_code': 0, 'process_tree_exited': True})
    assert entered.wait(2)
    def close():
        service.close()
        closed.set()
    thread = threading.Thread(target=close)
    thread.start()
    try:
        assert not closed.wait(.15)
    finally:
        release.set()
        thread.join(5)
    assert closed.is_set()
    restored = make_service()
    done = eventually(lambda: (value if (value := restored.operation({**payload, 'operation': 'status'}))['result_ready'] else None))
    assert done['state'] == ('cancelled' if phase == 'prepare' else 'completed')


@pytest.mark.parametrize('entry', ['cancel_parent', 'stop_project'])
def test_late_cancellation_on_closed_runner_cannot_release_replacement_claim(runtime, entry):
    _, _, project, _, resources, make_service = runtime
    previous, payload = make_service(), request(project)
    prepared(previous, payload)
    previous.close()
    replacement = make_service()
    claimed = replacement.operation({**payload, 'operation': 'claim'})
    assert claimed['owns_launch'] and claimed['spawn']
    getattr(previous, entry)(payload['parent_execution_id'] if entry == 'cancel_parent' else project['id'])
    persisted = next(job for job in resources.light_jobs() if job['execution_id'] == payload['execution_id'])
    assert persisted['state'] == 'claimed'
    assert persisted['launch_token'] == payload['launch_token']
    assert not persisted.get('process_tree_exited')
