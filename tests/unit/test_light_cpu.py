import pytest
from backend.runtime.light_cpu import validate_numeric_code


@pytest.mark.parametrize("code", [
    "import os; os.system('echo allowed')", "import socket", "import torch",
    "result = open('data.txt').read()", "result = (1).__class__.__mro__",
    "import math; result = getattr(math, 'sin')(0)", "exec('result=1')",
    "import math; math.sin = print", "import json; result=json.__dict__",
    "import numpy as np; import pandas as pd; result=pd.DataFrame(np.eye(2))",
    "class Sample:\n    def value(self):\n        import os\n        return os.getcwd()\nresult=Sample().value()",
])
def test_python_capabilities_are_not_restricted(code):
    tree, _, _ = validate_numeric_code(code)
    compile(tree, '<test>', 'exec')


@pytest.mark.parametrize("code", ["result =", "return 1", "break"])
def test_invalid_python_is_rejected(code):
    with pytest.raises(SyntaxError):
        validate_numeric_code(code)


def test_scientific_json_preserves_nonfinite_lexemes_as_explicit_markers():
    import json
    from backend.runtime.scientific_json import loads,numeric_status
    value=loads('{"nan":NaN,"positive":Infinity,"negative":-Infinity,"overflow":1e400,"normal":1.25}')
    assert value["nan"]=={"value":"NaN","numeric_status":"non_finite"}
    assert value["positive"]["value"]=="Infinity"
    assert value["negative"]["value"]=="-Infinity"
    assert value["overflow"]["value"]=="1e400"
    assert value["normal"]==1.25
    assert numeric_status(value)=="non_finite"
    json.dumps(value,allow_nan=False)


def test_workspace_rule_covers_all_compute_roles_without_code_whitelist():
    from packages.prompts.roles import role_prompt
    from packages.contracts.research import Role
    for role in (Role.EXPLORATION, Role.CRITIC, Role.IMPLEMENTATION, Role.VERIFY):
        prompt = role_prompt(role)
        assert '工作区约束适用于所有角色' in prompt
        assert '用户提供的只读数据目录' in prompt
        assert 'workspace_dir' in prompt and 'data_dir' in prompt
        assert '不设导入、函数、属性、语法或调用白名单' in prompt


def _make_light_cpu_env(tmp_path):
    from backend.persistence.store import Store
    from backend.runtime.control import ControlSupervisor
    from backend.runtime.light_cpu import LightCpuService
    from backend.runtime.runner import ResourceService

    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        'topic': 'Unified light CPU', 'mode': 'demo', 'client_request_id': 'unified-light',
        'max_runtime_seconds': 120,
    })['id'])
    control = ControlSupervisor(tmp_path / 'control')
    control.register_project(project['id'], project['deadline_at'])
    store.put('agent', project['id'] + ':line-01/implementation', {'role': 'implementation'}, project['id'])
    resources = ResourceService(store.path, control, {
        'cpu_cores': 4, 'memory_total_bytes': 2 * 1024**3,
        'memory_available_bytes': 2 * 1024**3, 'gpus': [],
    })
    service = LightCpuService(tmp_path, control, resources, 'runner-1', 'gen-1', owns_runner_lock=True)
    return store, project, control, resources, service


def test_execute_drives_single_dsh_protocol_ledger_and_bootstrap(tmp_path):
    import json
    from pathlib import Path

    store, project, control, resources, service = _make_light_cpu_env(tmp_path)
    source = tmp_path / 'input.json'
    source.write_text('{"x": 21}', encoding='utf-8')
    evidence = store.register_artifact(project['id'], source, 'application/json', line_id='line-01')

    trace = []
    original_operation = service.dsh.operation

    def spy_operation(payload, **kwargs):
        result = original_operation(payload, **kwargs)
        trace.append((payload.get('operation'), kwargs.get('process_owner', 'dsh'), result['state']))
        return result

    service.dsh.operation = spy_operation
    payload = {
        'research_id': project['id'],
        'agent_id': 'line-01/implementation',
        'role': 'implementation',
        'line_id': 'line-01',
        'execution_id': 'unified-exec-1',
        'control_generation': 1,
        'evidence_ids': [evidence['id']],
        'code': (
            "from pathlib import Path\n"
            "marker = Path('runs.txt')\n"
            "marker.write_text(str((int(marker.read_text()) if marker.exists() else 0) + 1))\n"
            f"result = evidence[{evidence['id']!r}]['data']['x'] * 2\n"
        ),
    }
    try:
        result = service.execute(payload)
        assert result['state'] == 'completed'
        assert result['result'] == 42
        assert result['execution_backend'] == 'dsh'
        assert result['process_owner'] == 'runner'
        assert result['process_tree_exited'] is True
        assert result['reconciliation_pending'] is False
        assert 'code' not in result and 'launch_token' not in result

        ops = [op for op, _, _ in trace]
        assert ops[0] == 'prepare' and trace[0][1] == 'runner'
        assert 'claim' in ops
        assert 'status' in ops
        assert ops[-1] == 'complete'
        assert ops.index('prepare') < ops.index('claim') < ops.index('status') < ops.index('complete')

        workspace = Path(result['workspace_dir'])
        for expected in ('dsh-context.json', 'bootstrap.claim', 'bootstrap.receipt.json',
                         'launch-gate.json', 'inputs.json', 'analysis.py', 'run_numeric.py', 'result.json'):
            assert (workspace / expected).exists(), f'missing {expected}'
        receipt = json.loads((workspace / 'bootstrap.receipt.json').read_text(encoding='utf-8'))
        assert result['pid'] == receipt['pid']

        jobs = resources.light_jobs()
        assert len(jobs) == 1
        assert jobs[0]['execution_backend'] == 'dsh'
        assert jobs[0]['state'] == 'completed'
        assert control.status(project['id'])['unfinished'] == []

        # Both execute() replay and DSH operation() replay share the single ledger entry.
        replay_exec = service.execute(payload)
        assert replay_exec['artifact']['id'] == result['artifact']['id']
        replay_dsh = service.operation({**payload, 'operation': 'prepare', 'launch_token': 'replay-token'})
        assert replay_dsh['result_ready'] is True
        assert replay_dsh['result']['artifact']['id'] == result['artifact']['id']
        assert (workspace / 'runs.txt').read_text(encoding='utf-8') == '1'
    finally:
        service.close()
        control.close()


def test_execute_stop_project_cancels_through_unified_dsh_protocol(tmp_path):
    import concurrent.futures
    import json
    import time
    from pathlib import Path

    _, project, control, resources, service = _make_light_cpu_env(tmp_path)
    payload = {
        'research_id': project['id'],
        'agent_id': 'line-01/implementation',
        'role': 'implementation',
        'line_id': 'line-01',
        'execution_id': 'unified-stop-1',
        'control_generation': 1,
        'code': 'import time\nwhile True:\n    time.sleep(0.1)',
    }
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(service.execute, payload)
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                if service.jobs.get('unified-stop-1', {}).get('state') == 'running':
                    break
                time.sleep(0.02)
            assert service.jobs['unified-stop-1']['state'] == 'running'
            service.stop_project(project['id'], 'user_requested')
            stopped = future.result(timeout=8)

        assert stopped['state'] == 'cancelled'
        assert stopped['execution_backend'] == 'dsh'
        assert stopped['stop_reason'] == 'user_requested'
        assert stopped['process_tree_exited'] is True
        assert stopped['reconciliation_pending'] is False
        assert not service.processes
        cancel_marker = json.loads((Path(stopped['workspace_dir']) / 'cancel.json').read_text(encoding='utf-8'))
        assert cancel_marker['reason'] == 'user_requested'
        assert len(resources.light_jobs()) == 1
        assert resources.light_jobs()[0]['state'] == 'cancelled'
        assert control.status(project['id'])['unfinished'] == []
    finally:
        service.close()
        control.close()


def test_reconcile_on_startup_unifies_legacy_and_runner_dsh_recovery(tmp_path):
    from backend.runtime.control import timestamp
    from backend.runtime.light_cpu import LIGHT_CPU_MEMORY_BYTES, LightCpuService

    _, project, control, resources, service = _make_light_cpu_env(tmp_path)
    try:
        runner_job = {
            'execution_id': 'crashed-runner-dsh', 'research_id': project['id'],
            'agent_id': 'line-01/implementation', 'role': 'implementation', 'line_id': 'line-01',
            'content_hash': 'hash-1', 'execution_backend': 'dsh', 'process_owner': 'runner',
            'state': 'starting', 'light_cpu': True, 'cpu_cores': 1, 'memory_bytes': LIGHT_CPU_MEMORY_BYTES,
            'gpu_uuids': [], 'control_generation': 1, 'control_epoch': control.epoch,
            'deadline_at': timestamp(project['deadline_at']), 'pid': None, 'process_creation_started': False,
        }
        dsh_job = {
            **runner_job, 'execution_id': 'live-external-dsh', 'content_hash': 'hash-2',
            'process_owner': 'dsh', 'state': 'claimed', 'launch_token': 'tok-1',
            'process_creation_started': True, 'workspace_dir': str(tmp_path / 'light_cpu' / 'ext'),
            'log_path': str(tmp_path / 'light_cpu' / 'ext' / 'stdout.log'),
            'result_path': str(tmp_path / 'light_cpu' / 'ext' / 'result.json'),
        }
        resources.reserve_light(runner_job)
        resources.reserve_light(dsh_job)
        control.register_process(project['id'], 'crashed-runner-dsh', kind='light_cpu_dsh')
        service.close()

        restarted = LightCpuService(tmp_path, control, resources, 'runner-2', 'gen-2', owns_runner_lock=True)
        try:
            recovered = restarted.jobs['crashed-runner-dsh']
            assert recovered['state'] == 'interrupted'
            assert recovered['process_tree_exited'] is True
            assert recovered['reconciliation_pending'] is False
            assert recovered['recovery_proof_reason'] == 'previous_runner_exited_before_creation'

            external = restarted.jobs['live-external-dsh']
            assert external['state'] == 'claimed'
            assert not external.get('process_tree_exited')
            assert control.status(project['id'])['unfinished'] == []
        finally:
            restarted.close()
    finally:
        control.close()


def test_execute_validates_role_agent_and_code_before_reserving_ledger(tmp_path):
    _, project, control, resources, service = _make_light_cpu_env(tmp_path)
    base = {
        'research_id': project['id'], 'agent_id': 'line-01/implementation',
        'role': 'implementation', 'control_generation': 1, 'code': 'result = 1',
    }
    try:
        with pytest.raises(ValueError):
            service.execute({**base, 'role': 'boss'})
        with pytest.raises(ValueError):
            service.execute({**base, 'role': 'exploration'})
        with pytest.raises(ValueError):
            service.execute({**base, 'role': 'verify', 'agent_id': 'line-01/verify'})
        with pytest.raises(SyntaxError):
            service.execute({**base, 'code': 'result ='})
        assert resources.light_jobs() == []
        assert service.jobs == {}
    finally:
        service.close()
        control.close()
