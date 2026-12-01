import pytest
import desktop.dlmgr as mod

CASES = [
    ("dlm_speed_live", (1,)),
    ("dlm_range_probe", (1,)),
    ("dlm_callback_task", (1,)),
    ("dlm_open_encoding", (1,)),
    ("dlm_delete_files", (1,)),
    ("dlm_progress_monotonic", (1,)),
    ("load_dlmgr", (1,)),
    ("build_dlmgr", (1,)),
    ("render_dlmgr", (1,)),
    ("validate_dlmgr", (1,)),
    ("metrics_dlmgr", (1,)),
    ("audit_dlmgr", (1,)),
    ("fallback_dlmgr", (1,)),
    ("determinism_dlmgr", (1,)),
    ("replay_dlmgr", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
