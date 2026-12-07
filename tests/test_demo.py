import importlib.util
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


def load_demo():
    path = Path(__file__).resolve().parents[1] / "scripts/demo.py"
    spec = importlib.util.spec_from_file_location("leasework_demo", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_real_http_and_crashed_worker_demo():
    module = load_demo()
    assert module.run_demo() == {
        "jobs": 5,
        "submission_replays": 5,
        "normal_worker_processes": 2,
        "normal_jobs_processed": 1,
        "crashed_worker_exit_code": 7,
        "recovered_leases": 1,
        "stale_results_rejected": 2,
        "attempts": 8,
        "events": 21,
        "states": {"queued": 0, "running": 0, "succeeded": 3, "dead": 1, "cancelled": 1},
    }


def test_worker_startup_failure_cleans_started_child_and_database(monkeypatch):
    module = load_demo()
    launch = subprocess.Popen
    children, databases = [], []

    def fail_second(command, **kwargs):
        if children:
            raise OSError("synthetic process startup failure")
        databases.append(Path(command[4]))
        child = launch([sys.executable, "-c", "import time; time.sleep(30)"], **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(
        module,
        "subprocess",
        SimpleNamespace(
            Popen=fail_second,
            PIPE=subprocess.PIPE,
            CREATE_NO_WINDOW=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        ),
    )
    try:
        with pytest.raises(OSError, match="synthetic process startup failure"):
            module.run_demo()
        assert children[0].poll() is not None
        assert not databases[0].parent.exists()
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)
