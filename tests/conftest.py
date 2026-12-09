import json
import sys
from pathlib import Path

import boto3
import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import simlab  # noqa: E402

from sqs_simulator import Simulator  # noqa: E402

FIX = HERE / "fixtures"


def scenario_files() -> list:
    return sorted(p.name for p in (FIX / "real").glob("*.json"))


def replay(scenario: dict) -> dict:
    """Run one scenario in a fresh simulator and return its masked recording."""
    with Simulator() as sim:
        client = boto3.client("sqs", region_name=simlab.REGION, aws_access_key_id="testing",
                              aws_secret_access_key="testing")
        return simlab.mask(simlab.run(scenario, client, clock=sim.clock))      # waits move the clock, no sleeping


@pytest.fixture()
def sqs():
    with Simulator() as sim:
        client = boto3.client("sqs", region_name="ap-southeast-1", aws_access_key_id="testing",
                              aws_secret_access_key="testing")
        client.simulator = sim
        yield client


def load(kind: str, name: str) -> list:
    return json.loads((FIX / kind / name).read_text())
# the fixtures are loaded here, after pytest-cov has started; pyproject.toml turns off the pytest11 entry point, which
# would import the package earlier. PLUGIN_INSTALLED tells the docs test whether a child pytest gets the entry point.
import importlib.metadata as _md  # noqa: E402

PLUGIN_INSTALLED = any(ep.value == "sqs_simulator.pytest_plugin" for ep in _md.entry_points(group="pytest11"))
pytest_plugins = ["sqs_simulator.pytest_plugin"]
