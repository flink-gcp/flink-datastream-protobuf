# Copyright 2026 The flink-gcp authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check how the Verify workflow's Retained jobs select Flink runtimes, with a recording `just`."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
STUB = Path(__file__).with_name("record-just-stub.sh")
JOB = yaml.safe_load((ROOT / ".github/workflows/verify.yaml").read_text())["jobs"]["retained-baseline"]
SELECTION = "Select the Flink versions that the retained bundle was read with"
SELECTED = "steps.runtimes.outputs.flink != ''"


@pytest.fixture
def just(tmp_path):
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "just").symlink_to(STUB)
    assert shutil.which("just", path=str(tools)) == str(tools / "just")
    return {"PATH": f"{tools}{os.pathsep}{os.environ['PATH']}", "STUB_CALLS": str(tmp_path / "calls")}


def run_selection(tmp_path, just, outside_window, **env):
    step = next(step for step in JOB["steps"] if step.get("name") == SELECTION)
    output = tmp_path / "output"
    # GitHub runs a step with `bash -e {0}` when the workflow sets no default shell.
    result = subprocess.run(["bash", "--noprofile", "--norc", "-e", "-c", step["run"]],
                            env={**os.environ, **just, "BUNDLE": "/bundle", "OUTSIDE_WINDOW": outside_window,
                                 "GITHUB_OUTPUT": str(output), **env},
                            cwd=tmp_path, capture_output=True, text=True, check=False)
    calls = (tmp_path / "calls").read_text().split("----\n")[0].splitlines()
    return result, calls, output.read_text() if output.exists() else None


@pytest.mark.parametrize(("outside_window", "printed", "arguments", "notice"), [
    ("false", "2.2.1 2.3.0", [], False),
    ("true", "", ["--outside-window"], True),
])
def test_selection_passes_the_declaration_and_outputs_the_versions(tmp_path, just, outside_window, printed,
                                                                   arguments, notice):
    result, calls, output = run_selection(tmp_path, just, outside_window, STUB_STDOUT=printed)
    assert result.returncode == 0, result.stderr
    assert calls == ["baseline-window-runtimes", "/bundle", *arguments]
    assert output == f"flink={printed}\n"
    assert ("::notice::" in result.stdout) == notice


def test_selection_fails_when_the_tool_refuses_the_bundle(tmp_path, just):
    result, _, output = run_selection(tmp_path, just, "false", STUB_EXIT="1")
    assert result.returncode != 0
    assert output is None


def test_every_bundle_declares_whether_it_is_outside_the_window():
    entries = JOB["strategy"]["matrix"]["include"]
    for entry in entries:
        # Bundle-wide entries add false; only a tag-specific entry from a window move may declare true.
        assert entry["outside-window"] is ("tag" in entry), entry
    assert {entry["bundle"] for entry in entries if "tag" not in entry} == set(JOB["strategy"]["matrix"]["bundle"])


def test_restores_and_consumers_run_only_with_a_selected_version():
    steps = JOB["steps"]
    after = steps[next(index for index, step in enumerate(steps) if step.get("name") == SELECTION) + 1:]
    comparisons = [step for step in after if "api-compat" in step.get("run", "")]
    # A bundle declared outside the window keeps only its API comparison, so that step runs without a version.
    assert len(comparisons) == 1 and "if" not in comparisons[0], comparisons
    gated = [step for step in after if step not in comparisons and step.get("if") != "failure()"]
    assert any("baseline-upgrade" in step.get("run", "") for step in gated)
    assert any("baseline-consume" in step.get("run", "") for step in gated)
    for step in gated:
        assert SELECTED in step.get("if", ""), step.get("name", step.get("uses"))
