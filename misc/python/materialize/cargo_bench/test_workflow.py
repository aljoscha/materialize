# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from materialize import MZ_ROOT
from materialize.cargo_bench.targets import BenchTarget, BuiltBench


@pytest.mark.parametrize("ancestor", [False, True])
@pytest.mark.parametrize("pattern", [None, "^plumbing/shard_metrics_gather/"])
def test_benchmark_filter_forwarded(tmp_path: Path, monkeypatch, ancestor, pattern):
    spec = importlib.util.spec_from_file_location(
        "cargo_bench_workflow", MZ_ROOT / "test/cargo-bench/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    workflow = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, workflow)
    spec.loader.exec_module(workflow)
    monkeypatch.setattr(workflow, "cargo_bench_dir", lambda: tmp_path)
    monkeypatch.setattr(workflow, "loaded_image_digest", lambda *args: None)
    monkeypatch.setattr(workflow, "compare", lambda *args: SimpleNamespace(results=[]))
    calls = []

    def run_bench(binary, args, *rest):
        calls.append((binary.executable.name, args))
        return None

    monkeypatch.setattr(workflow, "run_bench", run_bench)
    target = BenchTarget("test-package", "benches", ())
    current = BuiltBench(target.package, target.name, tmp_path / "current", tmp_path)
    previous = BuiltBench(target.package, target.name, tmp_path / "ancestor", tmp_path)
    result = workflow.run_benches(
        [current],
        [previous] if ancestor else [],
        [target],
        [target] if ancestor else [],
        {},
        tmp_path,
        0.1,
        benchmark_filter=pattern,
    )
    assert result == ([], [], [], [])
    prefix = [pattern] if pattern is not None else []
    expected = [("current", [*prefix, "--baseline-lenient", "ancestor"])]
    if ancestor:
        expected.insert(0, ("ancestor", [*prefix, "--save-baseline", "ancestor"]))
    assert calls == expected
