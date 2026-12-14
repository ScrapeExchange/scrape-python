"""Tests for the channel-server Task 7 acceptance gate script."""

from __future__ import annotations

import importlib.util
import io
import sys
import tempfile
import unittest
from collections.abc import Sequence
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import ModuleType

GIB: float = float(2**30)

SCRIPT_PATH: Path = (
    Path(__file__).resolve().parents[2]
    / "backlog-server"
    / "channel-server"
    / "scripts"
    / "acceptance_gate.py"
)


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "acceptance_gate", SCRIPT_PATH
    )
    if spec is None or spec.loader is None:
        raise AssertionError(f"cannot load {SCRIPT_PATH}")
    module: ModuleType = importlib.util.module_from_spec(spec)
    sys.modules["acceptance_gate"] = module
    spec.loader.exec_module(module)
    return module


gate: ModuleType = _load_script()


def _run(**overrides: float) -> dict[str, float]:
    values: dict[str, float] = {
        "growth": 10.0 * GIB,
        "residual": 0.1 * GIB,
        "scan_pages_ok": 1000.0,
        "scan_pages_target": 1000.0,
        "scan_errors": 0.0,
        "writes_attempted": 100000.0,
        "writes_ok": 90000.0,
        "pop_retries": 0.0,
        "busy_replies": 0.0,
        "writes_ok_per_s": 100.0,
        "p99_all_ms": 10.0,
    }
    values.update(overrides)
    return values


def _runs() -> dict[str, dict[str, float]]:
    return {
        "A1": _run(),
        "B1": _run(growth=2.0 * GIB),
        "C1": _run(growth=1.0 * GIB, writes_ok_per_s=95.0, p99_all_ms=11.0),
        "A2": _run(),
        "C2": _run(growth=1.0 * GIB, writes_ok_per_s=95.0, p99_all_ms=11.0),
    }


def _render(values: dict[str, float]) -> str:
    lines: list[str] = []
    for key, value in values.items():
        if key in gate.INTEGER_KEYS:
            lines.append(f"{key}={int(value)}")
        else:
            lines.append(f"{key}={value}")
    return "\n".join(lines) + "\n"


class ParseRunTests(unittest.TestCase):
    def test_ignores_non_measurement_lines(self) -> None:
        text: str = (
            "channel-load starting\n"
            "INFO growth=999\n"
            "writes_ok = 5\n"
            "later growth=7\n"
            "Bad=4\n"
            "trailing=1 extra\n"
            "growth=1\n"
            "p99_all_ms=12.5\n"
        )
        values: dict[str, float] = gate.parse_run(text)
        self.assertEqual(set(values), {"growth", "p99_all_ms"})
        self.assertEqual(values["growth"], 1)
        self.assertEqual(values["p99_all_ms"], 12.5)

    def test_later_duplicate_key_wins(self) -> None:
        text: str = "growth=1\ngrowth=2\ngrowth=3\n"
        values: dict[str, float] = gate.parse_run(text)
        self.assertEqual(values["growth"], 3)

    def test_non_numeric_measurement_is_dropped(self) -> None:
        values: dict[str, float] = gate.parse_run("scan_errors=many\n")
        self.assertNotIn("scan_errors", values)


class MissingKeyTests(unittest.TestCase):
    def test_missing_keys_are_reported_by_name(self) -> None:
        values: dict[str, float] = gate.parse_run("growth=1\n")
        absent: list[str] = gate.missing_keys(values)
        self.assertIn("writes_ok", absent)
        self.assertIn("scan_errors", absent)
        self.assertNotIn("growth", absent)

    def test_non_numeric_required_key_is_reported_by_name(self) -> None:
        values: dict[str, float] = gate.parse_run("scan_errors=zero\n")
        self.assertIn("scan_errors", gate.missing_keys(values))


class EvaluateTests(unittest.TestCase):
    def _ok(
        self,
        run: str,
        name: str,
        overrides: dict[str, float],
        expected_r: float = GIB,
    ) -> bool:
        runs: dict[str, dict[str, float]] = _runs()
        runs[run].update(overrides)
        for check in gate.evaluate(runs, expected_r):
            if check.run == run and check.name == name:
                return check.ok
        raise AssertionError(f"no check {run} {name}")

    def test_all_passing_runs_have_no_failures(self) -> None:
        checks = gate.evaluate(_runs(), GIB)
        failed: list[str] = [f"{c.run} {c.name}" for c in checks if not c.ok]
        self.assertEqual(failed, [])
        self.assertGreater(len(checks), 0)

    def test_each_threshold_boundary(self) -> None:
        cases: list[tuple[str, str, str, float, float, float]] = [
            (
                "B1",
                "writes_ok_within_10pct_of_a",
                "writes_ok",
                81000.0,
                80999.0,
                GIB,
            ),
            (
                "B1",
                "retries_and_busy_below_1pct_of_attempts",
                "pop_retries",
                999.0,
                1000.0,
                GIB,
            ),
            (
                "B1",
                "scan_errors_zero",
                "scan_errors",
                0.0,
                1.0,
                GIB,
            ),
            (
                "B1",
                "scan_pages_ok_at_least_95pct_of_target",
                "scan_pages_ok",
                950.0,
                949.0,
                GIB,
            ),
            (
                "A1",
                "growth_at_least_4gib",
                "growth",
                4.0 * GIB,
                4.0 * GIB - 1.0,
                GIB,
            ),
            (
                "B1",
                "growth_at_most_25pct_of_a",
                "growth",
                2.5 * GIB,
                2.5 * GIB + 1.0,
                GIB,
            ),
            (
                "C1",
                "growth_at_most_15pct_of_a",
                "growth",
                1.5 * GIB,
                1.5 * GIB + 1.0,
                GIB,
            ),
            (
                "C1",
                "residual_at_most_half_gib",
                "residual",
                0.5 * GIB,
                0.5 * GIB + 1.0,
                GIB,
            ),
            (
                "C2",
                "growth_at_most_expected_r_plus_1gib",
                "growth",
                1.5 * GIB,
                1.5 * GIB + 1.0,
                0.5 * GIB,
            ),
            (
                "C1",
                "p99_within_20pct_of_a",
                "p99_all_ms",
                12.0,
                12.01,
                GIB,
            ),
            (
                "C1",
                "writes_ok_per_s_at_least_90pct_of_a",
                "writes_ok_per_s",
                90.0,
                89.9,
                GIB,
            ),
        ]
        for run, name, key, inside, outside, expected_r in cases:
            with self.subTest(run=run, check=name):
                self.assertTrue(self._ok(run, name, {key: inside}, expected_r))
                self.assertFalse(
                    self._ok(run, name, {key: outside}, expected_r)
                )

    def test_low_a1_growth_makes_the_harness_invalid(self) -> None:
        runs: dict[str, dict[str, float]] = _runs()
        runs["A1"]["growth"] = 4.0 * GIB - 1.0
        checks = gate.evaluate(runs, GIB)
        names: set[str] = {c.name for c in checks}
        self.assertEqual(
            names,
            {
                "writes_ok_within_10pct_of_a",
                "retries_and_busy_below_1pct_of_attempts",
                "scan_errors_zero",
                "scan_pages_ok_at_least_95pct_of_target",
                "growth_at_least_4gib",
            },
        )
        harness = [c for c in checks if c.name == "growth_at_least_4gib"]
        self.assertEqual(len(harness), 1)
        self.assertFalse(harness[0].ok)

    def test_harness_invalid_still_reports_validity(self) -> None:
        runs: dict[str, dict[str, float]] = _runs()
        runs["A1"]["growth"] = 1.0 * GIB
        runs["B1"]["scan_errors"] = 2.0
        checks = gate.evaluate(runs, GIB)
        validity = [c for c in checks if c.name == "scan_errors_zero"]
        self.assertEqual(
            {c.run for c in validity}, {"A1", "B1", "C1", "A2", "C2"}
        )
        self.assertTrue(any(c.run == "B1" and not c.ok for c in validity))


class FormatTests(unittest.TestCase):
    def test_byte_checks_show_bytes_and_gib(self) -> None:
        check = gate.Check(
            "A1", "growth_at_least_4gib", True, 5.0 * GIB, 4.0 * GIB
        )
        line: str = gate.format_check(check)
        self.assertTrue(line.startswith("PASS A1 growth_at_least_4gib: "))
        self.assertIn("5.00 GiB", line)
        self.assertIn("4.00 GiB", line)
        self.assertIn(" vs ", line)

    def test_float_checks_show_plain_numbers(self) -> None:
        check = gate.Check("C1", "p99_within_20pct_of_a", False, 13.0, 12.0)
        line: str = gate.format_check(check)
        self.assertTrue(line.startswith("FAIL C1 p99_within_20pct_of_a: "))
        self.assertNotIn("GiB", line)


class MainTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp: tempfile.TemporaryDirectory[str] = (
            tempfile.TemporaryDirectory()
        )
        self.addCleanup(self._tmp.cleanup)
        self.dir: Path = Path(self._tmp.name)

    def _args(
        self,
        runs: dict[str, dict[str, float]],
        labels: Sequence[str] | None = None,
    ) -> list[str]:
        selected: Sequence[str] = (
            gate.REQUIRED_LABELS if labels is None else labels
        )
        args: list[str] = []
        for label in selected:
            path: Path = self.dir / f"{label}.out"
            path.write_text(_render(runs[label]), encoding="utf-8")
            args.extend(["--run", f"{label}={path}"])
        args.extend(["--expected-r-bytes", str(int(GIB))])
        return args

    def test_main_exits_zero_on_passing_runs(self) -> None:
        out: io.StringIO = io.StringIO()
        with redirect_stdout(out):
            code: int = gate.main(self._args(_runs()))
        self.assertEqual(code, 0)
        self.assertIn("RESULT: PASS", out.getvalue())

    def test_main_exits_one_on_failed_threshold(self) -> None:
        runs: dict[str, dict[str, float]] = _runs()
        runs["B1"]["growth"] = 3.0 * GIB
        out: io.StringIO = io.StringIO()
        with redirect_stdout(out):
            code: int = gate.main(self._args(runs))
        self.assertEqual(code, 1)
        self.assertIn("RESULT: FAIL (1 failed)", out.getvalue())
        self.assertIn("FAIL B1 growth_at_most_25pct_of_a", out.getvalue())

    def test_main_exits_two_on_missing_run(self) -> None:
        err: io.StringIO = io.StringIO()
        with redirect_stderr(err), redirect_stdout(io.StringIO()):
            code: int = gate.main(self._args(_runs(), ("A1", "C1", "A2", "C2")))
        self.assertEqual(code, 2)
        self.assertIn("B1", err.getvalue())

    def test_main_exits_two_on_bad_label(self) -> None:
        args: list[str] = self._args(_runs())
        args.extend(["--run", f"D1={self.dir / 'A1.out'}"])
        err: io.StringIO = io.StringIO()
        with redirect_stderr(err), redirect_stdout(io.StringIO()):
            code: int = gate.main(args)
        self.assertEqual(code, 2)
        self.assertIn("D1", err.getvalue())

    def test_main_exits_two_on_missing_key(self) -> None:
        runs: dict[str, dict[str, float]] = _runs()
        del runs["A1"]["writes_ok"]
        err: io.StringIO = io.StringIO()
        with redirect_stderr(err), redirect_stdout(io.StringIO()):
            code: int = gate.main(self._args(runs))
        self.assertEqual(code, 2)
        self.assertIn("writes_ok", err.getvalue())

    def test_main_reports_invalid_harness(self) -> None:
        runs: dict[str, dict[str, float]] = _runs()
        runs["A1"]["growth"] = 1.0 * GIB
        out: io.StringIO = io.StringIO()
        with redirect_stdout(out):
            code: int = gate.main(self._args(runs))
        self.assertEqual(code, 1)
        self.assertIn("HARNESS INVALID", out.getvalue())
        self.assertNotIn("growth_at_most_25pct_of_a", out.getvalue())


if __name__ == "__main__":
    unittest.main()
