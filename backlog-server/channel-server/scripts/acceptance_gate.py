"""Acceptance gate for the channel-server Task 7 benchmark runs.

Reads the saved output of every ``channel-load`` run named on the
command line and applies the fixed Step 6 gate from the persistent
delta map plan.  Standard library only.

Exit codes: 0 on pass, 1 on any failed check, 2 on bad input (missing
run, missing or non-numeric key, bad run label).
"""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

GIB: float = float(2**30)

MEASUREMENT_RE: re.Pattern[str] = re.compile(r"^[a-z_0-9]+=\S+$")

# Byte values and counters are integers; latency and rate are floats.
INTEGER_KEYS: frozenset[str] = frozenset(
    {
        "growth",
        "residual",
        "scan_pages_ok",
        "scan_pages_target",
        "scan_errors",
        "writes_attempted",
        "writes_ok",
        "pop_retries",
        "busy_replies",
    }
)

GATE_KEYS: tuple[str, ...] = (
    "growth",
    "residual",
    "scan_pages_ok",
    "scan_pages_target",
    "scan_errors",
    "writes_attempted",
    "writes_ok",
    "pop_retries",
    "busy_replies",
    "writes_ok_per_s",
    "p99_all_ms",
)

REQUIRED_LABELS: tuple[str, ...] = ("A1", "B1", "C1", "A2", "C2")

# Checks whose observed and limit values are byte counts.
BYTE_CHECK_NAMES: frozenset[str] = frozenset(
    {
        "growth_at_least_4gib",
        "growth_at_most_25pct_of_a",
        "growth_at_most_15pct_of_a",
        "growth_at_most_expected_r_plus_1gib",
        "residual_at_most_half_gib",
    }
)


@dataclass(frozen=True)
class Check:
    """One gate check: a run, a name and an observed-versus-limit pair."""

    run: str
    name: str
    ok: bool
    observed: float
    limit: float


def parse_run(text: str) -> dict[str, float]:
    """Return the numeric measurements in ``text``.

    A line is a measurement when it matches ``^[a-z_0-9]+=\\S+$``; every
    other line is ignored.  A later duplicate key wins.  A measurement
    whose value is not numeric is dropped, so the required-key check
    reports the key by name.
    """
    values: dict[str, float] = {}
    for line in text.splitlines():
        if not MEASUREMENT_RE.match(line):
            continue
        key: str
        raw: str
        key, _, raw = line.partition("=")
        try:
            if key in INTEGER_KEYS:
                values[key] = int(raw)
            else:
                values[key] = float(raw)
        except ValueError:
            continue
    return values


def missing_keys(values: dict[str, float]) -> list[str]:
    """Return the required gate keys absent from ``values``."""
    return [key for key in GATE_KEYS if key not in values]


def split_run_args(items: Sequence[str]) -> dict[str, str]:
    """Turn ``LABEL=PATH`` arguments into a label-to-path mapping.

    Raises ``ValueError`` for a malformed argument, an unknown or
    duplicate label, or a missing required run.
    """
    paths: dict[str, str] = {}
    for item in items:
        label: str
        path: str
        label, sep, path = item.partition("=")
        if not sep or not path:
            raise ValueError(f"bad --run value {item!r}; want LABEL=PATH")
        if label not in REQUIRED_LABELS:
            raise ValueError(f"bad run label {label!r}")
        if label in paths:
            raise ValueError(f"duplicate run label {label!r}")
        paths[label] = path
    missing: list[str] = [
        label for label in REQUIRED_LABELS if label not in paths
    ]
    if missing:
        raise ValueError("missing run(s): " + ", ".join(missing))
    return paths


def _validity_checks(
    label: str, runs: dict[str, dict[str, float]]
) -> list[Check]:
    """Return the validity checks every run must pass."""
    values: dict[str, float] = runs[label]
    baseline: dict[str, float] = runs[f"A{label[1]}"]
    checks: list[Check] = []

    writes_limit: float = 0.10 * baseline["writes_ok"]
    writes_delta: float = abs(values["writes_ok"] - baseline["writes_ok"])
    checks.append(
        Check(
            label,
            "writes_ok_within_10pct_of_a",
            writes_delta <= writes_limit,
            writes_delta,
            writes_limit,
        )
    )

    retry_limit: float = 0.01 * values["writes_attempted"]
    retries: float = values["pop_retries"] + values["busy_replies"]
    checks.append(
        Check(
            label,
            "retries_and_busy_below_1pct_of_attempts",
            retries < retry_limit,
            retries,
            retry_limit,
        )
    )

    checks.append(
        Check(
            label,
            "scan_errors_zero",
            values["scan_errors"] == 0,
            values["scan_errors"],
            0.0,
        )
    )

    if label[1] == "1":
        pages_limit: float = 0.95 * values["scan_pages_target"]
        checks.append(
            Check(
                label,
                "scan_pages_ok_at_least_95pct_of_target",
                values["scan_pages_ok"] >= pages_limit,
                values["scan_pages_ok"],
                pages_limit,
            )
        )
    return checks


def _threshold_checks(
    runs: dict[str, dict[str, float]], expected_r: float
) -> list[Check]:
    """Return the B and C threshold checks."""
    checks: list[Check] = []

    a1: dict[str, float] = runs["A1"]
    b1_limit: float = 0.25 * a1["growth"]
    checks.append(
        Check(
            "B1",
            "growth_at_most_25pct_of_a",
            runs["B1"]["growth"] <= b1_limit,
            runs["B1"]["growth"],
            b1_limit,
        )
    )

    for label in ("C1", "C2"):
        values: dict[str, float] = runs[label]
        baseline: dict[str, float] = runs[f"A{label[1]}"]

        growth_limit: float = 0.15 * baseline["growth"]
        checks.append(
            Check(
                label,
                "growth_at_most_15pct_of_a",
                values["growth"] <= growth_limit,
                values["growth"],
                growth_limit,
            )
        )

        residual_limit: float = 0.5 * GIB
        checks.append(
            Check(
                label,
                "residual_at_most_half_gib",
                values["residual"] <= residual_limit,
                values["residual"],
                residual_limit,
            )
        )

        p99_limit: float = 1.2 * baseline["p99_all_ms"]
        checks.append(
            Check(
                label,
                "p99_within_20pct_of_a",
                values["p99_all_ms"] <= p99_limit,
                values["p99_all_ms"],
                p99_limit,
            )
        )

        rate_limit: float = 0.9 * baseline["writes_ok_per_s"]
        checks.append(
            Check(
                label,
                "writes_ok_per_s_at_least_90pct_of_a",
                values["writes_ok_per_s"] >= rate_limit,
                values["writes_ok_per_s"],
                rate_limit,
            )
        )

    c2_limit: float = expected_r + 1.0 * GIB
    checks.append(
        Check(
            "C2",
            "growth_at_most_expected_r_plus_1gib",
            runs["C2"]["growth"] <= c2_limit,
            runs["C2"]["growth"],
            c2_limit,
        )
    )
    return checks


def evaluate(
    runs: dict[str, dict[str, float]], expected_r: float
) -> list[Check]:
    """Apply the gate to parsed runs.

    Validity checks come first for every run, then the A1 harness
    check.  When A1 growth is below 4 GiB the harness is invalid and no
    B or C threshold checks are produced.
    """
    checks: list[Check] = []
    for label in REQUIRED_LABELS:
        checks.extend(_validity_checks(label, runs))

    a1: dict[str, float] = runs["A1"]
    harness_limit: float = 4.0 * GIB
    harness: Check = Check(
        "A1",
        "growth_at_least_4gib",
        a1["growth"] >= harness_limit,
        a1["growth"],
        harness_limit,
    )
    checks.append(harness)
    if not harness.ok:
        return checks

    checks.extend(_threshold_checks(runs, expected_r))
    return checks


def format_value(value: float, is_bytes: bool) -> str:
    """Render a value, showing bytes also in GiB with two decimals."""
    if is_bytes:
        return f"{value:.0f} ({value / GIB:.2f} GiB)"
    return f"{value:.2f}"


def format_check(check: Check) -> str:
    """Render one check as ``PASS|FAIL <run> <name>: <obs> vs <limit>``."""
    status: str = "PASS" if check.ok else "FAIL"
    is_bytes: bool = check.name in BYTE_CHECK_NAMES
    observed: str = format_value(check.observed, is_bytes)
    limit: str = format_value(check.limit, is_bytes)
    return f"{status} {check.run} {check.name}: {observed} vs {limit}"


def build_parser() -> argparse.ArgumentParser:
    """Return the command line parser for this script."""
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description=(
            "Apply the channel-server Task 7 acceptance gate to saved "
            "channel-load outputs."
        )
    )
    parser.add_argument(
        "--run",
        action="append",
        required=True,
        metavar="LABEL=PATH",
        help="saved output of one run; required labels A1 B1 C1 A2 C2",
    )
    parser.add_argument(
        "--expected-r-bytes",
        type=int,
        required=True,
        help="Task 7 Step 5 per-hold retention bound R, in bytes",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the gate; return the process exit code."""
    args: argparse.Namespace = build_parser().parse_args(argv)

    try:
        paths: dict[str, str] = split_run_args(args.run)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    runs: dict[str, dict[str, float]] = {}
    bad_input: bool = False
    for label in REQUIRED_LABELS:
        path: str = paths[label]
        try:
            text: str = Path(path).read_text(encoding="utf-8")
        except OSError as exc:
            print(f"error: {label}: {exc}", file=sys.stderr)
            bad_input = True
            continue
        values: dict[str, float] = parse_run(text)
        absent: list[str] = missing_keys(values)
        if absent:
            print(
                f"error: {label}: missing or non-numeric key(s): "
                + ", ".join(absent),
                file=sys.stderr,
            )
            bad_input = True
            continue
        runs[label] = values

    if bad_input:
        return 2

    checks: list[Check] = evaluate(runs, float(args.expected_r_bytes))
    for check in checks:
        print(format_check(check))

    harness_failed: bool = any(
        check.name == "growth_at_least_4gib" and not check.ok
        for check in checks
    )
    if harness_failed:
        print(
            "HARNESS INVALID: A1 growth is below 4 GiB; "
            "skipping the B and C checks"
        )

    failures: int = sum(1 for check in checks if not check.ok)
    if failures:
        print(f"RESULT: FAIL ({failures} failed)")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
