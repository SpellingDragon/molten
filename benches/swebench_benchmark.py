#!/usr/bin/env python3
"""Official SWE-bench Verified Four-Arm Six-Dimensional Benchmark for Molten.

Evaluates four agent harness / control-plane topologies on unmodified
SWE-bench/SWE-bench_Verified (500 official tasks) graded strictly by the
unmodified official `swebench.harness.run_evaluation` Docker harness:

  1. qoder_native      : Qoder CLI -> custom DeepSeek-Flash directly (HTTP metered)
  2. qoder_molten_dsh  : Qoder CLI -> MeteringRelay -> molten -> dsh --profile acp
  3. dsh_single        : Standalone dsh --profile headless
  4. dsh_molten_qoder  : dsh --profile headless -> MeteringRelay -> molten -> qodercli

Task ordering uses a deterministic seed=42 stratified interleave across all
(repo, difficulty) strata of the full 500-task dataset so every sequential
prefix [0:N] (50, 100, 150, ...) preserves exact repo and difficulty
proportions with zero manual task cherry-picking.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import pathlib
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

BENCH_DIR = pathlib.Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import harness_ablation as ha
import six_dim_benchmark as sdb

ALL_ARMS: tuple[str, ...] = sdb.ALL_ARMS
ARM_LABELS: dict[str, str] = sdb.ARM_LABELS

DEFAULT_SWEBENCH_VENV = pathlib.Path.home() / "Library/Caches/molten-bench/swebench-venv"
DEFAULT_DATASET_JSON = pathlib.Path.home() / "Library/Caches/molten-bench/swebench_verified_arm64.json"

TESTBED_HELPER_TEMPLATE = r"""#!/usr/bin/env bash
set -euo pipefail
WS_DIR="__WS_DIR__"
CNAME="__CNAME__"
BASE_COMMIT="__BASE_COMMIT__"

docker exec "$CNAME" git -C /testbed checkout -- . >/dev/null 2>&1 || true

python3 - "$WS_DIR" "$CNAME" "$BASE_COMMIT" <<'PY'
import io, os, subprocess, sys, tarfile

ws, cname, base_commit = sys.argv[1], sys.argv[2], sys.argv[3]
changed = set()
deleted = set()

# Tracked diffs relative to base_commit (covers commits + unstaged + staged edits)
diff_names = subprocess.check_output(
    ["git", "-C", ws, "diff", "--name-status", "-z", base_commit]
).split(b"\0")
i = 0
while i < len(diff_names):
    st = diff_names[i].decode("ascii", "replace")
    if not st:
        i += 1
        continue
    if st.startswith(("R", "C")) and i + 2 < len(diff_names):
        old_p = diff_names[i + 1].decode("utf-8", "surrogateescape")
        new_p = diff_names[i + 2].decode("utf-8", "surrogateescape")
        deleted.add(old_p)
        changed.add(new_p)
        i += 3
    elif i + 1 < len(diff_names):
        rel = diff_names[i + 1].decode("utf-8", "surrogateescape")
        if st.startswith("D"):
            deleted.add(rel)
        else:
            changed.add(rel)
        i += 2
    else:
        i += 1

# Also sync small untracked non-ignored files (e.g. reproduction scripts)
untracked = subprocess.check_output(
    ["git", "-C", ws, "ls-files", "--others", "--exclude-standard", "-z"]
).split(b"\0")
for raw in untracked:
    if raw:
        changed.add(raw.decode("utf-8", "surrogateescape"))

to_del = [p for p in sorted(deleted) if not os.path.exists(os.path.join(ws, p))]
if to_del:
    subprocess.run(
        ["docker", "exec", cname, "rm", "-f", "--", *[os.path.join("/testbed", p) for p in to_del]],
        check=False,
    )

to_copy = []
for rel in sorted(changed):
    full = os.path.join(ws, rel)
    if os.path.isfile(full) and not os.path.islink(full) and os.path.getsize(full) <= 5_000_000:
        to_copy.append((rel, full))

if to_copy:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for rel, full in to_copy:
            tf.add(full, arcname=rel, recursive=False)
    subprocess.run(
        ["docker", "exec", "-i", cname, "tar", "-C", "/testbed", "-xf", "-"],
        input=buf.getvalue(),
        check=True,
    )
PY

if [ "$#" -eq 0 ]; then
  echo "Usage: $0 <command>" >&2
  exit 2
elif [ "$#" -eq 1 ]; then
  exec docker exec "$CNAME" bash -lc "source /opt/miniconda3/etc/profile.d/conda.sh && conda activate testbed && cd /testbed && $1"
else
  exec docker exec "$CNAME" bash -lc 'source /opt/miniconda3/etc/profile.d/conda.sh && conda activate testbed && cd /testbed && "$@"' _ "$@"
fi
"""


def load_stratified_swebench(dataset_json: pathlib.Path, seed: int = 42) -> list[dict[str, Any]]:
    """Return all 500 SWE-bench Verified rows in deterministic (repo, difficulty) stratified order."""
    rows: list[dict[str, Any]] = json.loads(dataset_json.read_text())
    rng = random.Random(seed)
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in sorted(rows, key=lambda x: x["instance_id"]):
        groups.setdefault((row["repo"], row["difficulty"]), []).append(row)

    scored: list[tuple[float, float, dict[str, Any]]] = []
    for key in sorted(groups):
        bucket = list(groups[key])
        rng.shuffle(bucket)
        n = len(bucket)
        for idx, row in enumerate(bucket):
            scored.append(((idx + 0.5) / n, rng.random(), row))
    scored.sort(key=lambda x: (x[0], x[1]))
    return [row for _, _, row in scored]


def ensure_image_pulled(image: str) -> tuple[str, str]:
    chk = subprocess.run(["docker", "image", "inspect", image], capture_output=True)
    if chk.returncode == 0:
        return image, ("x86_64" if ".x86_64." in image else "arm64")
    p = subprocess.run(["docker", "pull", "-q", image], capture_output=True, text=True)
    if p.returncode == 0:
        return image, ("x86_64" if ".x86_64." in image else "arm64")
    if ".arm64." in image:
        alt = image.replace(".arm64.", ".x86_64.")
        chk_alt = subprocess.run(["docker", "image", "inspect", alt], capture_output=True)
        if chk_alt.returncode == 0:
            return alt, "x86_64"
        subprocess.run(["docker", "pull", "--platform", "linux/amd64", "-q", alt], check=True)
        return alt, "x86_64"
    raise subprocess.CalledProcessError(p.returncode, p.args, output=p.stdout, stderr=p.stderr)


def remove_image_best_effort(image: str) -> None:
    subprocess.run(["docker", "rmi", "-f", image], capture_output=True)


def export_testbed_tar(image: str, tar_path: pathlib.Path) -> None:
    plat = ["--platform", "linux/amd64"] if ".x86_64." in image else []
    with tar_path.open("wb") as out_f:
        subprocess.run(
            ["docker", "run", "--rm", *plat, "--entrypoint", "sh", image, "-c", "tar -C /testbed -cf - ."],
            stdout=out_f,
            stderr=subprocess.PIPE,
            check=True,
        )


def build_swebench_prompt(instance: dict[str, Any], ws_dir: pathlib.Path, helper_sh: pathlib.Path) -> str:
    return (
        f"Working directory: `{ws_dir}` (a git checkout of `{instance['repo']}` at commit `{instance['base_commit']}`).\n\n"
        f"You are tasked with resolving the following issue in this repository:\n\n"
        f"{instance['problem_statement'].strip()}\n\n"
        f"Instructions:\n"
        f"- Inspect the repository in `{ws_dir}`, identify the root cause, and implement a clean, minimal fix directly in the repository files.\n"
        f"- To run repository tests or Python commands inside the official `testbed` environment (recommended instead of host python), run:\n"
        f"  `{helper_sh} \"<command>\"`\n"
        f"  (For example: `{helper_sh} \"pytest path/to/test.py\"` or `{helper_sh} \"python -m ...\"` — it automatically syncs your current edits from `{ws_dir}` into `/testbed` and executes inside the `testbed` conda environment.)\n"
        f"- Leave your final edits cleanly in `{ws_dir}` (do not commit, and delete any temporary debug scripts you created; if you intentionally add a brand-new module file, run `git add` on it).\n"
    )


class SweBenchBridge:
    """Thread-safe workspace preparation & official swebench grading hooks."""

    def __init__(self, swebench_python: pathlib.Path, dataset_json: pathlib.Path) -> None:
        self.swebench_python = swebench_python
        self.dataset_json = dataset_json
        self._lock = threading.Lock()
        self._ctx_by_ws: dict[str, dict[str, Any]] = {}
        self._tar_by_instance: dict[str, pathlib.Path] = {}
        self._inst_by_id: dict[str, dict[str, Any]] = {}
        self._eval_lock = threading.Lock()

    def register_task(self, inst: dict[str, Any], tar_path: pathlib.Path) -> None:
        with self._lock:
            self._inst_by_id[inst["instance_id"]] = inst
            self._tar_by_instance[inst["instance_id"]] = tar_path

    def unregister_task(self, instance_id: str) -> None:
        with self._lock:
            self._tar_by_instance.pop(instance_id, None)

    def prepare(self, task: sdb.UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> str:
        with self._lock:
            inst = self._inst_by_id[task.task_id]
            tar_path = self._tar_by_instance.get(inst["instance_id"])
        if ws_dir.exists():
            shutil.rmtree(ws_dir)
        ws_dir.mkdir(parents=True, exist_ok=True)

        plat = ["--platform", "linux/amd64"] if ".x86_64." in inst["image"] else []
        if tar_path and tar_path.is_file():
            with tar_path.open("rb") as in_f:
                subprocess.run(["tar", "-C", str(ws_dir), "-xf", "-"], stdin=in_f, check=True)
        else:
            proc = subprocess.run(
                ["docker", "run", "--rm", *plat, "--entrypoint", "sh", inst["image"], "-c", "tar -C /testbed -cf - ."],
                capture_output=True,
                check=True,
            )
            subprocess.run(["tar", "-C", str(ws_dir), "-xf", "-"], input=proc.stdout, check=True)

        cname = f"molten_swe_tb_{uuid.uuid4().hex[:10]}"
        subprocess.run(
            ["docker", "run", "-d", *plat, "--name", cname, "--entrypoint", "sleep", inst["image"], "3600"],
            check=True,
            capture_output=True,
            text=True,
        )
        helper_sh = ws_dir.parent / "run_testbed.sh"
        helper_sh.write_text(
            TESTBED_HELPER_TEMPLATE.replace("__WS_DIR__", str(ws_dir))
            .replace("__CNAME__", cname)
            .replace("__BASE_COMMIT__", inst["base_commit"])
        )
        helper_sh.chmod(0o755)

        with self._lock:
            self._ctx_by_ws[str(ws_dir.resolve())] = {
                "instance": inst,
                "cname": cname,
                "helper_sh": helper_sh,
            }
        return build_swebench_prompt(inst, ws_dir, helper_sh)

    def cleanup_ws(self, ws_dir: pathlib.Path) -> None:
        key = str(ws_dir.resolve())
        with self._lock:
            ctx = self._ctx_by_ws.pop(key, None)
        if ctx:
            subprocess.run(["docker", "rm", "-f", ctx["cname"]], capture_output=True)

    def cleanup_all_for_instance(self, instance_id: str) -> None:
        cnames: list[str] = []
        with self._lock:
            for k in list(self._ctx_by_ws.keys()):
                if self._ctx_by_ws[k]["instance"]["instance_id"] == instance_id:
                    cnames.append(self._ctx_by_ws.pop(k)["cname"])
        for cname in cnames:
            subprocess.run(["docker", "rm", "-f", cname], capture_output=True)

    def verify(self, task: sdb.UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> dict[str, Any]:
        with self._lock:
            inst = self._inst_by_id[task.task_id]
        # Stop per-trial testbed container before grading
        self.cleanup_ws(ws_dir)

        # Capture standard unified patch relative to base_commit (covers tracked + staged files)
        diff_proc = subprocess.run(
            ["git", "-C", str(ws_dir), "diff", inst["base_commit"]],
            capture_output=True,
            text=True,
        )
        untracked_proc = subprocess.run(
            ["git", "-C", str(ws_dir), "ls-files", "--others", "--exclude-standard", "-z"],
            capture_output=True,
        )
        untracked_files = sorted(
            raw.decode("utf-8", "surrogateescape")
            for raw in untracked_proc.stdout.split(b"\0")
            if raw
        )
        patch = diff_proc.stdout
        if not patch.strip():
            return {
                "passed": False,
                "reward": 0.0,
                "tests_passed": 0,
                "tests_total": 1,
                "f2p_passed": 0,
                "f2p_total": len(json.loads(inst["FAIL_TO_PASS"]) if isinstance(inst["FAIL_TO_PASS"], str) else inst["FAIL_TO_PASS"]),
                "p2p_passed": 0,
                "p2p_total": len(json.loads(inst["PASS_TO_PASS"]) if isinstance(inst["PASS_TO_PASS"], str) else inst["PASS_TO_PASS"]),
                "test_rate": 0.0,
                "patch_bytes": 0,
                "empty_patch": True,
                "untracked_count": len(untracked_files),
                "untracked_files": untracked_files[:50],
                "image_arch": inst.get("image_arch", "x86_64" if ".x86_64." in inst["image"] else "arm64"),
                "image_used": inst["image"],
                "status": "empty_patch",
                "tail": "EMPTY_PATCH",
            }

        eval_run_id = f"swe_{uuid.uuid4().hex[:10]}"
        model_label = "molten_arm"
        with tempfile.TemporaryDirectory(prefix="molten_swe_eval_") as etmp:
            etmp_p = pathlib.Path(etmp)
            preds_p = etmp_p / "preds.json"
            eval_ds_p = etmp_p / "eval_dataset.json"
            rep_dir = etmp_p / "reports"
            rep_dir.mkdir(parents=True, exist_ok=True)
            eval_ds_p.write_text(json.dumps([inst], ensure_ascii=False))
            preds_p.write_text(
                json.dumps(
                    [
                        {
                            "instance_id": inst["instance_id"],
                            "model_name_or_path": model_label,
                            "model_patch": patch,
                        }
                    ],
                    ensure_ascii=False,
                )
            )
            cmd = [
                str(self.swebench_python),
                "-m",
                "swebench.harness.run_evaluation",
                "-d",
                str(eval_ds_p),
                "-i",
                inst["instance_id"],
                "-p",
                str(preds_p),
                "--max_workers",
                "1",
                "--timeout",
                "600",
                "--report_dir",
                str(rep_dir),
                "-id",
                eval_run_id,
            ]
            # Serialize official swebench invocation to prevent container name/image lock collisions
            with self._eval_lock:
                proc = subprocess.run(
                    cmd,
                    cwd=etmp_p,
                    capture_output=True,
                    text=True,
                    timeout=720,
                )
            out = (proc.stdout + "\n" + proc.stderr).strip()

            resolved = False
            f2p_p = f2p_t = p2p_p = p2p_t = 0
            status = "unresolved"
            inst_report = etmp_p / "logs/run_evaluation" / eval_run_id / model_label / inst["instance_id"] / "report.json"
            top_reports = sorted(rep_dir.glob("*.json"))
            if inst_report.is_file():
                try:
                    ir = json.loads(inst_report.read_text())
                    entry = ir.get(inst["instance_id"], ir)
                    resolved = bool(entry.get("resolved", False))
                    ts = entry.get("tests_status") or {}
                    f2p = ts.get("FAIL_TO_PASS") or {}
                    p2p = ts.get("PASS_TO_PASS") or {}
                    f2p_p = len(f2p.get("success") or [])
                    f2p_t = f2p_p + len(f2p.get("failure") or [])
                    p2p_p = len(p2p.get("success") or [])
                    p2p_t = p2p_p + len(p2p.get("failure") or [])
                    status = "resolved" if resolved else ("patch_apply_failed" if not entry.get("patch_successfully_applied", True) else "unresolved")
                except Exception:
                    pass
            elif top_reports:
                try:
                    tr = json.loads(top_reports[0].read_text())
                    resolved = inst["instance_id"] in (tr.get("resolved_ids") or [])
                    if inst["instance_id"] in (tr.get("error_ids") or []):
                        status = "eval_error"
                    elif inst["instance_id"] in (tr.get("infra_failure_ids") or []):
                        status = "infra_failure"
                    elif resolved:
                        status = "resolved"
                except Exception:
                    pass

            tot = f2p_t + p2p_t
            pas = f2p_p + p2p_p
            if tot == 0:
                tot = 1
                pas = 1 if resolved else 0
            return {
                "passed": resolved,
                "reward": 1.0 if resolved else 0.0,
                "tests_passed": pas,
                "tests_total": tot,
                "f2p_passed": f2p_p,
                "f2p_total": f2p_t,
                "p2p_passed": p2p_p,
                "p2p_total": p2p_t,
                "test_rate": round(pas / max(1, tot), 4),
                "patch_bytes": len(patch.encode("utf-8", "replace")),
                "empty_patch": False,
                "untracked_count": len(untracked_files),
                "untracked_files": untracked_files[:50],
                "image_arch": inst.get("image_arch", "x86_64" if ".x86_64." in inst["image"] else "arm64"),
                "image_used": inst["image"],
                "status": status,
                "tail": ha.sanitize_paths(out[-1000:]),
            }


def wilson_ci(k: int, n: int, z: float = 1.959963984540054) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = k / n
    denom = 1.0 + z * z / n
    center = (p + z * z / (2.0 * n)) / denom
    half = z * math.sqrt((p * (1.0 - p) + z * z / (4.0 * n)) / n) / denom
    return (max(0.0, center - half), min(1.0, center + half))


def exact_mcnemar_p(only_a: int, only_b: int) -> float:
    from scipy.stats import binomtest

    n = only_a + only_b
    if n == 0:
        return 1.0
    return float(binomtest(min(only_a, only_b), n=n, p=0.5, alternative="two-sided").pvalue)


def paired_bootstrap_ci(diffs: list[float], n_boot: int = 10000, seed: int = 42) -> tuple[float, float]:
    if not diffs:
        return (0.0, 0.0)
    rng = random.Random(seed)
    n = len(diffs)
    means = []
    for _ in range(n_boot):
        s = 0.0
        for _ in range(n):
            s += diffs[rng.randrange(n)]
        means.append(s / n)
    means.sort()
    lo = means[int(0.025 * n_boot)]
    hi = means[min(n_boot - 1, int(0.975 * n_boot))]
    return (lo, hi)


def wilcoxon_p(xs: list[float], ys: list[float]) -> float:
    from scipy.stats import wilcoxon

    diffs = [a - b for a, b in zip(xs, ys) if abs(a - b) > 1e-9]
    if len(diffs) < 3:
        return 1.0
    try:
        return float(wilcoxon(diffs, alternative="two-sided").pvalue)
    except Exception:
        return 1.0


def real_llm_step_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    raw_steps: list[float] = []
    real_steps: list[float] = []
    replay_steps = 0
    api_calls = 0
    for r in rows:
        hs = r["turn1"].get("hot_step_latencies_ms") or []
        for x in hs:
            fx = float(x)
            raw_steps.append(fx)
            if fx >= 500.0:
                real_steps.append(fx)
            else:
                replay_steps += 1
        api_calls += int((r.get("upstream_usage_turn1") or {}).get("calls") or 0)
    return {
        "raw_step_count": len(raw_steps),
        "replay_step_count_lt_500ms": replay_steps,
        "sub_500ms_non_llm_events": replay_steps,
        "real_llm_step_count": len(real_steps),
        "upstream_api_calls": api_calls,
        "raw_step_median_ms": round(statistics.median(raw_steps), 1) if raw_steps else 0.0,
        "real_llm_step_median_ms": round(statistics.median(real_steps), 1) if real_steps else 0.0,
    }


def compute_pairwise_stats(trials: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    pairs = [
        ("qoder_molten_dsh", "qoder_native"),
        ("qoder_molten_dsh", "dsh_single"),
        ("dsh_molten_qoder", "dsh_single"),
        ("dsh_molten_qoder", "qoder_native"),
        ("qoder_native", "dsh_single"),
    ]
    out: list[dict[str, Any]] = []
    for arm_a, arm_b in pairs:
        if arm_a not in trials or arm_b not in trials:
            continue
        ma = {r["task_id"]: r for r in trials[arm_a]}
        mb = {r["task_id"]: r for r in trials[arm_b]}
        common = [tid for tid in ma if tid in mb]
        if not common:
            continue
        n = len(common)
        both_p = only_a = only_b = both_f = 0
        pass_diffs: list[float] = []
        e2e_a: list[float] = []
        e2e_b: list[float] = []
        eff_a: list[float] = []
        eff_b: list[float] = []
        eff002_a: list[float] = []
        eff002_b: list[float] = []
        a_faster = 0
        a_cheaper = 0
        for tid in common:
            ra, rb = ma[tid], mb[tid]
            pa, pb = bool(ra["passed"]), bool(rb["passed"])
            if pa and pb:
                both_p += 1
            elif pa and not pb:
                only_a += 1
            elif not pa and pb:
                only_b += 1
            else:
                both_f += 1
            pass_diffs.append((1.0 if pa else 0.0) - (1.0 if pb else 0.0))

            wa = (float(ra["turn1"]["wall_ms"]) + float((ra.get("turn2") or {}).get("wall_ms") or 0.0)) / 1000.0
            wb = (float(rb["turn1"]["wall_ms"]) + float((rb.get("turn2") or {}).get("wall_ms") or 0.0)) / 1000.0
            e2e_a.append(wa)
            e2e_b.append(wb)
            if wa < wb:
                a_faster += 1

            sdb.enrich_trial_usage_costs(ra)
            sdb.enrich_trial_usage_costs(rb)
            ca = float((ra.get("upstream_usage_turn1") or {}).get("cost_usd_peak") or 0.0)
            cb = float((rb.get("upstream_usage_turn1") or {}).get("cost_usd_peak") or 0.0)
            ea = float((ra.get("upstream_usage_turn1") or {}).get("effective_in_0_02x") or 0.0)
            eb = float((rb.get("upstream_usage_turn1") or {}).get("effective_in_0_02x") or 0.0)
            eff_a.append(ca)
            eff_b.append(cb)
            if ca < cb:
                a_cheaper += 1
            eff002_a.append(ea)
            eff002_b.append(eb)

        delta = (only_a - only_b) / n
        ci_lo, ci_hi = paired_bootstrap_ci(pass_diffs)
        p_mcn = exact_mcnemar_p(only_a, only_b)
        p_e2e = wilcoxon_p(e2e_a, e2e_b)
        p_cost = wilcoxon_p(eff_a, eff_b)
        p_eff002 = wilcoxon_p(eff002_a, eff002_b)
        sum_ca, sum_cb = sum(eff_a), sum(eff_b)
        cost_pct = ((sum_ca / sum_cb) - 1.0) * 100.0 if sum_cb > 0 else 0.0
        sum_ea, sum_eb = sum(eff002_a), sum(eff002_b)
        eff002_pct = ((sum_ea / sum_eb) - 1.0) * 100.0 if sum_eb > 0 else 0.0

        half_w = (ci_hi - ci_lo) / 2.0
        if n < 30:
            verdict = f"LOW_N (N={n}<30)"
        elif p_mcn < 0.05:
            verdict = "CONFIDENT_DIFF (p<0.05)"
        elif only_a == 0 and only_b == 0:
            verdict = "CONFIDENT_PARITY (0 discordant)"
        elif max(abs(ci_lo), abs(ci_hi)) <= 0.08:
            verdict = "CONFIDENT_PARITY (|95% CI|<=8%)"
        elif half_w <= 0.06:
            verdict = "TIGHT_CI (half<=6%)"
        else:
            verdict = "INCONCLUSIVE (need more N)"

        out.append(
            {
                "arm_a": arm_a,
                "arm_b": arm_b,
                "n": n,
                "both_pass": both_p,
                "only_a": only_a,
                "only_b": only_b,
                "both_fail": both_f,
                "delta_pass_pct": round(delta * 100.0, 2),
                "ci95_lo_pct": round(ci_lo * 100.0, 2),
                "ci95_hi_pct": round(ci_hi * 100.0, 2),
                "mcnemar_p": round(p_mcn, 4),
                "accuracy_verdict": verdict,
                "a_faster_e2e": a_faster,
                "e2e_wilcoxon_p": round(p_e2e, 6),
                "a_cheaper_cost": a_cheaper,
                "cost_delta_pct": round(cost_pct, 2),
                "cost_wilcoxon_p": round(p_cost, 6),
                "eff_in_002_delta_pct": round(eff002_pct, 2),
                "eff_in_002_wilcoxon_p": round(p_eff002, 6),
            }
        )
    return out


def create_daily_no_web_dsh_home(root: pathlib.Path, src_dsh_home: pathlib.Path) -> pathlib.Path:
    """Create a symlink overlay over daily DSH_HOME that only disables tool-web in profiles/acp."""
    overlay = root / f"daily-dsh-noweb-{uuid.uuid4().hex[:8]}"
    overlay.mkdir(parents=True, exist_ok=True)
    for item in src_dsh_home.iterdir():
        if item.name == "profiles":
            continue
        os.symlink(item, overlay / item.name)
    src_profiles = src_dsh_home / "profiles"
    dst_profiles = overlay / "profiles"
    dst_profiles.mkdir(parents=True, exist_ok=True)
    for prof in src_profiles.iterdir():
        if prof.name == "acp":
            continue
        os.symlink(prof, dst_profiles / prof.name)
    src_acp = src_profiles / "acp"
    dst_acp = dst_profiles / "acp"
    dst_acp.mkdir(parents=True, exist_ok=True)
    orig_patch = ""
    for item in src_acp.iterdir():
        if item.name == "cordis.patch.yml":
            orig_patch = item.read_text()
            continue
        os.symlink(item, dst_acp / item.name)
    code_lines = [ln for ln in orig_patch.splitlines() if ln.strip() and not ln.lstrip().startswith("#")]
    if not code_lines or code_lines == ["[]"]:
        new_patch = "- id: tool-web\n  disabled: true\n"
    elif "id: tool-web" in orig_patch:
        new_patch = orig_patch
    else:
        new_patch = orig_patch.rstrip() + "\n- id: tool-web\n  disabled: true\n"
    (dst_acp / "cordis.patch.yml").write_text(new_patch)
    return overlay


WEB_TOOL_TOKENS = ("web_search", "web_fetch", "websearch", "webfetch", "imagesearch", "image_search")


def audit_web_tools(trials: dict[str, list[dict[str, Any]]], arm: str) -> dict[str, Any]:
    invocations = 0
    invoked_names: set[str] = set()
    exposed_trials = 0
    exposed_names: set[str] = set()
    for r in trials.get(arm, []):
        for turn_key in ("turn1", "turn2"):
            for tn in (r.get(turn_key) or {}).get("tool_names") or []:
                low = str(tn).lower()
                if any(tok in low for tok in WEB_TOOL_TOKENS):
                    invocations += 1
                    invoked_names.add(str(tn))
        trial_exposed = False
        for u_key in ("upstream_usage_turn1", "upstream_usage_turn2"):
            for tn in (r.get(u_key) or {}).get("all_tool_names") or []:
                low = str(tn).lower()
                if any(tok in low for tok in WEB_TOOL_TOKENS):
                    trial_exposed = True
                    exposed_names.add(str(tn))
        if trial_exposed:
            exposed_trials += 1
    return {
        "invocations": invocations,
        "invoked_tools": sorted(invoked_names),
        "exposed_trials": exposed_trials,
        "exposed_tools": sorted(exposed_names),
    }


def audit_host_escapes(trials: dict[str, list[dict[str, Any]]], arm: str) -> dict[str, Any]:
    if arm not in ("qoder_molten_dsh", "dsh_molten_qoder"):
        return {"audited_trials": 0, "unaudited_trials": 0, "escapes": None, "escape_tools": []}
    audited = 0
    unaudited = 0
    escape_tools: set[str] = set()
    allowed_qoder_tools = {"mcp_list", "mcp_get", "mcp_call"}
    for r in trials.get(arm, []):
        u1 = r.get("upstream_usage_turn1") or {}
        u2 = r.get("upstream_usage_turn2") or {}
        tools = sorted(set((u1.get("all_tool_names") or []) + (u2.get("all_tool_names") or [])))
        if int(u1.get("calls") or 0) <= 0:
            unaudited += 1
            continue
        audited += 1
        for tn in tools:
            if arm == "qoder_molten_dsh":
                if not tn.startswith("mcp__local_mcp__"):
                    escape_tools.add(tn)
            else:
                if tn not in allowed_qoder_tools and not tn.startswith("mcp__local_mcp__"):
                    escape_tools.add(tn)
    return {
        "audited_trials": audited,
        "unaudited_trials": unaudited,
        "escapes": len(escape_tools) if unaudited == 0 else None,
        "escape_tools": sorted(escape_tools),
    }


def audit_model_alignment(trials: dict[str, list[dict[str, Any]]], arm: str) -> dict[str, Any]:
    models: set[str] = set()
    efforts: set[str] = set()
    max_tokens: set[int] = set()
    tools0_vals: list[int] = []
    ephemeral_calls = 0
    for r in trials.get(arm, []):
        u1 = r.get("upstream_usage_turn1") or {}
        for m in u1.get("models_seen") or []:
            models.add(str(m))
        for e in u1.get("reasoning_efforts_seen") or []:
            efforts.add(str(e))
        for mt in u1.get("max_tokens_seen") or []:
            max_tokens.add(int(mt))
        tc = int(u1.get("tools_count_initial") or 0)
        if tc > 0:
            tools0_vals.append(tc)
        hc = ((r.get("molten_turn1") or {}).get("how_counts") or {})
        ephemeral_calls += int(hc.get("ephemeral") or 0)
    return {
        "models_seen": sorted(models),
        "reasoning_efforts_seen": sorted(efforts),
        "max_tokens_seen": sorted(max_tokens),
        "tools_def_median": int(round(statistics.median(tools0_vals))) if tools0_vals else 0,
        "ephemeral_calls": ephemeral_calls,
    }


def count_untracked_trials(trials: dict[str, list[dict[str, Any]]], arm: str) -> dict[str, Any]:
    any_trials = 0
    py_trials = 0
    for r in trials.get(arm, []):
        g = r.get("grade") or {}
        uf = g.get("untracked_files") or []
        if int(g.get("untracked_count") or len(uf)) > 0:
            any_trials += 1
        if any(str(f).endswith(".py") for f in uf):
            py_trials += 1
    return {"any_trials": any_trials, "py_trials": py_trials}


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def render_swebench_report(doc: dict[str, Any]) -> str:
    arms = doc["arms"]
    sums = doc["summaries"]
    llm_steps = doc["real_llm_steps"]
    pw = doc["pairwise_stats"]
    n_tasks = len(doc["instance_ids"])
    mcfg = doc["model_config"]

    def g(arm: str, key: str, default: Any = 0) -> Any:
        return sums.get(arm, {}).get(key, default)

    def gu(arm: str, section: str, key: str, default: Any = 0) -> Any:
        return (sums.get(arm, {}).get(section) or {}).get(key, default)

    def non_to_errs(arm: str) -> int:
        return sum(
            1
            for r in doc["trials"].get(arm, [])
            if not r["turn1"].get("timed_out")
            and (r["turn1"].get("is_error") or r["turn1"].get("exit_code", 0) not in (0, None))
        )

    sl = doc.get("slice") or {}
    if sl.get("explicit"):
        slice_desc = f"explicit selection ({n_tasks} tasks)"
    else:
        slice_desc = f"stratified indices `[{sl.get('start', 0)}:{sl.get('end', n_tasks)}]` of {sl.get('total_dataset', 500)}"
    audits = doc.get("audits") or {}
    web_aud = audits.get("web") or {}
    sov_aud = audits.get("sovereignty") or {}
    ali_aud = audits.get("alignment") or {}
    unt_aud = audits.get("untracked") or {}
    bin_sha = str(doc.get("molten_binary_sha256") or "unknown")

    lines = [
        f"# Molten Official SWE-bench Verified Four-Arm Six-Dimensional Report (N = {n_tasks} Tasks)",
        "",
        "## 1. Benchmark Protocol & Statistical Design",
        "",
        "- **Official Benchmark**: `SWE-bench/SWE-bench_Verified` (unmodified official `swebench.harness.run_evaluation`, official Docker images; `arm64` preferred with `x86_64` fallback where official `arm64` is unpublished).",
        f"- **Image Arch Split**: `{doc.get('image_arch_breakdown', {})}` (all 4 arms share the exact same image per task).",
        f"- **Harness Configuration**: `{doc.get('harness_isolation', 'unknown')}` (daily user `~/.qoder` and desktop `DSH_HOME` preserved; `WebSearch`/`WebFetch`/`ImageSearch`/`tool-web` disabled on all 4 arms to block GitHub PR leakage).",
        f"- **Sampling Protocol**: Deterministic `seed=42` `(repo, difficulty)` {slice_desc} — zero manual task selection.",
        f"- **Aligned Base Model**: `{mcfg['model']}` (`reasoning_effort = high`, `max_tokens = {mcfg['max_tokens']}`, `context_window = {mcfg['context_window']}`, direct `api.deepseek.com` endpoint across all 4 arms).",
        f"- **Molten Binary**: commit `{doc.get('molten_commit', 'unknown')}` (sha256 `{bin_sha[:12]}`, `mcp_only = true`, 32 KiB read inline cap, `e258a35b` streaming keepalive).",
        f"- **Dataset Slice Composition**: repos `{doc['repo_breakdown']}`; difficulties `{doc['difficulty_breakdown']}`.",
        "",
        "## 2. Six-Dimensional Four-Arm Summary",
        "",
        "| Dimension | Metric | " + " | ".join(f"`{ARM_LABELS[a]}`" for a in arms) + " |",
        "| :--- | :--- | " + " | ".join(":---:" for _ in arms) + " |",
    ]

    def row(dim: str, label: str, vals: list[str]) -> None:
        lines.append(f"| {dim} | {label} | " + " | ".join(vals) + " |")

    pass_cells = []
    for a in arms:
        k, n = g(a, "tasks_passed"), g(a, "tasks_total")
        lo, hi = wilson_ci(k, n)
        pass_cells.append(f"**{k}/{n} ({g(a, 'pass_rate_pct')}%)** `[{lo*100:.1f}%, {hi*100:.1f}%]`")
    row("**1. Accuracy**", "Resolved Pass@1 (95% Wilson CI)", pass_cells)
    row("", "Timeouts / Non-TO Errors / Empty / Untracked `.py`", [
        f"{g(a, 'timeouts')} / {non_to_errs(a)} / {sum(1 for r in doc['trials'][a] if r['grade'].get('empty_patch'))} / {(unt_aud.get(a) or {}).get('py_trials', 0)}"
        for a in arms
    ])
    row("", "Macro F2P+P2P Test Rate", [f"{g(a, 'macro_test_pass_pct')}%" for a in arms])
    row("**2. Latency**", "E2E Wall (Med / Mean)", [
        f"{g(a, 'e2e_wall_median_ms')/1000:.1f}s / {g(a, 'e2e_wall_mean_ms')/1000:.1f}s" for a in arms
    ])
    row("", "Real LLM Step Med (`>=500ms`, excl. fast replay/parallel)", [
        f"{llm_steps[a]['real_llm_step_median_ms']/1000:.2f}s (API={llm_steps[a]['upstream_api_calls']}, fast_ev={llm_steps[a].get('sub_500ms_non_llm_events', llm_steps[a]['replay_step_count_lt_500ms'])})"
        for a in arms
    ])
    row("", "Cold First Event / Turn-2 Med", [
        f"{g(a, 'cold_first_event_median_ms')/1000:.2f}s / {g(a, 'turn2_wall_median_ms')/1000:.2f}s" for a in arms
    ])
    row("**3. Trajectory**", "Mean Steps / Tools (Tool Error Rate)", [
        f"{g(a, 'steps_mean')} / {g(a, 'tool_calls_mean')} ({g(a, 'tool_error_rate_pct')}%)" for a in arms
    ])
    row("**4. Real API Tokens**", "Initial `ctx0` Median (`tools_def` Med)", [
        f"{gu(a, 'upstream_turn1', 'ctx0_median'):,} ({(ali_aud.get(a) or {}).get('tools_def_median', 0)})" for a in arms
    ])
    row("", "Turn-1 Uncached Input / Cache Hit %", [
        f"{gu(a, 'upstream_turn1', 'uncached_in'):,} / {gu(a, 'upstream_turn1', 'cache_hit_pct')}%" for a in arms
    ])
    row("", "Turn-1 Effective Input (`unc + 0.02*cache`)", [
        f"{gu(a, 'upstream_turn1', 'effective_in_0_02x'):,.0f}" for a in arms
    ])
    row("", "Turn-1 Output Tokens", [f"{gu(a, 'upstream_turn1', 'output'):,}" for a in arms])
    row("", "Turn-1 API Cost Peak / Off-Peak (Med Peak)", [
        f"**${gu(a, 'upstream_turn1', 'cost_usd_peak'):.2f}** / ${gu(a, 'upstream_turn1', 'cost_usd_offpeak'):.2f} (${gu(a, 'upstream_turn1', 'cost_usd_peak_median'):.4f})"
        for a in arms
    ])
    row("", "API Errors / Length Truncations / Ephemeral", [
        f"{gu(a, 'upstream_turn1', 'error_calls')} / {gu(a, 'upstream_turn1', 'length_truncations')} / {(ali_aud.get(a) or {}).get('ephemeral_calls', 0)}" for a in arms
    ])
    row("", "Turn-2 Uncached Input / Cache Hit % / Peak Cost (n)", [
        f"{gu(a, 'upstream_turn2', 'uncached_in'):,} / {gu(a, 'upstream_turn2', 'cache_hit_pct')}% / ${gu(a, 'upstream_turn2', 'cost_usd_peak'):.3f} ({gu(a, 'upstream_turn2', 'samples')})"
        for a in arms
    ])
    row("**5. Control Plane**", "MCP Inversions / `tool_resume` Med", [
        "N/A" if a in ("qoder_native", "dsh_single") else f"{gu(a, 'control_plane', 'mcp_calls')} / **{gu(a, 'control_plane', 'tool_resume_median_ms')} ms**"
        for a in arms
    ])
    row("", "Turn-1 Inbound Reduction", [
        "N/A" if a in ("qoder_native", "dsh_single") else f"`{gu(a, 'control_plane', 'turn1_inbound_bytes')/1e6:.2f} MB -> {gu(a, 'control_plane', 'turn1_initial_prompt_bytes')/1e3:.1f} KB` (**-{gu(a, 'control_plane', 'turn1_reduction_pct')}%**)"
        for a in arms
    ])
    row("", "Turn-2 Prefix Diet (n)", [
        "N/A" if a in ("qoder_native", "dsh_single") else f"`{gu(a, 'control_plane', 'turn2_inbound_bytes')/1e6:.2f} MB -> {gu(a, 'control_plane', 'turn2_delta_bytes')/1e3:.1f} KB` (**-{gu(a, 'control_plane', 'turn2_diet_pct')}%**, n={gu(a, 'control_plane', 'turn2_samples')})"
        for a in arms
    ])
    row("**6. Sovereignty**", "Host Escapes (Audited) / Web Calls (Exposed)", [
        f"Native bound / {(web_aud.get(a) or {}).get('invocations', 0)} (exp={(web_aud.get(a) or {}).get('exposed_trials', 0)})"
        if a in ("qoder_native", "dsh_single")
        else (
            f"**{(sov_aud.get(a) or {}).get('escapes')}** "
            f"({(sov_aud.get(a) or {}).get('audited_trials', 0)}/{g(a, 'tasks_total')}) / "
            f"{(web_aud.get(a) or {}).get('invocations', 0)} (exp={(web_aud.get(a) or {}).get('exposed_trials', 0)})"
        )
        for a in arms
    ])

    lines.extend([
        "",
        "## 3. Pairwise Statistical Confidence Tests",
        "",
        "| Pair (A vs B) | N | Discordant (A-only / B-only) | Delta Pass@1 (95% Boot CI) | McNemar `p` | Accuracy Verdict | E2E A Faster (`p`) | Peak USD Cost Delta / A Cheaper (`p`) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for item in pw:
        la = ARM_LABELS[item["arm_a"]]
        lb = ARM_LABELS[item["arm_b"]]
        lines.append(
            f"| `{la}` vs `{lb}` | {item['n']} | {item['only_a']} / {item['only_b']} (both {item['both_pass']}) | "
            f"{item['delta_pass_pct']:+.1f}% `[{item['ci95_lo_pct']:+.1f}%, {item['ci95_hi_pct']:+.1f}%]` | "
            f"{item['mcnemar_p']:.4f} | **{item['accuracy_verdict']}** | "
            f"{item['a_faster_e2e']}/{item['n']} (`{item['e2e_wilcoxon_p']:.2e}`) | "
            f"{item['cost_delta_pct']:+.1f}% / {item['a_cheaper_cost']}/{item['n']} (`{item['cost_wilcoxon_p']:.2e}`) |"
        )
    lines.append("")
    return "\n".join(lines) + "\n"


def finalize_and_write_outputs(
    out_dir: pathlib.Path,
    run_id: str,
    started_at: dt.datetime,
    selected_arms: list[str],
    selected_rows: list[dict[str, Any]],
    trials: dict[str, list[dict[str, Any]]],
    molten_commit: str,
    qmodel: dict[str, Any],
    molten_bin_sha256: str = "unknown",
    slice_info: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from collections import Counter

    summaries = {a: sdb.summarize_rows(a, trials[a]) for a in selected_arms}
    web_aud = {a: audit_web_tools(trials, a) for a in selected_arms}
    sov_aud = {a: audit_host_escapes(trials, a) for a in selected_arms}
    ali_aud = {a: audit_model_alignment(trials, a) for a in selected_arms}
    unt_aud = {a: count_untracked_trials(trials, a) for a in selected_arms}
    for a in selected_arms:
        if "control_plane" in summaries[a]:
            summaries[a]["control_plane"]["host_escapes"] = sov_aud[a]["escapes"]
    llm_steps = {a: real_llm_step_stats(trials[a]) for a in selected_arms}
    pw = compute_pairwise_stats(trials)
    arch_by_id: dict[str, str] = {}
    for a in selected_arms:
        for r in trials.get(a, []):
            tid = r["task_id"]
            if tid not in arch_by_id:
                arch_by_id[tid] = str((r.get("grade") or {}).get("image_arch") or "arm64")
    image_arch_breakdown = dict(Counter(arch_by_id.get(r["instance_id"], "arm64") for r in selected_rows).most_common())
    doc = {
        "schema_version": 2,
        "benchmark": "SWE-bench/SWE-bench_Verified",
        "ordering": "stratified_repo_difficulty_seed42",
        "slice": slice_info or {"start": 0, "end": len(selected_rows), "total_dataset": 500, "explicit": False},
        "image_arch_breakdown": image_arch_breakdown,
        "run_id": run_id,
        "started_at": started_at.isoformat(),
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "molten_commit": molten_commit,
        "molten_binary_sha256": molten_bin_sha256,
        "harness_isolation": "daily_asymmetric_no_web",
        "web_tool_calls": {a: web_aud[a]["invocations"] for a in selected_arms},
        "audits": {
            "web": web_aud,
            "sovereignty": sov_aud,
            "alignment": ali_aud,
            "untracked": unt_aud,
        },
        "arms": selected_arms,
        "instance_ids": [r["instance_id"] for r in selected_rows],
        "repo_breakdown": dict(Counter(r["repo"].split("/")[-1] for r in selected_rows).most_common()),
        "difficulty_breakdown": dict(Counter(r["difficulty"] for r in selected_rows).most_common()),
        "model_config": {
            "model": qmodel["model_name"],
            "display_name": qmodel["display_name"],
            "reasoning_effort": "high",
            "max_tokens": qmodel["max_output_tokens"],
            "context_window": qmodel["context_window"],
        },
        "summaries": summaries,
        "real_llm_steps": llm_steps,
        "pairwise_stats": pw,
        "trials": trials,
    }
    json_path = out_dir / "swebench-benchmark.json"
    json_path.write_text(sdb.sanitize_text(json.dumps(doc, indent=2, ensure_ascii=False)) + "\n")
    md_path = out_dir / "SWEBENCH_REPORT.md"
    md_path.write_text(sdb.sanitize_text(render_swebench_report(doc)))
    return doc


def main() -> int:
    parser = argparse.ArgumentParser(description="Official SWE-bench Verified Four-Arm Six-Dimensional Benchmark")
    parser.add_argument("--dataset-json", default=str(DEFAULT_DATASET_JSON))
    parser.add_argument("--swebench-venv", default=str(DEFAULT_SWEBENCH_VENV))
    parser.add_argument("--start", type=int, default=0, help="Start index in stratified 500-task order")
    parser.add_argument("--count", type=int, default=50, help="Number of tasks to include from --start")
    parser.add_argument("--instances", default="", help="Optional explicit comma-separated instance_ids")
    parser.add_argument("--arms", default=",".join(ALL_ARMS))
    parser.add_argument("--arm-workers", type=int, default=2)
    parser.add_argument("--timeout-sec", type=int, default=480)
    parser.add_argument("--qoder-display-name", default="deepseek-flash-bench")
    parser.add_argument("--work-root", default=str(pathlib.Path.home() / "Library/Caches/molten-bench/swe-work"))
    parser.add_argument("--output-dir", default="/tmp/molten-swebench-v1")
    parser.add_argument("--molten-bin", default=str(BENCH_DIR.parent / "target/release/molten"))
    parser.add_argument("--keep-images", action="store_true", help="Do not remove task Docker image after all arms finish")
    parser.add_argument("--report-only", action="store_true", help="Regenerate report from checkpoint without running trials")
    args = parser.parse_args()

    selected_arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    for a in selected_arms:
        if a not in ALL_ARMS:
            raise SystemExit(f"Unknown arm: {a}")

    dataset_json = pathlib.Path(args.dataset_json)
    swebench_python = pathlib.Path(args.swebench_venv) / "bin/python"
    if not dataset_json.is_file():
        raise SystemExit(f"Missing dataset json: {dataset_json}")
    if not swebench_python.is_file():
        raise SystemExit(f"Missing swebench python: {swebench_python}")

    ordered_rows = load_stratified_swebench(dataset_json, seed=42)
    if args.instances.strip():
        want = [x.strip() for x in args.instances.split(",") if x.strip()]
        by_id = {r["instance_id"]: r for r in ordered_rows}
        selected_rows = [by_id[iid] for iid in want if iid in by_id]
    else:
        selected_rows = ordered_rows[args.start : args.start + args.count]
    if not selected_rows:
        raise SystemExit("No SWE-bench instances selected")

    work_root = pathlib.Path(args.work_root)
    out_dir = pathlib.Path(args.output_dir)
    molten_bin = pathlib.Path(args.molten_bin)
    work_root.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    os.environ["TMPDIR"] = str(work_root)

    molten_commit = subprocess.check_output(
        ["git", "-C", str(BENCH_DIR.parent), "rev-parse", "--short=8", "HEAD"], text=True
    ).strip()
    molten_bin_sha256 = sha256_file(molten_bin) if molten_bin.is_file() else "unknown"
    slice_info = {
        "start": args.start,
        "end": args.start + len(selected_rows),
        "total_dataset": len(ordered_rows),
        "explicit": bool(args.instances.strip()),
    }

    qoder_cmd = ha.discover_qoder_command()
    qmodel = sdb.discover_qoder_custom_model(args.qoder_display_name)
    dsh_rt = sdb.load_dsh_runtime()

    ckpt_path = out_dir / "checkpoint.json"
    started_at = dt.datetime.now(dt.timezone.utc)
    run_id = f"swebench-{started_at.strftime('%Y%m%dT%H%M%SZ')}"
    prev_trials_all: dict[str, list[dict[str, Any]]] = {}
    trials: dict[str, list[dict[str, Any]]] = {a: [] for a in selected_arms}
    done_pairs: set[tuple[str, str]] = set()

    if ckpt_path.is_file():
        prev = json.loads(ckpt_path.read_text())
        run_id = prev.get("run_id", run_id)
        if prev.get("started_at"):
            started_at = dt.datetime.fromisoformat(prev["started_at"])
        for k_arm, rows_arm in (prev.get("trials") or {}).items():
            prev_trials_all[k_arm] = [sdb.enrich_trial_usage_costs(r) for r in rows_arm]
        for a in selected_arms:
            trials[a] = list(prev_trials_all.get(a, []))
            for r in trials[a]:
                done_pairs.add((a, r["task_id"]))
        print(f"Resumed checkpoint {run_id}: {len(done_pairs)} completed (arm, instance) trials", flush=True)

    if args.report_only:
        rep_trials = dict(prev_trials_all)
        for a in selected_arms:
            rep_trials[a] = trials[a]
        rep_arms = [a for a in ALL_ARMS if rep_trials.get(a)]
        done_ids = set.intersection(*(set(r["task_id"] for r in rep_trials[a]) for a in rep_arms)) if rep_arms else set()
        completed_rows = [r for r in selected_rows if r["instance_id"] in done_ids]
        filtered_trials = {a: [r for r in rep_trials[a] if r["task_id"] in done_ids] for a in rep_arms}
        doc = finalize_and_write_outputs(
            out_dir, run_id, started_at, rep_arms, completed_rows, filtered_trials, molten_commit, qmodel,
            molten_bin_sha256=molten_bin_sha256,
            slice_info=slice_info,
        )
        print(render_swebench_report(doc), flush=True)
        return 0

    bridge = SweBenchBridge(swebench_python, dataset_json)
    sdb.prepare_unified_workspace = bridge.prepare
    sdb.verify_unified_workspace = bridge.verify

    # Preserve daily asymmetric harness configs while strictly disabling web tools on all 4 arms
    daily_dsh_home = create_daily_no_web_dsh_home(work_root, pathlib.Path(dsh_rt["home"]))
    dsh_rt["home"] = str(daily_dsh_home)
    qshared_root = work_root / "qoder-fixed-homes-swe"
    qfix_nat = sdb.QoderUpstreamFixture(qshared_root, "native", qmodel) if "qoder_native" in selected_arms else None
    qfix_inv = sdb.QoderUpstreamFixture(qshared_root, "inv", qmodel) if "dsh_molten_qoder" in selected_arms else None

    orig_run_qoder_turn = ha.run_qoder_turn
    orig_start_molten = ha.start_isolated_molten
    orig_run_dsh_turn = sdb.run_dsh_headless_turn

    def daily_noweb_run_qoder_turn(*a: Any, **kw: Any) -> dict[str, Any]:
        kw.setdefault("extra_args", ["--disallowed-tools", "WebSearch,WebFetch,ImageSearch"])
        return orig_run_qoder_turn(*a, **kw)

    def daily_noweb_start_molten(mbin: pathlib.Path, sdir: pathlib.Path) -> tuple[subprocess.Popen[str], int, str]:
        return orig_start_molten(mbin, sdir, dsh_home_override=str(daily_dsh_home))

    def daily_noweb_run_dsh_turn(
        rt: dict[str, Any],
        ws: pathlib.Path,
        patch_path: pathlib.Path,
        prompt: str,
        timeout_sec: int,
        session_id: str | None = None,
        extra_env: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        cur = patch_path.read_text() if patch_path.is_file() else ""
        if "id: tool-web" not in cur:
            cur = "- id: tool-web\n  disabled: true\n" + cur
            patch_path.write_text(cur)
        return orig_run_dsh_turn(rt, ws, patch_path, prompt, timeout_sec, session_id, extra_env)

    ha.run_qoder_turn = daily_noweb_run_qoder_turn
    ha.start_isolated_molten = daily_noweb_start_molten
    sdb.run_dsh_headless_turn = daily_noweb_run_dsh_turn

    ckpt_lock = threading.Lock()

    def save_checkpoint() -> None:
        with ckpt_lock:
            merged_trials = dict(prev_trials_all)
            for a in selected_arms:
                merged_trials[a] = trials[a]
            merged_arms = [a for a in ALL_ARMS if a in merged_trials]
            payload = {
                "run_id": run_id,
                "started_at": started_at.isoformat(),
                "arms": merged_arms,
                "trials": merged_trials,
            }
            tmp_p = ckpt_path.with_suffix(".tmp")
            tmp_p.write_text(sdb.sanitize_text(json.dumps(payload, indent=2, ensure_ascii=False)) + "\n")
            tmp_p.replace(ckpt_path)

    def run_one(arm: str, task: sdb.UnifiedTask) -> dict[str, Any]:
        if arm == "qoder_native":
            return sdb.run_arm_qoder_native(task, work_root, work_root, qoder_cmd, qmodel, fixture=qfix_nat)
        if arm == "qoder_molten_dsh":
            return sdb.run_arm_qoder_molten_dsh(task, work_root, work_root, qoder_cmd, molten_bin, dsh_rt)
        if arm == "dsh_single":
            return sdb.run_arm_dsh_single(task, work_root, work_root, dsh_rt)
        if arm == "dsh_molten_qoder":
            return sdb.run_arm_dsh_molten_qoder(
                task, work_root, work_root, qoder_cmd, molten_bin, dsh_rt, qmodel, fixture=qfix_inv, disallow_web=True
            )
        raise ValueError(arm)

    print(
        f"Starting {run_id}: {len(selected_rows)} SWE-bench Verified tasks x {len(selected_arms)} arms "
        f"(model={qmodel['display_name']}, arm_workers={args.arm_workers}, timeout={args.timeout_sec}s)",
        flush=True,
    )

    try:
        for idx, inst in enumerate(selected_rows, 1):
            iid = inst["instance_id"]
            pending_arms = [a for a in selected_arms if (a, iid) not in done_pairs]
            if not pending_arms:
                print(f"[{idx:03d}/{len(selected_rows):03d}] Skipping completed {iid}", flush=True)
                continue

            task = sdb.UnifiedTask(
                task_id=iid,
                tier="swebench-verified",
                suite="SWE-bench/SWE-bench_Verified",
                category=inst["repo"].split("/")[-1],
                language=inst["difficulty"],
                timeout_sec=args.timeout_sec,
            )

            print(
                f"[{idx:03d}/{len(selected_rows):03d}] {iid} ({task.category} | {task.language}) "
                f"arms={pending_arms} ...",
                flush=True,
            )

            t_pull = time.monotonic()
            resolved_image, image_arch = ensure_image_pulled(inst["image"])
            inst_rt = dict(inst, image=resolved_image, image_arch=image_arch)
            tar_path = work_root / f"base_{iid}_{uuid.uuid4().hex[:8]}.tar"
            export_testbed_tar(resolved_image, tar_path)
            bridge.register_task(inst_rt, tar_path)
            print(f"    image+tar ready in {time.monotonic() - t_pull:.1f}s ({resolved_image}, arch={image_arch})", flush=True)

            try:
                w = max(1, min(args.arm_workers, len(pending_arms)))
                for b_start in range(0, len(pending_arms), w):
                    batch = pending_arms[b_start : b_start + w]
                    if len(batch) == 1:
                        arm = batch[0]
                        batch_results = [(arm, run_one(arm, task))]
                    else:
                        with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                            futs = [(a, pool.submit(run_one, a, task)) for a in batch]
                            batch_results = [(a, f.result()) for a, f in futs]

                    for arm, res in batch_results:
                        trials[arm].append(res)
                        done_pairs.add((arm, iid))
                        u1 = res.get("upstream_usage_turn1") or {}
                        t1 = res["turn1"]
                        t2 = res.get("turn2") or {}
                        e2e_s = (float(t1["wall_ms"]) + float(t2.get("wall_ms") or 0.0)) / 1000.0
                        g = res["grade"]
                        extra = ""
                        if "molten_turn2" in res and (res["molten_turn2"] or {}).get("prompt_bytes_continue"):
                            extra = f", t2_diet={res.get('relay_turn2_in_bytes',0)}B->{res['molten_turn2']['prompt_bytes_continue']}B"
                        print(
                            f"    -> {arm:17s}: {'RESOLVED' if res['passed'] else 'UNRESOLVED'} "
                            f"(f2p={g.get('f2p_passed',0)}/{g.get('f2p_total',0)}, st={g.get('status','')}, "
                            f"e2e={e2e_s:.1f}s, t1={t1['wall_ms']/1000:.1f}s, tools={t1.get('tool_calls',0)}, "
                            f"err={t1.get('tool_errors',0)}, ctx0={u1.get('ctx0',0)}, "
                            f"uncached={u1.get('uncached_in',0)}, hit={u1.get('cache_hit_pct',0)}%, "
                            f"out={u1.get('output',0)}, usd=${u1.get('cost_usd_peak',0):.4f}, to={t1.get('timed_out',False)}{extra})",
                            flush=True,
                        )
                    save_checkpoint()
            finally:
                bridge.cleanup_all_for_instance(iid)
                bridge.unregister_task(iid)
                tar_path.unlink(missing_ok=True)
                if not args.keep_images:
                    remove_image_best_effort(resolved_image)
    finally:
        if qfix_nat is not None:
            qfix_nat.stop()
        if qfix_inv is not None:
            qfix_inv.stop()
        shutil.rmtree(daily_dsh_home, ignore_errors=True)

    # Build final report over all selected tasks that have completed across all arms
    rep_trials = dict(prev_trials_all)
    for a in selected_arms:
        rep_trials[a] = trials[a]
    rep_arms = [a for a in ALL_ARMS if rep_trials.get(a)]
    done_ids = set.intersection(*(set(r["task_id"] for r in rep_trials[a]) for a in rep_arms)) if rep_arms else set()
    completed_rows = [r for r in selected_rows if r["instance_id"] in done_ids]
    filtered_trials = {a: [r for r in rep_trials[a] if r["task_id"] in done_ids] for a in rep_arms}
    doc = finalize_and_write_outputs(
        out_dir, run_id, started_at, rep_arms, completed_rows, filtered_trials, molten_commit, qmodel,
        molten_bin_sha256=molten_bin_sha256,
        slice_info=slice_info,
    )
    print("\n" + render_swebench_report(doc), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
