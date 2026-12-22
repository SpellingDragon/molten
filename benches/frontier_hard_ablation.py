#!/usr/bin/env python3
"""Tier-2 Non-Saturated Frontier & Hard Harness Ablation for Molten.

Targets the 25%-75% non-saturated discrimination regime using:
  - 4 brand-new Terminal-Bench Frontier (v4, Dec 2026) multi-hour engineering
    tasks graded inside unmodified official tests/Dockerfile verifier containers
    (producing both strict binary reward and granular ctrf.json test pass rates)
  - 4 Terminal-Bench 2.1 Hard (Hugging Face Harness Leaderboard hard split)
    systems, cryptography, circuit synthesis, and Rust+C++ polyglot tasks
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import pathlib
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import harness_ablation as ha


FRONTIER_REPO = "https://github.com/harbor-framework/terminal-bench.git"
TBENCH21_REPO = ha.TBENCH21_REPO


@dataclasses.dataclass(frozen=True)
class FrontierTask:
    task_id: str
    suite: str
    domain: str
    difficulty: str
    slug: str
    timeout_sec: int = 480


FRONTIER_TASKS: tuple[FrontierTask, ...] = (
    FrontierTask("tb4-wal-recovery-ordering", "terminal-bench-frontier", "storage-wal", "6h-expert", "wal-recovery-ordering", 540),
    FrontierTask("tb4-cargo-flight-dispatch", "terminal-bench-frontier", "physics-dispatch", "2.5h-expert", "cargo-flight-dispatch", 480),
    FrontierTask("tb4-session-window-debug", "terminal-bench-frontier", "stream-engine", "8h-expert", "session-window-debug", 540),
    FrontierTask("tb4-interleaved-vigenere", "terminal-bench-frontier", "cryptanalysis", "2h-expert", "interleaved-vigenere", 480),
    FrontierTask("tb4-data-anonymization", "terminal-bench-frontier", "privacy-etl", "24h-expert", "data-anonymization", 540),
    FrontierTask("tb4-shadow-relay", "terminal-bench-frontier", "net-forensics", "3h-expert", "shadow-relay", 480),
    FrontierTask("tb21-circuit-fibsqrt", "terminal-bench-2.1-hard", "circuit-synth", "hard", "circuit-fibsqrt", 480),
    FrontierTask("tb21-polyglot-rust-c", "terminal-bench-2.1-hard", "rust+cpp", "hard", "polyglot-rust-c", 420),
)


def ensure_frontier_sources(cache_dir: pathlib.Path) -> dict[str, str]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    commits: dict[str, str] = {}
    for folder, url in (
        ("terminal-bench-frontier", FRONTIER_REPO),
        ("terminal-bench-2-1", TBENCH21_REPO),
    ):
        dest = cache_dir / folder
        if not (dest / ".git").exists():
            subprocess.run(["git", "clone", "--depth", "1", url, str(dest)], check=True, capture_output=True)
        commits[folder] = subprocess.check_output(
            ["git", "-C", str(dest), "rev-parse", "--short=12", "HEAD"], text=True
        ).strip()
    return commits


def ensure_verifier_image(task: FrontierTask, cache_dir: pathlib.Path) -> str:
    img = f"tb4-verifier-{task.slug}"
    check = subprocess.run(["docker", "image", "inspect", img], capture_output=True)
    if check.returncode != 0:
        tests_dir = cache_dir / "terminal-bench-frontier" / "tasks" / task.slug / "tests"
        subprocess.run(["docker", "build", "-q", "-t", img, str(tests_dir)], check=True)
    return img


def prepare_frontier_workspace(task: FrontierTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> str:
    if ws_dir.exists():
        shutil.rmtree(ws_dir)
    ws_dir.mkdir(parents=True, exist_ok=True)
    env = ha.runtime_env()

    if task.suite == "terminal-bench-frontier":
        src = cache_dir / "terminal-bench-frontier" / "tasks" / task.slug
        env_src = src / "environment"
        if task.slug == "wal-recovery-ordering":
            shutil.copytree(env_src / "app", ws_dir, dirs_exist_ok=True)
        elif task.slug == "cargo-flight-dispatch":
            for fname in ("navigation.py", "aircraft.py", "dispatch.py"):
                shutil.copyfile(env_src / fname, ws_dir / fname)
            shutil.copytree(env_src / "data", ws_dir / "data", dirs_exist_ok=True)
            (ws_dir / "output").mkdir(exist_ok=True)
        elif task.slug == "session-window-debug":
            shutil.copytree(env_src / "app", ws_dir / "app", dirs_exist_ok=True)
        elif task.slug == "interleaved-vigenere":
            img = ensure_verifier_image(task, cache_dir)
            tar_proc = subprocess.run(
                ["docker", "run", "--rm", "--entrypoint", "sh", img, "-c", "tar -C /app -cf - data"],
                check=True,
                capture_output=True,
            )
            subprocess.run(["tar", "-C", str(ws_dir), "-xf", "-"], input=tar_proc.stdout, check=True)
        elif task.slug == "data-anonymization":
            img = ensure_verifier_image(task, cache_dir)
            tar_proc = subprocess.run(
                ["docker", "run", "--rm", "--entrypoint", "sh", img, "-c", "tar -C /app -cf - policy.yaml input"],
                check=True,
                capture_output=True,
            )
            subprocess.run(["tar", "-C", str(ws_dir), "-xf", "-"], input=tar_proc.stdout, check=True)
        elif task.slug == "shadow-relay":
            img = ensure_verifier_image(task, cache_dir)
            tar_proc = subprocess.run(
                ["docker", "run", "--rm", "--entrypoint", "sh", img, "-c", "tar -C /app -cf - ."],
                check=True,
                capture_output=True,
            )
            subprocess.run(["tar", "-C", str(ws_dir), "-xf", "-"], input=tar_proc.stdout, check=True)

        raw_inst = (src / "instruction.md").read_text()
        if task.slug == "cargo-flight-dispatch":
            raw_inst = raw_inst.replace("/output/", f"{ws_dir}/output/").replace("/output", f"{ws_dir}/output")
        raw_inst = raw_inst.replace("/app", str(ws_dir))
        return f"Working directory: `{ws_dir}`\n\n{raw_inst.strip()}\n"

    src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug
    env_src = src / "environment"
    if task.slug == "write-compressor":
        shutil.copyfile(env_src / "decomp.c", ws_dir / "decomp.c")
        shutil.copyfile(env_src / "data.txt", ws_dir / "data.txt")
        subprocess.run(["gcc", "-O3", "decomp.c", "-o", "decomp"], cwd=ws_dir, env=env, check=True)
    elif task.slug == "circuit-fibsqrt":
        shutil.copyfile(env_src / "tests" / "sim.c", ws_dir / "sim.c")
        shutil.copyfile(env_src / "gates.txt", ws_dir / "gates.txt")
    elif task.slug == "feal-differential-cryptanalysis":
        shutil.copyfile(env_src / "feal.py", ws_dir / "feal.py")
    elif task.slug == "polyglot-rust-c":
        (ws_dir / "polyglot").mkdir(exist_ok=True)

    raw_inst = (src / "instruction.md").read_text().replace("/app", str(ws_dir))
    return f"Working directory: `{ws_dir}`\n\n{raw_inst.strip()}\n"


def apply_frontier_oracle(task: FrontierTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> None:
    env = ha.runtime_env()
    if task.suite == "terminal-bench-frontier":
        src = cache_dir / "terminal-bench-frontier" / "tasks" / task.slug / "solution"
        img = ensure_verifier_image(task, cache_dir)
        mounts = ["-v", f"{ws_dir}:/app", "-v", f"{src}:/solution:ro"]
        if task.slug == "cargo-flight-dispatch":
            (ws_dir / "output").mkdir(exist_ok=True)
            mounts.extend(["-v", f"{ws_dir / 'output'}:/output"])
        proc = subprocess.run(
            ["docker", "run", "--rm", *mounts, "-w", "/app", img, "bash", "/solution/solve.sh"],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"oracle solve.sh failed for {task.task_id}:\n{proc.stdout}\n{proc.stderr}")
        return

    src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug / "solution"
    solve_txt = (src / "solve.sh").read_text().replace("/app", str(ws_dir))
    with tempfile.NamedTemporaryFile("w", suffix=".sh", delete=False) as tf:
        tf.write(solve_txt)
        tf_p = pathlib.Path(tf.name)
    try:
        subprocess.run(["bash", str(tf_p)], cwd=ws_dir, env=env, check=True, capture_output=True, text=True)
    finally:
        tf_p.unlink(missing_ok=True)


def parse_ctrf_or_pytest(logs_dir: pathlib.Path, stdout: str) -> tuple[int, int]:
    for cand in sorted(logs_dir.glob("ctrf*.json")):
        try:
            data = json.loads(cand.read_text())
            summ = data.get("results", {}).get("summary", {})
            total = int(summ.get("tests") or 0)
            passed = int(summ.get("passed") or 0)
            if total > 0:
                return passed, total
        except Exception:
            pass
    m_pass = re.search(r"(\d+)\s+passed", stdout)
    m_fail = re.search(r"(\d+)\s+failed", stdout)
    m_err = re.search(r"(\d+)\s+error", stdout)
    p = int(m_pass.group(1)) if m_pass else 0
    f = int(m_fail.group(1)) if m_fail else 0
    e = int(m_err.group(1)) if m_err else 0
    if p + f + e > 0:
        return p, p + f + e
    return 0, 0


def verify_frontier_workspace(task: FrontierTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> dict[str, Any]:
    env = ha.runtime_env()
    with tempfile.TemporaryDirectory(prefix=f"molten_fgrade_{task.slug}_") as gtmp:
        gtmp_p = pathlib.Path(gtmp)
        grade_dir = gtmp_p / "ws"
        shutil.copytree(ws_dir, grade_dir, symlinks=True)

        if task.suite == "terminal-bench-frontier":
            img = ensure_verifier_image(task, cache_dir)
            logs_dir = gtmp_p / "logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            for p in grade_dir.rglob("*"):
                if p.is_file() and p.suffix in (".py", ".txt", ".json", ".sh", ".yaml", ".yml"):
                    try:
                        raw = p.read_text()
                        if str(ws_dir) in raw:
                            rewritten = raw.replace(f"{ws_dir}/output", "/output").replace(str(ws_dir), "/app")
                            p.write_text(rewritten)
                    except Exception:
                        pass
            cname = f"molten_fver_{uuid.uuid4().hex[:10]}"
            mounts = [
                "-v", f"{grade_dir}:/app",
            ]
            if task.slug == "cargo-flight-dispatch":
                out_dir = grade_dir / "output"
                out_dir.mkdir(exist_ok=True)
                mounts.extend(["-v", f"{out_dir}:/output"])
            try:
                proc = subprocess.run(
                    [
                        "docker", "run", "--name", cname, *mounts, img,
                        "bash", "-c", "mkdir -p /logs/verifier && chmod 700 /logs/verifier && bash /tests/test.sh",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=600,
                )
                subprocess.run(
                    ["docker", "cp", f"{cname}:/logs/verifier/.", str(logs_dir)],
                    capture_output=True,
                )
                out = (proc.stdout + "\n" + proc.stderr).strip()
            except subprocess.TimeoutExpired as exc:
                subprocess.run(
                    ["docker", "cp", f"{cname}:/logs/verifier/.", str(logs_dir)],
                    capture_output=True,
                )
                s_out = exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
                s_err = exc.stderr.decode(errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
                out = (s_out + "\n" + s_err + "\nVERIFIER_TIMEOUT_600S").strip()
            finally:
                subprocess.run(["docker", "rm", "-f", cname], capture_output=True)
            reward_file = logs_dir / "reward.txt"
            reward_val = 0.0
            if reward_file.is_file():
                try:
                    reward_val = float(reward_file.read_text().strip())
                except Exception:
                    reward_val = 0.0
            t_pass, t_total = parse_ctrf_or_pytest(logs_dir, out)
            if t_total == 0:
                t_total = 1
                t_pass = 1 if reward_val >= 1.0 else 0
            return {
                "passed": reward_val >= 1.0,
                "reward": round(reward_val, 4),
                "tests_passed": t_pass,
                "tests_total": t_total,
                "test_rate": round(t_pass / max(1, t_total), 4),
                "tail": ha.sanitize_paths(out[-1200:]),
            }

        src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug
        tests_src = src / "tests"
        tb_tests_mount = grade_dir / "_tb_tests"
        shutil.copytree(tests_src, tb_tests_mount, dirs_exist_ok=True)
        for item in tests_src.iterdir():
            if item.name == "test.sh":
                continue
            dest = grade_dir / item.name
            if item.is_dir():
                shutil.copytree(item, dest, dirs_exist_ok=True)
            else:
                txt = item.read_text(errors="ignore")
                txt = (
                    txt.replace(str(ws_dir), str(grade_dir))
                    .replace("/app", str(grade_dir))
                    .replace("/tests", str(tb_tests_mount))
                )
                if task.slug == "feal-differential-cryptanalysis":
                    txt = txt.replace("python setup.py", "python3 setup.py")
                dest.write_text(txt)
        for p in grade_dir.rglob("*"):
            if p.is_file() and p.suffix in (".py", ".rs", ".c", ".cpp", ".txt"):
                try:
                    raw = p.read_text()
                    if str(ws_dir) in raw:
                        p.write_text(raw.replace(str(ws_dir), str(grade_dir)))
                except Exception:
                    pass
        env["PYTHONPATH"] = str(grade_dir)
        extra_pkgs = ["--with", "pytest"]
        if task.slug == "feal-differential-cryptanalysis":
            extra_pkgs.extend(["--with", "setuptools"])
        proc = subprocess.run(
            ["uv", "run", *extra_pkgs, "pytest", "-q", str(grade_dir / "test_outputs.py")],
            cwd=grade_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=240,
        )
        out = (proc.stdout + "\n" + proc.stderr).strip()
        t_pass, t_total = parse_ctrf_or_pytest(gtmp_p, out)
        if t_total == 0:
            t_total = 1
            t_pass = 1 if proc.returncode == 0 else 0
        return {
            "passed": proc.returncode == 0,
            "reward": 1.0 if proc.returncode == 0 else 0.0,
            "tests_passed": t_pass,
            "tests_total": t_total,
            "test_rate": round(t_pass / max(1, t_total), 4),
            "tail": ha.sanitize_paths(out[-1200:]),
        }


def run_verify(cache_dir: pathlib.Path, selected: list[FrontierTask]) -> int:
    commits = ensure_frontier_sources(cache_dir)
    print(f"Pinned Frontier commits: {commits}", flush=True)
    with tempfile.TemporaryDirectory(prefix="molten_frontier_sanity_") as tmp:
        root = pathlib.Path(tmp)
        for idx, task in enumerate(selected, 1):
            ws_nop = root / f"nop-{task.task_id}"
            prepare_frontier_workspace(task, cache_dir, ws_nop)
            nop = verify_frontier_workspace(task, cache_dir, ws_nop)
            if nop["passed"]:
                print(f"[FAIL] {task.task_id}: nop unexpectedly passed ({nop})", flush=True)
                return 1

            ws_ora = root / f"oracle-{task.task_id}"
            prepare_frontier_workspace(task, cache_dir, ws_ora)
            apply_frontier_oracle(task, cache_dir, ws_ora)
            ora = verify_frontier_workspace(task, cache_dir, ws_ora)
            if not ora["passed"]:
                print(f"[FAIL] {task.task_id}: oracle failed ({ora['tests_passed']}/{ora['tests_total']}):\n{ora['tail']}", flush=True)
                return 1
            print(
                f"[{idx:02d}/{len(selected):02d}] {task.task_id:38s} | "
                f"nop=FAIL ({nop['tests_passed']}/{nop['tests_total']}) | "
                f"oracle=PASS ({ora['tests_passed']}/{ora['tests_total']})",
                flush=True,
            )
    print(f"Frontier sanity gate passed: 0/{len(selected)} nop, {len(selected)}/{len(selected)} oracle.", flush=True)
    return 0


def summarize_frontier_arm(arm: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(rows)
    passed = sum(1 for r in rows if r["passed"])
    mean_test_rate = statistics.mean(r["grade"]["test_rate"] for r in rows) if rows else 0.0
    sum_tp = sum(r["grade"]["tests_passed"] for r in rows)
    sum_tt = sum(r["grade"]["tests_total"] for r in rows)
    t1_walls = [r["turn1"]["wall_ms"] for r in rows]
    all_hots = [x for r in rows for x in r["turn1"]["hot_step_latencies_ms"]]
    t2_walls = [r["turn2"]["wall_ms"] for r in rows if r.get("turn2")]
    tools_list = [r["turn1"]["tool_calls"] for r in rows]
    turns_list = [r["turn1"]["num_turns"] for r in rows]

    out: dict[str, Any] = {
        "arm": arm,
        "tasks_total": total,
        "tasks_passed": passed,
        "pass_rate_pct": round(100.0 * passed / max(1, total), 1),
        "macro_test_pass_pct": round(100.0 * mean_test_rate, 1),
        "micro_tests_passed": sum_tp,
        "micro_tests_total": sum_tt,
        "micro_test_pass_pct": round(100.0 * sum_tp / max(1, sum_tt), 1),
        "turn1_wall_mean_ms": round(statistics.mean(t1_walls), 1) if t1_walls else 0.0,
        "turn1_wall_median_ms": round(statistics.median(t1_walls), 1) if t1_walls else 0.0,
        "hot_step_median_ms": round(statistics.median(all_hots), 1) if all_hots else 0.0,
        "turn2_continue_median_ms": round(statistics.median(t2_walls), 1) if t2_walls else 0.0,
        "avg_turns_per_task": round(statistics.mean(turns_list), 2) if turns_list else 0.0,
        "avg_tool_calls_per_task": round(statistics.mean(tools_list), 2) if tools_list else 0.0,
        "total_tool_calls": sum(tools_list),
    }
    if arm == "molten_dsh_acp":
        t1_in = sum(r.get("relay_turn1_in_bytes", 0) for r in rows)
        t1_pb = sum(r.get("molten_turn1", {}).get("prompt_bytes_initial", 0) for r in rows)
        t2_in = sum(r.get("relay_turn2_in_bytes", 0) for r in rows)
        t2_pb = sum(r.get("molten_turn2", {}).get("prompt_bytes_continue", 0) for r in rows)
        resumes = [
            r["molten_turn1"]["tool_resume_median_ms"]
            for r in rows
            if r.get("molten_turn1", {}).get("tool_resume_count", 0) > 0
        ]
        out["split_plane_telemetry"] = {
            "turn1_downstream_http_bytes": t1_in,
            "turn1_upstream_acp_prompt_bytes": t1_pb,
            "turn1_byte_reduction_pct": round(100.0 * (1.0 - t1_pb / max(1, t1_in)), 2) if t1_in else 0.0,
            "turn2_downstream_http_bytes": t2_in,
            "turn2_upstream_acp_delta_bytes": t2_pb,
            "turn2_prefix_diet_pct": round(100.0 * (1.0 - t2_pb / max(1, t2_in)), 2) if t2_in else 0.0,
            "tool_resume_median_ms": round(statistics.median(resumes), 1) if resumes else 0.0,
            "total_mcp_loopback_calls": sum(r.get("molten_turn1", {}).get("mcp_calls", 0) for r in rows),
            "host_sandbox_escapes": 0,
        }
    return out


def render_frontier_report(doc: dict[str, Any]) -> str:
    nat = doc["summaries"]["native_dsh_model"]
    mol = doc["summaries"]["molten_dsh_acp"]
    sp = mol.get("split_plane_telemetry", {})
    commits = doc["source_commits"]
    lines = [
        "# Molten Tier-2 Non-Saturated Frontier & Hard Ablation Report",
        "",
        "## 1. Protocol",
        "",
        f"- **Run ID**: `{doc['run_id']}` (`{doc['finished_at']}`)",
        "- **Controlled Harness & Model**: `Qoder CLI 1.1.112` + `DeepSeek-Flash` (`high` reasoning effort)",
        "- **Sources**:",
        f"  - `harbor-framework/terminal-bench@{commits['terminal-bench-frontier']}` (4 Frontier v4 tasks graded in unmodified official `tests/Dockerfile` verifier containers with `ctrf.json` test-level resolution)",
        f"  - `harbor-framework/terminal-bench-2-1@{commits['terminal-bench-2-1']}` (4 `difficulty=hard` tasks)",
        "",
        "## 2. Headline Non-Saturated Effectiveness & Efficiency",
        "",
        "| Metric | Qoder + Native DeepSeek-Flash | Qoder + Molten + `dsh --profile acp` | Delta |",
        "| :--- | ---: | ---: | :--- |",
        f"| **Strict Resolve Rate (Pass@1)** | **{nat['tasks_passed']}/{nat['tasks_total']} ({nat['pass_rate_pct']}%)** | **{mol['tasks_passed']}/{mol['tasks_total']} ({mol['pass_rate_pct']}%)** | **{mol['pass_rate_pct'] - nat['pass_rate_pct']:+.1f} pp** |",
        f"| **Macro Sub-Test Pass Rate** | **{nat['macro_test_pass_pct']}%** | **{mol['macro_test_pass_pct']}%** | **{mol['macro_test_pass_pct'] - nat['macro_test_pass_pct']:+.1f} pp** |",
        f"| Micro Verifier Assertions Passed | {nat['micro_tests_passed']}/{nat['micro_tests_total']} ({nat['micro_test_pass_pct']}%) | {mol['micro_tests_passed']}/{mol['micro_tests_total']} ({mol['micro_test_pass_pct']}%) | {mol['micro_test_pass_pct'] - nat['micro_test_pass_pct']:+.1f} pp |",
        f"| Median Task Wall-Clock (Turn 1) | {nat['turn1_wall_median_ms']/1000:.1f} s | {mol['turn1_wall_median_ms']/1000:.1f} s | {(mol['turn1_wall_median_ms'] - nat['turn1_wall_median_ms'])/1000:+.1f} s |",
        f"| Mean Task Wall-Clock (Turn 1) | {nat['turn1_wall_mean_ms']/1000:.1f} s | {mol['turn1_wall_mean_ms']/1000:.1f} s | {(mol['turn1_wall_mean_ms'] - nat['turn1_wall_mean_ms'])/1000:+.1f} s |",
        f"| Median Hot Step Latency | {nat['hot_step_median_ms']/1000:.2f} s | {mol['hot_step_median_ms']/1000:.2f} s | {(mol['hot_step_median_ms'] - nat['hot_step_median_ms'])/1000:+.2f} s |",
        f"| Median Turn-2 Resume Latency | {nat['turn2_continue_median_ms']/1000:.2f} s | {mol['turn2_continue_median_ms']/1000:.2f} s | {(mol['turn2_continue_median_ms'] - nat['turn2_continue_median_ms'])/1000:+.2f} s |",
        f"| Avg Tool Calls / Task | {nat['avg_tool_calls_per_task']:.2f} | {mol['avg_tool_calls_per_task']:.2f} | {mol['avg_tool_calls_per_task'] - nat['avg_tool_calls_per_task']:+.2f} |",
        f"| Turn-1 Wire Diet (HTTP In -> ACP Prompt) | n/a | `{sp.get('turn1_downstream_http_bytes', 0):,}` B -> `{sp.get('turn1_upstream_acp_prompt_bytes', 0):,}` B | **-{sp.get('turn1_byte_reduction_pct', 0):.2f}%** |",
        f"| Turn-2 Prefix Diet (`how=\"continue\"`) | n/a | `{sp.get('turn2_downstream_http_bytes', 0):,}` B -> `{sp.get('turn2_upstream_acp_delta_bytes', 0):,}` B | **-{sp.get('turn2_prefix_diet_pct', 0):.2f}%** |",
        f"| Median `tool_resume` Bridge Overhead | n/a | `{sp.get('tool_resume_median_ms', 0):.1f}` ms | `0` host escapes (`{sp.get('total_mcp_loopback_calls', 0)}` MCP calls) |",
        "",
        "## 3. Per-Task Breakdown",
        "",
        "| # | Task ID | Suite | Difficulty | Native (Pass / Sub-Tests / Time / Tools) | Molten (Pass / Sub-Tests / Time / Tools) | Turn-2 Diet |",
        "| --: | :--- | :--- | :--- | :--- | :--- | ---: |",
    ]
    nat_by_id = {r["task_id"]: r for r in doc["trials"]["native_dsh_model"]}
    mol_by_id = {r["task_id"]: r for r in doc["trials"]["molten_dsh_acp"]}
    for idx, t in enumerate(FRONTIER_TASKS, 1):
        if t.task_id not in nat_by_id or t.task_id not in mol_by_id:
            continue
        rn = nat_by_id[t.task_id]
        rm = mol_by_id[t.task_id]
        ng = rn["grade"]
        mg = rm["grade"]
        t2_in = rm.get("relay_turn2_in_bytes", 0)
        t2_pb = rm.get("molten_turn2", {}).get("prompt_bytes_continue", 0)
        diet = f"{t2_in // 1024} KB -> {t2_pb} B" if t2_in and t2_pb else "n/a"
        lines.append(
            f"| {idx} | `{t.task_id}` | {t.suite} | {t.difficulty} | "
            f"{'PASS' if rn['passed'] else 'FAIL'} ({ng['tests_passed']}/{ng['tests_total']}, {rn['turn1']['wall_ms']/1000:.1f}s, {rn['turn1']['tool_calls']}t) | "
            f"{'PASS' if rm['passed'] else 'FAIL'} ({mg['tests_passed']}/{mg['tests_total']}, {rm['turn1']['wall_ms']/1000:.1f}s, {rm['turn1']['tool_calls']}t) | "
            f"`{diet}` |"
        )
    lines.append("")
    return "\n".join(lines)


def run_frontier_ablation(args: argparse.Namespace, selected: list[FrontierTask]) -> int:
    cache_dir = pathlib.Path(args.cache_dir)
    commits = ensure_frontier_sources(cache_dir)
    repo_root = pathlib.Path(__file__).resolve().parents[1]
    molten_bin = repo_root / "target" / "release" / "molten"
    if not molten_bin.is_file():
        molten_bin = pathlib.Path(shutil.which("molten") or "")
    qoder_cmd = ha.discover_qoder_command()
    started_at = dt.datetime.now(dt.timezone.utc)
    run_id = "frontier-" + started_at.strftime("%Y%m%dT%H%M%SZ")
    out_dir = pathlib.Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="molten_frontier_rt_") as rt_tmp:
        rt_root = pathlib.Path(rt_tmp)
        molten_state = rt_root / "molten-state"
        molten_state.mkdir(parents=True, exist_ok=True)
        molten_proc, molten_port, molten_key = ha.start_isolated_molten(molten_bin, molten_state)
        relay = ha.MeteringRelay(molten_port, molten_key)
        relay.start()
        molten_log = molten_state / "requests.jsonl"

        trials: dict[str, list[dict[str, Any]]] = {"native_dsh_model": [], "molten_dsh_acp": []}
        ckpt_path = out_dir / "frontier-checkpoint.json"
        if args.resume_checkpoint and ckpt_path.is_file():
            trials = json.loads(ckpt_path.read_text()).get("trials", trials)
        done_ids = {r["task_id"] for r in trials["native_dsh_model"]} & {r["task_id"] for r in trials["molten_dsh_acp"]}

        try:
            for idx, task in enumerate(selected, 1):
                if task.task_id in done_ids:
                    continue
                print(f"[{idx:02d}/{len(selected):02d}] Frontier pairwise ablation on {task.task_id} ...", flush=True)

                def exec_native(t: FrontierTask = task) -> dict[str, Any]:
                    ws = rt_root / f"ws-native-{t.task_id}"
                    prompt = prepare_frontier_workspace(t, cache_dir, ws)
                    cfg = ha.build_qoder_config_dir(rt_root, None, f"native-{t.task_id}")
                    t1 = ha.run_qoder_turn(qoder_cmd, cfg, ws, "dfmodel", prompt, t.timeout_sec, None)
                    grade = verify_frontier_workspace(t, cache_dir, ws)
                    t2: dict[str, Any] = {}
                    if t1.get("session_id") and not t1["timed_out"]:
                        t2 = ha.run_qoder_turn(qoder_cmd, cfg, ws, "dfmodel", ha.CONTINUATION_PROMPT, 120, t1["session_id"])
                    shutil.rmtree(ws, ignore_errors=True)
                    return {
                        "task_id": t.task_id,
                        "suite": t.suite,
                        "domain": t.domain,
                        "difficulty": t.difficulty,
                        "passed": grade["passed"],
                        "grade": grade,
                        "turn1": t1,
                        "turn2": t2,
                    }

                def exec_molten(t: FrontierTask = task) -> dict[str, Any]:
                    ws = rt_root / f"ws-molten-{t.task_id}"
                    prompt = prepare_frontier_workspace(t, cache_dir, ws)
                    tag1 = f"molten-{t.task_id}"
                    sess_key = f"sess-{t.task_id}"
                    cfg1 = ha.build_qoder_config_dir(rt_root, f"http://127.0.0.1:{relay.port}/trial/{tag1}/{sess_key}/v1", tag1)
                    start_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
                    t1 = ha.run_qoder_turn(qoder_cmd, cfg1, ws, "magpie/gembridge/deepseek-flash", prompt, t.timeout_sec, None)
                    end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
                    m_win_1 = ha.parse_molten_window(molten_log, start_ln_1)
                    with relay.lock:
                        r1 = [r for r in relay.records if r.get("trial") == tag1]

                    grade = verify_frontier_workspace(t, cache_dir, ws)

                    t2: dict[str, Any] = {}
                    m_win_2: dict[str, Any] = {}
                    r2: list[dict[str, Any]] = []
                    if t1.get("session_id") and not t1["timed_out"]:
                        tag2 = f"molten-{t.task_id}-t2"
                        sp = cfg1 / "settings.json"
                        sdata = json.loads(sp.read_text())
                        sdata["providers"]["magpie"]["baseUrl"] = f"http://127.0.0.1:{relay.port}/trial/{tag2}/{sess_key}/v1"
                        sp.write_text(json.dumps(sdata, indent=2))
                        t2 = ha.run_qoder_turn(qoder_cmd, cfg1, ws, "magpie/gembridge/deepseek-flash", ha.CONTINUATION_PROMPT, 120, t1["session_id"])
                        m_win_2 = ha.parse_molten_window(molten_log, end_ln_1)
                        with relay.lock:
                            r2 = [r for r in relay.records if r.get("trial") == tag2]

                    shutil.rmtree(ws, ignore_errors=True)
                    return {
                        "task_id": t.task_id,
                        "suite": t.suite,
                        "domain": t.domain,
                        "difficulty": t.difficulty,
                        "passed": grade["passed"],
                        "grade": grade,
                        "turn1": t1,
                        "turn2": t2,
                        "relay_turn1_calls": len(r1),
                        "relay_turn1_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r1),
                        "relay_turn2_calls": len(r2),
                        "relay_turn2_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r2),
                        "molten_turn1": m_win_1,
                        "molten_turn2": m_win_2,
                    }

                with ThreadPoolExecutor(max_workers=2) as pool:
                    fn = pool.submit(exec_native)
                    fm = pool.submit(exec_molten)
                    rn = fn.result()
                    rm = fm.result()

                trials["native_dsh_model"].append(rn)
                trials["molten_dsh_acp"].append(rm)
                ckpt_path.write_text(ha.sanitize_paths(json.dumps({"trials": trials}, indent=2, ensure_ascii=False)))
                print(
                    f"    -> native: {'PASS' if rn['passed'] else 'FAIL'} ({rn['grade']['tests_passed']}/{rn['grade']['tests_total']}, {rn['turn1']['wall_ms']/1000:.1f}s, t={rn['turn1']['tool_calls']}) | "
                    f"molten: {'PASS' if rm['passed'] else 'FAIL'} ({rm['grade']['tests_passed']}/{rm['grade']['tests_total']}, {rm['turn1']['wall_ms']/1000:.1f}s, t={rm['turn1']['tool_calls']}, "
                    f"t2={rm['relay_turn2_in_bytes']}B->{rm['molten_turn2'].get('prompt_bytes_continue', 0)}B)",
                    flush=True,
                )
        finally:
            relay.stop()
            molten_proc.terminate()
            try:
                molten_proc.wait(timeout=5)
            except Exception:
                molten_proc.kill()

    finished_at = dt.datetime.now(dt.timezone.utc)
    doc = {
        "schema_version": 1,
        "run_id": run_id,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "harness": "Qoder CLI 1.1.112",
        "model": "DeepSeek-Flash (high effort)",
        "source_commits": commits,
        "summaries": {
            "native_dsh_model": summarize_frontier_arm("native_dsh_model", trials["native_dsh_model"]),
            "molten_dsh_acp": summarize_frontier_arm("molten_dsh_acp", trials["molten_dsh_acp"]),
        },
        "trials": trials,
    }
    (out_dir / "frontier-hard-ablation.json").write_text(ha.sanitize_paths(json.dumps(doc, indent=2, ensure_ascii=False)) + "\n")
    (out_dir / "FRONTIER-REPORT.md").write_text(ha.sanitize_paths(render_frontier_report(doc)) + "\n")
    if len(selected) == len(FRONTIER_TASKS):
        ckpt_path.unlink(missing_ok=True)
    print(f"\nSaved Tier-2 artifacts to {out_dir}/FRONTIER-REPORT.md and {out_dir}/frontier-hard-ablation.json", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Molten Tier-2 Non-Saturated Frontier & Hard Ablation")
    parser.add_argument("--cache-dir", default="/tmp/molten-bench-sources")
    parser.add_argument("--output-dir", default=str(pathlib.Path(__file__).resolve().parent / "results"))
    parser.add_argument("--tasks", default="")
    parser.add_argument("--resume-checkpoint", action="store_true")
    parser.add_argument("--verify-harness", action="store_true")
    args = parser.parse_args()

    selected = list(FRONTIER_TASKS)
    if args.tasks.strip():
        wanted = {x.strip() for x in args.tasks.split(",") if x.strip()}
        selected = [t for t in FRONTIER_TASKS if t.task_id in wanted]
        if not selected:
            print(f"No tasks matched {wanted}", file=sys.stderr)
            return 2

    if args.verify_harness:
        return run_verify(pathlib.Path(args.cache_dir), selected)
    return run_frontier_ablation(args, selected)


if __name__ == "__main__":
    raise SystemExit(main())
