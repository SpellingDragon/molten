#!/usr/bin/env python3
"""Same-harness identity-control arms for the SWE-bench Verified benchmark.

Adds two zero-swap control arms to isolate pure `molten` control-plane overhead/benefits
from cross-harness differences:

  5. dsh_molten_dsh     : dsh --profile headless -> MeteringRelay -> molten -> dsh --profile acp
  6. qoder_molten_qoder : Qoder CLI -> MeteringRelay -> molten -> qodercli (--tools "")

Writes to a separate `identity_checkpoint.json` (zero conflict with the 4-arm runner)
and merges with `checkpoint.json` via `--merge-report` into a 6-arm report.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

BENCH_DIR = pathlib.Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import harness_ablation as ha
import six_dim_benchmark as sdb
import swebench_benchmark as swb

IDENTITY_ARMS: tuple[str, ...] = ("dsh_molten_dsh", "qoder_molten_qoder")
ALL_ARMS_6: tuple[str, ...] = tuple(swb.ALL_ARMS) + IDENTITY_ARMS
ARM_LABELS_6: dict[str, str] = {
    **swb.ARM_LABELS,
    "dsh_molten_dsh": "dsh -> molten -> dsh",
    "qoder_molten_qoder": "Qoder -> molten -> Qoder",
}
MOLTEN_ARMS_6: set[str] = {"qoder_molten_dsh", "dsh_molten_qoder", "dsh_molten_dsh", "qoder_molten_qoder"}

PAIRWISE_6: list[tuple[str, str]] = [
    ("dsh_molten_dsh", "dsh_single"),
    ("qoder_molten_qoder", "qoder_native"),
    ("qoder_molten_dsh", "qoder_native"),
    ("qoder_molten_dsh", "dsh_molten_dsh"),
    ("dsh_molten_qoder", "qoder_molten_qoder"),
    ("qoder_molten_dsh", "dsh_single"),
    ("dsh_molten_qoder", "dsh_single"),
    ("dsh_molten_qoder", "qoder_native"),
    ("qoder_native", "dsh_single"),
]


def _write_dsh_molten_patch(patch_p: pathlib.Path, relay_port: int, tag: str, sess_key: str, model_id: str) -> None:
    patch_p.write_text(
        "- id: tool-web\n"
        "  disabled: true\n"
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      molten-dsh:\n"
        "        apiKeyEnv: MOLTEN_DSH_API_KEY\n"
        "        api: openai-completions\n"
        f'        baseURL: "http://127.0.0.1:{relay_port}/trial/{tag}/{sess_key}/v1"\n'
        "        models:\n"
        f'          - id: "{model_id}"\n'
        f"            name: {model_id}\n"
        "            contextWindow: 1048576\n"
        "            maxTokens: 256000\n"
        "            input:\n"
        "              - text\n"
        "              - image\n"
        "- id: agent-default-model\n"
        "  config:\n"
        '    provider: "molten-dsh"\n'
        f'    model: "{model_id}"\n'
    )


def _write_qoder_upstream_wrapper(
    wrapper: pathlib.Path,
    qoder_cmd: list[str],
    qcfg: pathlib.Path,
    q_err_log: pathlib.Path,
    logical_model: str,
    target_model_arg: str,
    upstream_ws_dir: pathlib.Path | None = None,
) -> None:
    cwd_arg = f", cwd={str(upstream_ws_dir)!r}" if upstream_ws_dir is not None else ""
    wrapper.write_text(
        "#!/usr/bin/env python3\n"
        "import os, subprocess, sys\n"
        "for k in list(os.environ.keys()):\n"
        "    if k.startswith('QODER') or k.startswith('__QODER'):\n"
        "        os.environ.pop(k, None)\n"
        "os.environ['QODER_FEATURE_WORKFLOWS_DISABLE'] = '1'\n"
        "os.environ['ELECTRON_RUN_AS_NODE'] = '1'\n"
        "args = []\n"
        "it = iter(sys.argv[1:])\n"
        "for a in it:\n"
        "    if a == '--verbose':\n"
        "        continue\n"
        "    if a in ('--model', '-m'):\n"
        "        val = next(it, '')\n"
        f"        args.extend(['--model', {target_model_arg!r} if val == {logical_model!r} else val])\n"
        "    else:\n"
        "        args.append(a)\n"
        f"cmd = [{qoder_cmd[0]!r}, {qoder_cmd[1]!r}, '--config-dir', {str(qcfg)!r}, "
        "'--setting-sources', 'user', '--reasoning-effort', 'high', "
        "'--disallowed-tools', 'WebSearch,WebFetch,ImageSearch'] + args\n"
        f"errf = open({str(q_err_log)!r}, 'ab')\n"
        f"p = subprocess.Popen(cmd{cwd_arg}, stdin=sys.stdin, stdout=sys.stdout, stderr=errf)\n"
        "rc = p.wait()\n"
        "errf.close()\n"
        "sys.exit(rc)\n"
    )
    wrapper.chmod(0o755)


def run_arm_dsh_molten_dsh(
    task: sdb.UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    molten_bin: pathlib.Path,
    dsh_rt: dict[str, Any],
    do_turn2: bool = True,
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"dmd_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    state_dir = td / f"mstate{uid}"
    (state_dir / "workspace").mkdir(parents=True, exist_ok=True)

    mproc, mport, mkey = ha.start_isolated_molten(molten_bin, state_dir, dsh_home_override=dsh_rt["home"])
    relay = ha.MeteringRelay(mport, mkey)
    relay.start()
    molten_log = state_dir / "requests.jsonl"
    dsh_home = pathlib.Path(dsh_rt["home"])
    try:
        ws = td / f"ws{uid}"
        prompt = sdb.prepare_unified_workspace(task, cache_dir, ws)
        sess_key = f"dmd-{uid}"
        tag1 = f"dmd-{uid}-t1"
        patch_p = td / "dsh-dmd.patch.yml"
        _write_dsh_molten_patch(patch_p, relay.port, tag1, sess_key, "deepseek-flash")

        t1 = sdb.run_dsh_headless_turn(
            dsh_rt, ws, patch_p, prompt, task.timeout_sec, None, extra_env={"MOLTEN_DSH_API_KEY": mkey}
        )
        t1.pop("_step_calls", None)
        end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
        m_win_1 = ha.parse_molten_window(molten_log, 0)
        with relay.lock:
            r1 = [r for r in relay.records if r.get("trial") == tag1]

        time.sleep(0.2)
        dsh_calls_1 = sdb.parse_dsh_session_calls(dsh_home, f"mstate{uid}")
        u1 = sdb.build_usage_summary("dsh_session_zstd", dsh_calls_1)

        grade = sdb.verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        m_win_2: dict[str, Any] = {}
        r2: list[dict[str, Any]] = []
        u2 = sdb.build_usage_summary("dsh_session_zstd", [])
        if do_turn2 and t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            tag2 = f"dmd-{uid}-t2"
            _write_dsh_molten_patch(patch_p, relay.port, tag2, sess_key, "deepseek-flash")
            t2 = sdb.run_dsh_headless_turn(
                dsh_rt, ws, patch_p, ha.CONTINUATION_PROMPT, 120, t1["session_id"], extra_env={"MOLTEN_DSH_API_KEY": mkey}
            )
            t2.pop("_step_calls", None)
            m_win_2 = ha.parse_molten_window(molten_log, end_ln_1)
            with relay.lock:
                r2 = [r for r in relay.records if r.get("trial") == tag2]
            time.sleep(0.2)
            dsh_calls_all = sdb.parse_dsh_session_calls(dsh_home, f"mstate{uid}")
            u2 = sdb.build_usage_summary("dsh_session_zstd", dsh_calls_all[len(dsh_calls_1) :])

        return {
            "task_id": task.task_id,
            "tier": task.tier,
            "suite": task.suite,
            "category": task.category,
            "language": task.language,
            "arm": "dsh_molten_dsh",
            "passed": grade["passed"],
            "grade": grade,
            "turn1": t1,
            "turn2": t2,
            "upstream_usage_turn1": u1,
            "upstream_usage_turn2": u2,
            "relay_turn1_calls": len(r1),
            "relay_turn1_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r1),
            "relay_turn2_calls": len(r2),
            "relay_turn2_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r2),
            "molten_turn1": m_win_1,
            "molten_turn2": m_win_2,
        }
    finally:
        relay.stop()
        mproc.terminate()
        try:
            mproc.wait(timeout=5)
        except Exception:
            mproc.kill()
        shutil.rmtree(td, ignore_errors=True)


def run_arm_qoder_molten_qoder(
    task: sdb.UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    qoder_cmd: list[str],
    molten_bin: pathlib.Path,
    qmodel: dict[str, Any],
    do_turn2: bool = True,
    fixture: sdb.QoderUpstreamFixture | None = None,
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"qmq_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    logical_model = "deepseek-flash"

    own_fixture = fixture is None
    active_fix = fixture or sdb.QoderUpstreamFixture(work_root / "qoder-fixed-homes-swe", "qmq-up", qmodel)
    mproc: subprocess.Popen[str] | None = None
    relay: ha.MeteringRelay | None = None
    try:
        qcfg_up = active_fix.cfg_dir
        proxy = active_fix.proxy
        state_dir = td / "molten-state"
        (state_dir / "workspace").mkdir(parents=True, exist_ok=True)
        q_err_log = td / "qoder_upstream_stderr.log"
        wrapper = td / "qoder-upstream.py"
        _write_qoder_upstream_wrapper(
            wrapper,
            qoder_cmd,
            qcfg_up,
            q_err_log,
            logical_model,
            qmodel["qoder_model_arg"],
            upstream_ws_dir=active_fix.upstream_ws_dir,
        )

        mport = ha.pick_free_port()
        mkey = f"qmq_bench_key_{uid}"
        (state_dir / "config.toml").write_text(
            f'host = "127.0.0.1"\n'
            f"port = {mport}\n"
            f'key = "{mkey}"\n'
            f'upstream = "claude-code"\n\n'
            f"[claude_code]\n"
            f'bin = "{wrapper}"\n'
            f'permission_mode = "bypass_permissions"\n'
            f"disable_native_tools = true\n"
            f"strict_mcp = true\n"
            f'ephemeral_model = "{logical_model}"\n'
            f'models = ["{logical_model}"]\n'
        )
        mproc = subprocess.Popen(
            [str(molten_bin), "serve", "--dir", str(state_dir)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        ready = False
        for _ in range(80):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{mport}/health", timeout=1) as r:
                    if r.status == 200:
                        ready = True
                        break
            except Exception:
                time.sleep(0.1)
        if not ready:
            raise RuntimeError("isolated molten serve (qoder->qoder) failed health check")

        relay = ha.MeteringRelay(mport, mkey)
        relay.start()
        molten_log = state_dir / "requests.jsonl"

        ws = td / "ws"
        prompt = sdb.prepare_unified_workspace(task, cache_dir, ws)
        tag1 = f"qmq-{uid}-t1"
        sess_key = f"qmq-{uid}"
        qcfg_dn = sdb.build_qoder_bench_config(
            td / "qcfg_dn",
            f"qmq_dn_{uid}",
            magpie_relay_url=f"http://127.0.0.1:{relay.port}/trial/{tag1}/{sess_key}/v1",
        )
        s_path_dn = qcfg_dn / "settings.json"
        sd_dn = json.loads(s_path_dn.read_text())
        for entry in (sd_dn.get("providers", {}).get("magpie", {}).get("models") or []):
            if isinstance(entry, dict) and entry.get("model") == "gembridge/deepseek-flash":
                entry["model"] = logical_model
        s_path_dn.write_text(json.dumps(sd_dn, indent=2))
        disallowed = ["--disallowed-tools", "WebSearch,WebFetch,ImageSearch"]
        with active_fix.lock:
            i0 = proxy.count()
            t1 = ha.run_qoder_turn(
                qoder_cmd, qcfg_dn, ws, f"magpie/{logical_model}", prompt, task.timeout_sec, None, extra_args=disallowed
            )
            i1 = proxy.count()
            u1 = proxy.summarize(i0, i1)
        end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
        m_win_1 = ha.parse_molten_window(molten_log, 0)
        with relay.lock:
            r1 = [r for r in relay.records if r.get("trial") == tag1]

        grade = sdb.verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        m_win_2: dict[str, Any] = {}
        r2: list[dict[str, Any]] = []
        u2 = sdb.build_usage_summary("deepseek_http_proxy", [])
        if do_turn2 and t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            tag2 = f"qmq-{uid}-t2"
            s_path = qcfg_dn / "settings.json"
            sdata = json.loads(s_path.read_text())
            sdata["providers"]["magpie"]["baseUrl"] = f"http://127.0.0.1:{relay.port}/trial/{tag2}/{sess_key}/v1"
            s_path.write_text(json.dumps(sdata, indent=2))
            with active_fix.lock:
                i2_0 = proxy.count()
                t2 = ha.run_qoder_turn(
                    qoder_cmd,
                    qcfg_dn,
                    ws,
                    f"magpie/{logical_model}",
                    ha.CONTINUATION_PROMPT,
                    120,
                    t1["session_id"],
                    extra_args=disallowed,
                )
                i2_1 = proxy.count()
                u2 = proxy.summarize(i2_0, i2_1)
            m_win_2 = ha.parse_molten_window(molten_log, end_ln_1)
            with relay.lock:
                r2 = [r for r in relay.records if r.get("trial") == tag2]

        return {
            "task_id": task.task_id,
            "tier": task.tier,
            "suite": task.suite,
            "category": task.category,
            "language": task.language,
            "arm": "qoder_molten_qoder",
            "passed": grade["passed"],
            "grade": grade,
            "turn1": t1,
            "turn2": t2,
            "upstream_usage_turn1": u1,
            "upstream_usage_turn2": u2,
            "relay_turn1_calls": len(r1),
            "relay_turn1_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r1),
            "relay_turn2_calls": len(r2),
            "relay_turn2_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r2),
            "molten_turn1": m_win_1,
            "molten_turn2": m_win_2,
        }
    finally:
        if relay is not None:
            relay.stop()
        if mproc is not None:
            mproc.terminate()
            try:
                mproc.wait(timeout=5)
            except Exception:
                mproc.kill()
        if own_fixture:
            active_fix.stop()
        shutil.rmtree(td, ignore_errors=True)


def audit_host_escapes_6(trials: dict[str, list[dict[str, Any]]], arm: str) -> dict[str, Any]:
    if arm not in MOLTEN_ARMS_6:
        return {"audited_trials": 0, "unaudited_trials": 0, "escapes": None, "escape_tools": []}
    is_dsh_up = arm in ("qoder_molten_dsh", "dsh_molten_dsh")
    allowed_qoder_tools = {"mcp_list", "mcp_get", "mcp_call"}
    audited = 0
    unaudited = 0
    escape_tools: set[str] = set()
    for r in trials.get(arm, []):
        u1 = r.get("upstream_usage_turn1") or {}
        u2 = r.get("upstream_usage_turn2") or {}
        tools = sorted(set((u1.get("all_tool_names") or []) + (u2.get("all_tool_names") or [])))
        if int(u1.get("calls") or 0) <= 0:
            unaudited += 1
            continue
        audited += 1
        for tn in tools:
            if is_dsh_up:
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


def summarize_row_6(arm: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    base_arm = "qoder_molten_dsh" if arm in MOLTEN_ARMS_6 else arm
    out = sdb.summarize_rows(base_arm, rows)
    out["arm"] = arm
    if arm not in MOLTEN_ARMS_6:
        out.pop("control_plane", None)
    return out


def compute_pairwise_6(trials: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for arm_a, arm_b in PAIRWISE_6:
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
        cost_a: list[float] = []
        cost_b: list[float] = []
        eff002_a: list[float] = []
        eff002_b: list[float] = []
        a_faster = 0
        a_cheaper = 0
        for tid in common:
            ra, rb = ma[tid], mb[tid]
            sdb.enrich_trial_usage_costs(ra)
            sdb.enrich_trial_usage_costs(rb)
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
            ca = float((ra.get("upstream_usage_turn1") or {}).get("cost_usd_peak") or 0.0)
            cb = float((rb.get("upstream_usage_turn1") or {}).get("cost_usd_peak") or 0.0)
            ea = float((ra.get("upstream_usage_turn1") or {}).get("effective_in_0_02x") or 0.0)
            eb = float((rb.get("upstream_usage_turn1") or {}).get("effective_in_0_02x") or 0.0)
            cost_a.append(ca)
            cost_b.append(cb)
            eff002_a.append(ea)
            eff002_b.append(eb)
            if ca < cb:
                a_cheaper += 1

        delta = (only_a - only_b) / n
        ci_lo, ci_hi = swb.paired_bootstrap_ci(pass_diffs)
        p_mcn = swb.exact_mcnemar_p(only_a, only_b)
        p_e2e = swb.wilcoxon_p(e2e_a, e2e_b)
        p_cost = swb.wilcoxon_p(cost_a, cost_b)
        p_eff002 = swb.wilcoxon_p(eff002_a, eff002_b)
        sum_ca, sum_cb = sum(cost_a), sum(cost_b)
        cost_pct = ((sum_ca / sum_cb) - 1.0) * 100.0 if sum_cb > 0 else 0.0
        med_ca = statistics.median(cost_a) if cost_a else 0.0
        med_cb = statistics.median(cost_b) if cost_b else 0.0
        med_cost_pct = ((med_ca / med_cb) - 1.0) * 100.0 if med_cb > 0 else 0.0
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
                "median_cost_delta_pct": round(med_cost_pct, 2),
                "cost_wilcoxon_p": round(p_cost, 6),
                "eff_in_002_delta_pct": round(eff002_pct, 2),
                "eff_in_002_wilcoxon_p": round(p_eff002, 6),
            }
        )
    return out


def render_6arm_report(doc: dict[str, Any]) -> str:
    arms = doc["arms"]
    sums = doc["summaries"]
    llm_steps = doc["real_llm_steps"]
    pw = doc["pairwise_stats"]
    n_tasks = len(doc["instance_ids"])
    mcfg = doc["model_config"]
    audits = doc["audits"]
    web_aud, sov_aud, ali_aud, unt_aud = audits["web"], audits["sovereignty"], audits["alignment"], audits["untracked"]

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

    lines = [
        f"# Molten Official SWE-bench Verified 6-Arm Ablation & Crossover Report (N = {n_tasks} Tasks)",
        "",
        "## 1. Benchmark Protocol & Statistical Design",
        "",
        "- **Official Benchmark**: `SWE-bench/SWE-bench_Verified` (unmodified official `swebench.harness.run_evaluation`; `arm64` preferred with `x86_64` fallback where `arm64` is unpublished).",
        f"- **Image Arch Split**: `{doc['image_arch_breakdown']}` (all arms share the exact same image per task).",
        f"- **Harness Configuration**: `{doc['harness_isolation']}` (daily `~/.qoder` and desktop `DSH_HOME` preserved; `WebSearch`/`WebFetch`/`ImageSearch`/`tool-web` disabled on all arms).",
        f"- **Sampling Protocol**: Deterministic `seed=42` `(repo, difficulty)` stratified indices `[{doc['slice']['start']}:{doc['slice']['end']}]` of {doc['slice']['total_dataset']}.",
        f"- **Aligned Base Model**: `{mcfg['model']}` (`reasoning_effort = high`, `max_tokens = {mcfg['max_tokens']}`, `context_window = {mcfg['context_window']}`).",
        f"- **Molten Binary**: commit `{doc['molten_commit']}` (sha256 `{doc['molten_binary_sha256'][:12]}`).",
        f"- **Dataset Slice Composition**: repos `{doc['repo_breakdown']}`; difficulties `{doc['difficulty_breakdown']}`.",
        "",
        "## 2. Six-Dimensional Summary (4 Crossover Arms + 2 Same-Harness Identity Controls)",
        "",
        "| Dimension | Metric | " + " | ".join(f"`{ARM_LABELS_6[a]}`" for a in arms) + " |",
        "| :--- | :--- | " + " | ".join(":---:" for _ in arms) + " |",
    ]

    def row(dim: str, label: str, vals: list[str]) -> None:
        lines.append(f"| {dim} | {label} | " + " | ".join(vals) + " |")

    pass_cells = []
    for a in arms:
        k, n = g(a, "tasks_passed"), g(a, "tasks_total")
        lo, hi = swb.wilson_ci(k, n)
        pass_cells.append(f"**{k}/{n} ({g(a, 'pass_rate_pct')}%)** `[{lo*100:.1f}%, {hi*100:.1f}%]`")
    row("**1. Accuracy**", "Resolved Pass@1 (95% Wilson CI)", pass_cells)
    row("", "TO / Non-TO Err / Empty / Untracked `.py`", [
        f"{g(a, 'timeouts')} / {non_to_errs(a)} / {sum(1 for r in doc['trials'][a] if r['grade'].get('empty_patch'))} / {unt_aud[a]['py_trials']}"
        for a in arms
    ])
    row("", "Macro F2P+P2P Test Rate", [f"{g(a, 'macro_test_pass_pct')}%" for a in arms])
    row("**2. Latency**", "E2E Wall (Med / Mean)", [
        f"{g(a, 'e2e_wall_median_ms')/1000:.1f}s / {g(a, 'e2e_wall_mean_ms')/1000:.1f}s" for a in arms
    ])
    row("", "Real LLM Step Med (`>=500ms`)", [
        f"{llm_steps[a]['real_llm_step_median_ms']/1000:.2f}s (API={llm_steps[a]['upstream_api_calls']}, fast_ev={llm_steps[a]['sub_500ms_non_llm_events']})"
        for a in arms
    ])
    row("", "Cold First Event / Turn-2 Med", [
        f"{g(a, 'cold_first_event_median_ms')/1000:.2f}s / {g(a, 'turn2_wall_median_ms')/1000:.2f}s" for a in arms
    ])
    row("**3. Trajectory**", "Mean Steps / Tools (Err %)", [
        f"{g(a, 'steps_mean')} / {g(a, 'tool_calls_mean')} ({g(a, 'tool_error_rate_pct')}%)" for a in arms
    ])
    row("**4. Real API Tokens**", "Initial `ctx0` Med (`tools_def`)", [
        f"{gu(a, 'upstream_turn1', 'ctx0_median'):,} ({ali_aud[a]['tools_def_median']})" for a in arms
    ])
    row("", "Turn-1 Uncached / Cache Hit %", [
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
    row("", "API Err / Len Trunc / Ephemeral", [
        f"{gu(a, 'upstream_turn1', 'error_calls')} / {gu(a, 'upstream_turn1', 'length_truncations')} / {ali_aud[a]['ephemeral_calls']}" for a in arms
    ])
    row("", "Turn-2 Uncached / Cache Hit % / Peak Cost (n)", [
        f"{gu(a, 'upstream_turn2', 'uncached_in'):,} / {gu(a, 'upstream_turn2', 'cache_hit_pct')}% / ${gu(a, 'upstream_turn2', 'cost_usd_peak'):.3f} ({gu(a, 'upstream_turn2', 'samples')})"
        for a in arms
    ])
    row("**5. Control Plane**", "MCP Inversions / `tool_resume` Med", [
        "N/A" if a not in MOLTEN_ARMS_6 else f"{gu(a, 'control_plane', 'mcp_calls')} / **{gu(a, 'control_plane', 'tool_resume_median_ms')} ms**"
        for a in arms
    ])
    row("", "Turn-1 Inbound Reduction", [
        "N/A" if a not in MOLTEN_ARMS_6 else f"`{gu(a, 'control_plane', 'turn1_inbound_bytes')/1e6:.2f} MB -> {gu(a, 'control_plane', 'turn1_initial_prompt_bytes')/1e3:.1f} KB` (**-{gu(a, 'control_plane', 'turn1_reduction_pct')}%**)"
        for a in arms
    ])
    row("", "Turn-2 Prefix Diet (n)", [
        "N/A" if a not in MOLTEN_ARMS_6 else f"`{gu(a, 'control_plane', 'turn2_inbound_bytes')/1e6:.2f} MB -> {gu(a, 'control_plane', 'turn2_delta_bytes')/1e3:.1f} KB` (**-{gu(a, 'control_plane', 'turn2_diet_pct')}%**, n={gu(a, 'control_plane', 'turn2_samples')})"
        for a in arms
    ])
    row("**6. Sovereignty**", "Host Escapes (Audited) / Web (Exp)", [
        f"Native bound / {web_aud[a]['invocations']} (exp={web_aud[a]['exposed_trials']})"
        if a not in MOLTEN_ARMS_6
        else f"**{sov_aud[a]['escapes']}** ({sov_aud[a]['audited_trials']}/{g(a, 'tasks_total')}) / {web_aud[a]['invocations']} (exp={web_aud[a]['exposed_trials']})"
        for a in arms
    ])

    lines.extend([
        "",
        "## 3. Pairwise Statistical Tests (Identity Controls Listed First)",
        "",
        "| Pair (A vs B) | N | Discordant (A / B) | Delta Pass@1 (95% Boot CI) | McNemar `p` | Verdict | E2E A Faster (`p`) | Peak USD Cost Delta / Med Delta / A Cheaper (`p`) |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for item in pw:
        la, lb = ARM_LABELS_6[item["arm_a"]], ARM_LABELS_6[item["arm_b"]]
        lines.append(
            f"| `{la}` vs `{lb}` | {item['n']} | {item['only_a']} / {item['only_b']} (both {item['both_pass']}) | "
            f"{item['delta_pass_pct']:+.1f}% `[{item['ci95_lo_pct']:+.1f}%, {item['ci95_hi_pct']:+.1f}%]` | "
            f"{item['mcnemar_p']:.4f} | **{item['accuracy_verdict']}** | "
            f"{item['a_faster_e2e']}/{item['n']} (`{item['e2e_wilcoxon_p']:.2e}`) | "
            f"{item['cost_delta_pct']:+.1f}% / med {item['median_cost_delta_pct']:+.1f}% / {item['a_cheaper_cost']}/{item['n']} (`{item['cost_wilcoxon_p']:.2e}`) |"
        )
    lines.append("")
    return "\n".join(lines) + "\n"


def run_probe(work_root: pathlib.Path, molten_bin: pathlib.Path) -> int:
    qoder_cmd = ha.discover_qoder_command()
    qmodel = sdb.discover_qoder_custom_model("deepseek-flash-bench")
    dsh_rt = sdb.load_dsh_runtime()
    daily_dsh_home = swb.create_daily_no_web_dsh_home(work_root, pathlib.Path(dsh_rt["home"]))
    dsh_rt["home"] = str(daily_dsh_home)

    orig_prepare = sdb.prepare_unified_workspace
    orig_verify = sdb.verify_unified_workspace

    def probe_prepare(task: sdb.UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> str:
        ws_dir.mkdir(parents=True, exist_ok=True)
        (ws_dir / "note.txt").write_text("probe-token-42\n")
        return f"Read `{ws_dir / 'note.txt'}` using your file read tool and reply with the exact text inside."

    def probe_verify(task: sdb.UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> dict[str, Any]:
        return {"passed": True, "tests_passed": 1, "tests_total": 1, "test_rate": 1.0, "empty_patch": False, "untracked_count": 0, "untracked_files": []}

    sdb.prepare_unified_workspace = probe_prepare
    sdb.verify_unified_workspace = probe_verify
    fake_task = sdb.UnifiedTask(task_id="probe_id", tier="probe", suite="probe", category="probe", language="en", timeout_sec=90)
    try:
        r_dmd = run_arm_dsh_molten_dsh(fake_task, work_root, work_root, molten_bin, dsh_rt, do_turn2=False)
        r_qmq = run_arm_qoder_molten_qoder(fake_task, work_root, work_root, qoder_cmd, molten_bin, qmodel, do_turn2=False)
        for name, res in [("dsh_molten_dsh", r_dmd), ("qoder_molten_qoder", r_qmq)]:
            u1 = res["upstream_usage_turn1"]
            m1 = res["molten_turn1"]
            tmap = {name: [res]}
            web = swb.audit_web_tools(tmap, name)
            sov = audit_host_escapes_6(tmap, name)
            print(
                f"PROBE {name}: rc={res['turn1']['exit_code']} tools={res['turn1']['tool_calls']} "
                f"ctx0={u1['ctx0']} tools0={u1['tools_count_initial']} "
                f"models={u1['models_seen']} efforts={u1['reasoning_efforts_seen']} max_tok={u1['max_tokens_seen']} "
                f"mcp_calls={m1.get('mcp_calls')} resume_med={m1.get('tool_resume_median_ms')}ms "
                f"web_inv={web['invocations']} web_exp={web['exposed_trials']} "
                f"escapes={sov['escapes']} escape_tools={sov['escape_tools']} "
                f"all_tools={u1['all_tool_names'][:6]}{'...' if len(u1['all_tool_names']) > 6 else ''}"
            )
            if sov["escapes"] != 0 or web["exposed_trials"] != 0 or web["invocations"] != 0 or res["turn1"]["exit_code"] != 0:
                print(f"PROBE FAILED for {name}: stderr={res['turn1'].get('stderr')}")
                return 1
        print("IDENTITY ARMS PROBE: PASS")
        return 0
    finally:
        sdb.prepare_unified_workspace = orig_prepare
        sdb.verify_unified_workspace = orig_verify
        shutil.rmtree(daily_dsh_home, ignore_errors=True)


def run_merge_report(args: argparse.Namespace) -> int:
    out_dir = pathlib.Path(args.output_dir)
    main_ckpt = json.loads((out_dir / "checkpoint.json").read_text())
    id_ckpt = json.loads((out_dir / "identity_checkpoint.json").read_text())
    dataset_json = pathlib.Path(args.dataset_json)
    ordered_rows = swb.load_stratified_swebench(dataset_json, seed=42)
    selected_rows = ordered_rows[args.start : args.start + args.count]
    trials: dict[str, list[dict[str, Any]]] = {}
    for a in swb.ALL_ARMS:
        trials[a] = list(main_ckpt.get("trials", {}).get(a, []))
    for a in IDENTITY_ARMS:
        trials[a] = list(id_ckpt.get("trials", {}).get(a, []))
    active_arms = [a for a in ALL_ARMS_6 if trials.get(a)]
    done_ids = set.intersection(*(set(r["task_id"] for r in trials[a]) for a in active_arms))
    completed_rows = [r for r in selected_rows if r["instance_id"] in done_ids]
    filtered = {a: [r for r in trials[a] if r["task_id"] in done_ids] for a in active_arms}

    molten_bin = pathlib.Path(args.molten_bin)
    molten_commit = subprocess.check_output(
        ["git", "-C", str(BENCH_DIR.parent), "rev-parse", "--short=8", "HEAD"], text=True
    ).strip()
    molten_sha = swb.sha256_file(molten_bin) if molten_bin.is_file() else "unknown"
    qmodel = sdb.discover_qoder_custom_model(args.qoder_display_name)
    summaries = {a: summarize_row_6(a, filtered[a]) for a in active_arms}
    web_aud = {a: swb.audit_web_tools(filtered, a) for a in active_arms}
    sov_aud = {a: audit_host_escapes_6(filtered, a) for a in active_arms}
    ali_aud = {a: swb.audit_model_alignment(filtered, a) for a in active_arms}
    unt_aud = {a: swb.count_untracked_trials(filtered, a) for a in active_arms}
    for a in active_arms:
        if "control_plane" in summaries[a]:
            summaries[a]["control_plane"]["host_escapes"] = sov_aud[a]["escapes"]
    arch_by_id: dict[str, str] = {}
    for a in active_arms:
        for r in filtered[a]:
            if r["task_id"] not in arch_by_id:
                arch_by_id[r["task_id"]] = str((r.get("grade") or {}).get("image_arch") or "arm64")
    doc = {
        "schema_version": 3,
        "benchmark": "SWE-bench/SWE-bench_Verified",
        "ordering": "stratified_repo_difficulty_seed42",
        "slice": {"start": args.start, "end": args.start + len(completed_rows), "total_dataset": len(ordered_rows), "explicit": False},
        "image_arch_breakdown": dict(Counter(arch_by_id.get(r["instance_id"], "arm64") for r in completed_rows).most_common()),
        "run_id": f"{main_ckpt.get('run_id', 'main')}+{id_ckpt.get('run_id', 'id')}",
        "started_at": main_ckpt.get("started_at"),
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "molten_commit": molten_commit,
        "molten_binary_sha256": molten_sha,
        "harness_isolation": "daily_asymmetric_no_web_6arm",
        "audits": {"web": web_aud, "sovereignty": sov_aud, "alignment": ali_aud, "untracked": unt_aud},
        "arms": active_arms,
        "instance_ids": [r["instance_id"] for r in completed_rows],
        "repo_breakdown": dict(Counter(r["repo"].split("/")[-1] for r in completed_rows).most_common()),
        "difficulty_breakdown": dict(Counter(r["difficulty"] for r in completed_rows).most_common()),
        "model_config": {
            "model": qmodel["model_name"],
            "display_name": qmodel["display_name"],
            "reasoning_effort": "high",
            "max_tokens": qmodel["max_output_tokens"],
            "context_window": qmodel["context_window"],
        },
        "summaries": summaries,
        "real_llm_steps": {a: swb.real_llm_step_stats(filtered[a]) for a in active_arms},
        "pairwise_stats": compute_pairwise_6(filtered),
        "trials": filtered,
    }
    (out_dir / "swebench-6arm-benchmark.json").write_text(sdb.sanitize_text(json.dumps(doc, indent=2, ensure_ascii=False)) + "\n")
    md = render_6arm_report(doc)
    (out_dir / "SWEBENCH_6ARM_REPORT.md").write_text(sdb.sanitize_text(md))
    print(md, flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="SWE-bench same-harness identity-control arms")
    parser.add_argument("--probe", action="store_true", help="Run a lightweight no-Docker probe on both identity arms")
    parser.add_argument("--merge-report", action="store_true", help="Merge checkpoint.json and identity_checkpoint.json into 6-arm report")
    parser.add_argument("--dataset-json", default=str(swb.DEFAULT_DATASET_JSON))
    parser.add_argument("--swebench-venv", default=str(swb.DEFAULT_SWEBENCH_VENV))
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--count", type=int, default=50)
    parser.add_argument("--arms", default=",".join(IDENTITY_ARMS))
    parser.add_argument("--arm-workers", type=int, default=2)
    parser.add_argument("--timeout-sec", type=int, default=480)
    parser.add_argument("--qoder-display-name", default="deepseek-flash-bench")
    parser.add_argument("--work-root", default=str(pathlib.Path.home() / "Library/Caches/molten-bench/swe-work"))
    parser.add_argument("--output-dir", default="/tmp/molten-swebench-daily/batch1")
    parser.add_argument("--molten-bin", default=str(BENCH_DIR.parent / "target/release/molten"))
    parser.add_argument("--keep-images", action="store_true")
    args = parser.parse_args()

    work_root = pathlib.Path(args.work_root)
    molten_bin = pathlib.Path(args.molten_bin)
    work_root.mkdir(parents=True, exist_ok=True)
    os.environ["TMPDIR"] = str(work_root)

    if args.probe:
        return run_probe(work_root, molten_bin)
    if args.merge_report:
        return run_merge_report(args)

    selected_arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    for a in selected_arms:
        if a not in ALL_ARMS_6:
            raise SystemExit(f"Unsupported arm: {a}")

    dataset_json = pathlib.Path(args.dataset_json)
    swebench_python = pathlib.Path(args.swebench_venv) / "bin/python"
    out_dir = pathlib.Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ordered_rows = swb.load_stratified_swebench(dataset_json, seed=42)
    selected_rows = ordered_rows[args.start : args.start + args.count]

    qoder_cmd = ha.discover_qoder_command()
    qmodel = sdb.discover_qoder_custom_model(args.qoder_display_name)
    dsh_rt = sdb.load_dsh_runtime()

    main_ckpt_path = out_dir / "checkpoint.json"
    id_ckpt_path = out_dir / "identity_checkpoint.json"
    started_at = dt.datetime.now(dt.timezone.utc)
    main_run_id = f"swebench-{started_at.strftime('%Y%m%dT%H%M%SZ')}"
    id_run_id = f"swe-id-{started_at.strftime('%Y%m%dT%H%M%SZ')}"
    main_started_at = started_at
    id_started_at = started_at
    prev_main_trials: dict[str, list[dict[str, Any]]] = {}
    prev_id_trials: dict[str, list[dict[str, Any]]] = {}
    trials: dict[str, list[dict[str, Any]]] = {a: [] for a in selected_arms}
    done_pairs: set[tuple[str, str]] = set()

    if main_ckpt_path.is_file():
        prev_m = json.loads(main_ckpt_path.read_text())
        main_run_id = prev_m.get("run_id", main_run_id)
        if prev_m.get("started_at"):
            main_started_at = dt.datetime.fromisoformat(prev_m["started_at"])
        for k_arm, rows_arm in (prev_m.get("trials") or {}).items():
            prev_main_trials[k_arm] = [sdb.enrich_trial_usage_costs(r) for r in rows_arm]
    if id_ckpt_path.is_file():
        prev_i = json.loads(id_ckpt_path.read_text())
        id_run_id = prev_i.get("run_id", id_run_id)
        if prev_i.get("started_at"):
            id_started_at = dt.datetime.fromisoformat(prev_i["started_at"])
        for k_arm, rows_arm in (prev_i.get("trials") or {}).items():
            prev_id_trials[k_arm] = [sdb.enrich_trial_usage_costs(r) for r in rows_arm]

    for a in selected_arms:
        src_map = prev_main_trials if a in swb.ALL_ARMS else prev_id_trials
        trials[a] = list(src_map.get(a, []))
        for r in trials[a]:
            done_pairs.add((a, r["task_id"]))
    print(f"Resumed main={main_run_id} id={id_run_id}: {len(done_pairs)} completed trials across {selected_arms}", flush=True)

    bridge = swb.SweBenchBridge(swebench_python, dataset_json)
    sdb.prepare_unified_workspace = bridge.prepare
    sdb.verify_unified_workspace = bridge.verify
    daily_dsh_home = swb.create_daily_no_web_dsh_home(work_root, pathlib.Path(dsh_rt["home"]))
    dsh_rt["home"] = str(daily_dsh_home)

    qshared_root = work_root / "qoder-fixed-homes-swe"
    qfix_nat = sdb.QoderUpstreamFixture(qshared_root, "native", qmodel) if "qoder_native" in selected_arms else None
    qfix_inv = sdb.QoderUpstreamFixture(qshared_root, "inv", qmodel) if "dsh_molten_qoder" in selected_arms else None
    qfix_qmq = sdb.QoderUpstreamFixture(qshared_root, "qmq-up", qmodel) if "qoder_molten_qoder" in selected_arms else None

    orig_run_qoder_turn = ha.run_qoder_turn
    orig_start_molten = ha.start_isolated_molten
    orig_run_dsh_turn = sdb.run_dsh_headless_turn

    def daily_noweb_run_qoder_turn(*a: Any, **kw: Any) -> dict[str, Any]:
        kw.setdefault("extra_args", ["--disallowed-tools", "WebSearch,WebFetch,ImageSearch"])
        return orig_run_qoder_turn(*a, **kw)

    def daily_noweb_start_molten(mbin: pathlib.Path, sdir: pathlib.Path, **kw: Any) -> tuple[subprocess.Popen[str], int, str]:
        kw.setdefault("dsh_home_override", str(daily_dsh_home))
        return orig_start_molten(mbin, sdir, **kw)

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

    def save_ckpt() -> None:
        with ckpt_lock:
            if any(a in swb.ALL_ARMS for a in selected_arms):
                m_trials = dict(prev_main_trials)
                for a in selected_arms:
                    if a in swb.ALL_ARMS:
                        m_trials[a] = trials[a]
                m_arms = [a for a in swb.ALL_ARMS if a in m_trials]
                m_payload = {"run_id": main_run_id, "started_at": main_started_at.isoformat(), "arms": m_arms, "trials": m_trials}
                tmp_m = main_ckpt_path.with_suffix(".tmp")
                tmp_m.write_text(sdb.sanitize_text(json.dumps(m_payload, indent=2, ensure_ascii=False)) + "\n")
                tmp_m.replace(main_ckpt_path)
            if any(a in IDENTITY_ARMS for a in selected_arms):
                i_trials = dict(prev_id_trials)
                for a in selected_arms:
                    if a in IDENTITY_ARMS:
                        i_trials[a] = trials[a]
                i_arms = [a for a in IDENTITY_ARMS if a in i_trials]
                i_payload = {"run_id": id_run_id, "started_at": id_started_at.isoformat(), "arms": i_arms, "trials": i_trials}
                tmp_i = id_ckpt_path.with_suffix(".tmp")
                tmp_i.write_text(sdb.sanitize_text(json.dumps(i_payload, indent=2, ensure_ascii=False)) + "\n")
                tmp_i.replace(id_ckpt_path)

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
        if arm == "dsh_molten_dsh":
            return run_arm_dsh_molten_dsh(task, work_root, work_root, molten_bin, dsh_rt)
        if arm == "qoder_molten_qoder":
            return run_arm_qoder_molten_qoder(task, work_root, work_root, qoder_cmd, molten_bin, qmodel, fixture=qfix_qmq)
        raise ValueError(arm)

    print(
        f"Starting unified SWE-bench runner: {len(selected_rows)} tasks x {selected_arms} "
        f"(arm_workers={args.arm_workers}, qoder_shared={qshared_root})",
        flush=True,
    )
    try:
        for idx, inst in enumerate(selected_rows, 1):
            iid = inst["instance_id"]
            pending = [a for a in selected_arms if (a, iid) not in done_pairs]
            if not pending:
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
            print(f"[{idx:03d}/{len(selected_rows):03d}] {iid} ({task.category} | {task.language}) arms={pending} ...", flush=True)
            t_pull = time.monotonic()
            resolved_image, image_arch = swb.ensure_image_pulled(inst["image"])
            inst_rt = dict(inst, image=resolved_image, image_arch=image_arch)
            tar_path = work_root / f"base_id_{iid}_{uuid.uuid4().hex[:8]}.tar"
            swb.export_testbed_tar(resolved_image, tar_path)
            bridge.register_task(inst_rt, tar_path)
            print(f"    image+tar ready in {time.monotonic() - t_pull:.1f}s ({resolved_image}, arch={image_arch})", flush=True)
            try:
                w = max(1, min(args.arm_workers, len(pending)))
                for b_start in range(0, len(pending), w):
                    batch = pending[b_start : b_start + w]
                    if len(batch) == 1:
                        arm = batch[0]
                        batch_res = [(arm, run_one(arm, task))]
                    else:
                        with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                            futs = [(a, pool.submit(run_one, a, task)) for a in batch]
                            batch_res = [(a, f.result()) for a, f in futs]
                    for arm, res in batch_res:
                        trials[arm].append(res)
                        done_pairs.add((arm, iid))
                        u1 = res.get("upstream_usage_turn1") or {}
                        t1 = res["turn1"]
                        t2 = res.get("turn2") or {}
                        e2e_s = (float(t1["wall_ms"]) + float(t2.get("wall_ms") or 0.0)) / 1000.0
                        g = res["grade"]
                        extra = ""
                        if (res.get("molten_turn2") or {}).get("prompt_bytes_continue"):
                            extra = f", t2_diet={res.get('relay_turn2_in_bytes',0)}B->{res['molten_turn2']['prompt_bytes_continue']}B"
                        print(
                            f"    -> {arm:18s}: {'RESOLVED' if res['passed'] else 'UNRESOLVED'} "
                            f"(f2p={g.get('f2p_passed',0)}/{g.get('f2p_total',0)}, st={g.get('status','')}, "
                            f"e2e={e2e_s:.1f}s, t1={t1['wall_ms']/1000:.1f}s, tools={t1.get('tool_calls',0)}, "
                            f"err={t1.get('tool_errors',0)}, ctx0={u1.get('ctx0',0)}, "
                            f"uncached={u1.get('uncached_in',0)}, hit={u1.get('cache_hit_pct',0)}%, "
                            f"out={u1.get('output',0)}, usd=${u1.get('cost_usd_peak',0):.4f}, to={t1.get('timed_out',False)}{extra})",
                            flush=True,
                        )
                    save_ckpt()
            finally:
                bridge.cleanup_all_for_instance(iid)
                bridge.unregister_task(iid)
                tar_path.unlink(missing_ok=True)
                if not args.keep_images:
                    swb.remove_image_best_effort(resolved_image)
    finally:
        for fx in (qfix_nat, qfix_inv, qfix_qmq):
            if fx is not None:
                fx.stop()
        shutil.rmtree(daily_dsh_home, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
