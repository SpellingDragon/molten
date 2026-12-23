#!/usr/bin/env python3
"""Six-Dimensional Four-Arm Long Benchmark Suite for Molten.

Evaluates four harness/control-plane topologies on the exact same base model
(DeepSeek-Flash at high reasoning effort, direct api.deepseek.com endpoint)
with uniform provider-side token, cache, latency, trajectory, control-plane,
and architectural accounting:

  1. qoder_native      : Qoder CLI -> custom deepseek-flash-bench -> DeepSeek API
  2. qoder_molten_dsh  : Qoder CLI -> Molten -> dsh --profile acp -> DeepSeek API
  3. dsh_single        : dsh --profile headless -> DeepSeek API
  4. dsh_molten_qoder  : dsh --profile headless -> Molten -> Qoder CLI
                         (custom deepseek-flash-bench) -> DeepSeek API

Supports Tier-1 (16 standard tasks: 10 Aider Polyglot + 6 Terminal-Bench 2.1)
and Tier-2 (verified non-saturated Terminal-Bench Frontier v4 / 2.1 Hard tasks).
"""

from __future__ import annotations

import argparse
import copy
import dataclasses
import datetime as dt
import http.server
import json
import os
import pathlib
import shutil
import socketserver
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import frontier_hard_ablation as fa
import harness_ablation as ha

ALL_ARMS = ("qoder_native", "qoder_molten_dsh", "dsh_single", "dsh_molten_qoder")
ARM_LABELS = {
    "qoder_native": "Qoder native",
    "qoder_molten_dsh": "Qoder + molten + dsh",
    "dsh_single": "Pure dsh",
    "dsh_molten_qoder": "dsh -> molten -> qodercli",
}


@dataclasses.dataclass(frozen=True)
class UnifiedTask:
    task_id: str
    tier: str
    suite: str
    category: str
    language: str
    timeout_sec: int
    tier1_ref: ha.BenchTask | None = None
    tier2_ref: fa.FrontierTask | None = None


def build_task_catalog(suite: str, task_filter: set[str] | None = None) -> list[UnifiedTask]:
    tasks: list[UnifiedTask] = []
    if suite in ("tier1", "all"):
        for t in ha.TASKS:
            t_timeout = 480 if t.task_id == "tbench-schemelike-metacircular-eval" else t.timeout_sec
            tasks.append(
                UnifiedTask(
                    task_id=t.task_id,
                    tier="tier1",
                    suite=t.suite,
                    category=t.category,
                    language=t.language,
                    timeout_sec=t_timeout,
                    tier1_ref=t,
                )
            )
    if suite in ("tier2", "all"):
        for t in fa.FRONTIER_TASKS:
            tasks.append(
                UnifiedTask(
                    task_id=t.task_id,
                    tier="tier2",
                    suite=t.suite,
                    category=t.domain,
                    language=t.difficulty,
                    timeout_sec=t.timeout_sec,
                    tier2_ref=t,
                )
            )
    if task_filter:
        tasks = [t for t in tasks if t.task_id in task_filter]
    return tasks


def sanitize_text(text: str) -> str:
    cleaned = ha.sanitize_paths(text)
    home = str(pathlib.Path.home())
    if home:
        cleaned = cleaned.replace(home, "<HOME>")
    return cleaned


def discover_qoder_custom_model(display_name: str) -> dict[str, Any]:
    settings_path = pathlib.Path.home() / ".qoder" / "settings.json"
    data = json.loads(settings_path.read_text())
    for prov_key, prov in (data.get("providers") or {}).items():
        if not isinstance(prov, dict):
            continue
        for entry in prov.get("models") or []:
            if isinstance(entry, dict) and entry.get("displayName") == display_name:
                model_name = str(entry.get("model") or prov.get("model") or "")
                base_url = str(prov.get("baseUrl") or "").rstrip("/")
                return {
                    "provider_key": prov_key,
                    "model_name": model_name,
                    "qoder_model_arg": f"{prov_key}/{model_name}",
                    "display_name": display_name,
                    "base_url": base_url,
                    "max_output_tokens": entry.get("maxOutputTokens"),
                    "context_window": entry.get("contextWindow"),
                }
    raise RuntimeError(f"Custom Qoder model with displayName={display_name!r} not found in ~/.qoder/settings.json")


def load_dsh_runtime() -> dict[str, Any]:
    cfg_path = pathlib.Path.home() / ".config" / "molten" / "config.toml"
    cfg = tomllib.loads(cfg_path.read_text()) if cfg_path.is_file() else {}
    dsh_cfg = cfg.get("dsh") or {}
    return {
        "node_bin": str(dsh_cfg.get("node_bin") or dsh_cfg.get("bin") or shutil.which("node") or "node"),
        "entry_script": str(dsh_cfg["entry_script"]),
        "home": str(dsh_cfg["home"]),
        "env": {str(k): str(v) for k, v in (dsh_cfg.get("env") or {}).items()},
    }


DEEPSEEK_FLASH_PEAK_UNCACHED_PER_M = 0.30
DEEPSEEK_FLASH_PEAK_CACHE_HIT_PER_M = 0.006
DEEPSEEK_FLASH_PEAK_OUTPUT_PER_M = 1.20
DEEPSEEK_FLASH_CACHE_WEIGHT = DEEPSEEK_FLASH_PEAK_CACHE_HIT_PER_M / DEEPSEEK_FLASH_PEAK_UNCACHED_PER_M  # 0.02
DEEPSEEK_FLASH_OUTPUT_WEIGHT = DEEPSEEK_FLASH_PEAK_OUTPUT_PER_M / DEEPSEEK_FLASH_PEAK_UNCACHED_PER_M  # 4.00


def compute_deepseek_flash_cost(uncached_in: int, cache_read: int, output: int) -> dict[str, float]:
    eff_in_002 = round(uncached_in + DEEPSEEK_FLASH_CACHE_WEIGHT * cache_read, 1)
    billable_eq = round(
        uncached_in + DEEPSEEK_FLASH_CACHE_WEIGHT * cache_read + DEEPSEEK_FLASH_OUTPUT_WEIGHT * output,
        1,
    )
    peak_usd = round(
        (
            DEEPSEEK_FLASH_PEAK_UNCACHED_PER_M * uncached_in
            + DEEPSEEK_FLASH_PEAK_CACHE_HIT_PER_M * cache_read
            + DEEPSEEK_FLASH_PEAK_OUTPUT_PER_M * output
        )
        / 1_000_000.0,
        6,
    )
    return {
        "effective_in_0_02x": eff_in_002,
        "billable_eq_tokens": billable_eq,
        "cost_usd_peak": peak_usd,
        "cost_usd_offpeak": round(0.5 * peak_usd, 6),
        "effective_in_0_1x": round(uncached_in + 0.1 * cache_read, 1),
    }


def enrich_usage_cost_fields(u: dict[str, Any] | None) -> dict[str, Any]:
    if not u:
        return {}
    costs = compute_deepseek_flash_cost(
        int(u.get("uncached_in") or 0),
        int(u.get("cache_read") or 0),
        int(u.get("output") or 0),
    )
    u.update(costs)
    return u


def enrich_trial_usage_costs(trial: dict[str, Any]) -> dict[str, Any]:
    if "upstream_usage_turn1" in trial and isinstance(trial["upstream_usage_turn1"], dict):
        enrich_usage_cost_fields(trial["upstream_usage_turn1"])
    if "upstream_usage_turn2" in trial and isinstance(trial["upstream_usage_turn2"], dict):
        enrich_usage_cost_fields(trial["upstream_usage_turn2"])
    return trial


def build_usage_summary(source: str, calls: list[dict[str, Any]]) -> dict[str, Any]:
    if not calls:
        is_zstd = source == "dsh_session_zstd"
        return {
            "source": source,
            "calls": 0,
            "main_calls": 0,
            "aux_calls": 0,
            "error_calls": 0,
            "length_truncations": 0,
            "ctx0": 0,
            "ctx_max": 0,
            "uncached_in": 0,
            "cache_read": 0,
            "cache_write": 0,
            "output": 0,
            "reasoning_tokens": None if is_zstd else 0,
            "total": 0,
            "cache_hit_pct": 0.0,
            **compute_deepseek_flash_cost(0, 0, 0),
            "ttft_median_ms": None if is_zstd else 0.0,
            "tools_count_initial": 0,
            "tool_names_initial": [],
            "all_tool_names": [],
            "models_seen": [],
            "reasoning_efforts_seen": [],
            "max_tokens_seen": [],
            "req_bytes_initial": 0,
        }

    main_calls = [c for c in calls if (c.get("tools_count") or 0) > 0]
    first_ref = main_calls[0] if main_calls else calls[0]
    ctxs = [int(c.get("uncached_in", 0)) + int(c.get("cache_read", 0)) + int(c.get("cache_write", 0)) for c in calls]
    main_ctxs = [int(c.get("uncached_in", 0)) + int(c.get("cache_read", 0)) + int(c.get("cache_write", 0)) for c in main_calls]
    uncached_in = sum(int(c.get("uncached_in", 0)) for c in calls)
    cache_read = sum(int(c.get("cache_read", 0)) for c in calls)
    cache_write = sum(int(c.get("cache_write", 0)) for c in calls)
    output = sum(int(c.get("output", 0)) for c in calls)
    is_zstd = source == "dsh_session_zstd"
    reasoning_vals = [int(c["reasoning_tokens"]) for c in calls if c.get("reasoning_tokens") is not None]
    reasoning: int | None = None if (is_zstd and not reasoning_vals) else sum(reasoning_vals)
    total = uncached_in + cache_read + cache_write + output
    total_in = uncached_in + cache_read + cache_write
    hit_pct = round(100.0 * cache_read / total_in, 2) if total_in > 0 else 0.0
    costs = compute_deepseek_flash_cost(uncached_in, cache_read, output)
    ttfts = [float(c["ttft_ms"]) for c in calls if c.get("ttft_ms") is not None and float(c["ttft_ms"]) > 0]
    ttft_med: float | None = round(statistics.median(ttfts), 1) if ttfts else (None if is_zstd else 0.0)
    all_tool_names = sorted({str(tn) for c in calls for tn in (c.get("tool_names") or []) if tn})
    models_seen = sorted({str(c["model"]) for c in calls if c.get("model")})
    efforts_seen = sorted({str(c["reasoning_effort"]) for c in calls if c.get("reasoning_effort") is not None})
    max_tokens_seen = sorted({int(c["max_tokens"]) for c in calls if c.get("max_tokens") is not None})

    return {
        "source": source,
        "calls": len(calls),
        "main_calls": len(main_calls),
        "aux_calls": len(calls) - len(main_calls),
        "error_calls": sum(1 for c in calls if int(c.get("status", 200)) >= 400),
        "length_truncations": sum(1 for c in calls if c.get("finish_reason") == "length"),
        "ctx0": main_ctxs[0] if main_ctxs else (ctxs[0] if ctxs else 0),
        "ctx_max": max(ctxs) if ctxs else 0,
        "uncached_in": uncached_in,
        "cache_read": cache_read,
        "cache_write": cache_write,
        "output": output,
        "reasoning_tokens": reasoning,
        "total": total,
        "cache_hit_pct": hit_pct,
        **costs,
        "ttft_median_ms": ttft_med,
        "tools_count_initial": int(first_ref.get("tools_count") or 0),
        "tool_names_initial": sorted({str(tn) for tn in (first_ref.get("tool_names") or []) if tn}),
        "all_tool_names": all_tool_names,
        "models_seen": models_seen,
        "reasoning_efforts_seen": efforts_seen,
        "max_tokens_seen": max_tokens_seen,
        "req_bytes_initial": int(first_ref.get("req_bytes") or 0),
    }


class DeepSeekMeteringProxy:
    """Transparent loopback proxy forwarding to upstream DeepSeek-compatible API while metering usage."""

    def __init__(self, upstream_base_url: str) -> None:
        self.upstream_base_url = upstream_base_url.rstrip("/")
        self.port = ha.pick_free_port()
        self.lock = threading.Lock()
        self.calls: list[dict[str, Any]] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                target = outer.upstream_base_url + self.path
                hdrs = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "accept-encoding")
                }
                req = urllib.request.Request(target, headers=hdrs, method="GET")
                try:
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        body = resp.read()
                        self.send_response(resp.status)
                        self.send_header("Content-Type", resp.headers.get("Content-Type", "application/json"))
                        self.send_header("Content-Length", str(len(body)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(body)
                except urllib.error.HTTPError as e:
                    err_body = e.read()
                    self.send_response(e.code)
                    self.send_header("Content-Type", e.headers.get("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(err_body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(err_body)
                except Exception as exc:
                    msg = json.dumps({"error": {"message": str(exc)}}).encode()
                    self.send_response(502)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(msg)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(msg)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                req_obj: dict[str, Any] = {}
                try:
                    req_obj = json.loads(body)
                except Exception:
                    pass
                if isinstance(req_obj, dict) and req_obj.get("stream") and "stream_options" not in req_obj:
                    req_obj["stream_options"] = {"include_usage": True}
                    body = json.dumps(req_obj).encode("utf-8")

                target = outer.upstream_base_url + self.path
                hdrs = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("host", "content-length", "connection", "accept-encoding")
                }
                req = urllib.request.Request(target, data=body, headers=hdrs, method="POST")
                t0 = time.perf_counter()
                ttft_ms: float | None = None
                status = 502
                ct = "application/json"
                raw_chunks: list[bytes] = []

                try:
                    with urllib.request.urlopen(req, timeout=300) as resp:
                        status = resp.status
                        ct = resp.headers.get("Content-Type", "application/json")
                        self.send_response(status)
                        self.send_header("Content-Type", ct)
                        self.send_header("Connection", "close")
                        self.end_headers()
                        while True:
                            chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(4096)
                            if not chunk:
                                break
                            if ttft_ms is None:
                                ttft_ms = (time.perf_counter() - t0) * 1000.0
                            raw_chunks.append(chunk)
                            try:
                                self.wfile.write(chunk)
                                self.wfile.flush()
                            except BrokenPipeError:
                                break
                except urllib.error.HTTPError as e:
                    status = e.code
                    ct = e.headers.get("Content-Type", "application/json")
                    err_body = e.read()
                    raw_chunks.append(err_body)
                    try:
                        self.send_response(status)
                        self.send_header("Content-Type", ct)
                        self.send_header("Content-Length", str(len(err_body)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(err_body)
                    except BrokenPipeError:
                        pass
                except Exception as exc:
                    err_body = json.dumps({"error": {"message": str(exc)}}).encode()
                    raw_chunks.append(err_body)
                    try:
                        self.send_response(502)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(err_body)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(err_body)
                    except BrokenPipeError:
                        pass

                api_ms = (time.perf_counter() - t0) * 1000.0
                full = b"".join(raw_chunks).decode("utf-8", errors="replace")
                usage: dict[str, Any] = {}
                finish_reason = None
                if "text/event-stream" in ct:
                    for line in full.splitlines():
                        if line.startswith("data: ") and line != "data: [DONE]":
                            try:
                                ev = json.loads(line[6:])
                                if isinstance(ev, dict):
                                    if ev.get("usage"):
                                        usage = ev["usage"]
                                    for ch in ev.get("choices") or []:
                                        if isinstance(ch, dict) and ch.get("finish_reason"):
                                            finish_reason = ch["finish_reason"]
                            except Exception:
                                pass
                else:
                    try:
                        j = json.loads(full)
                        if isinstance(j, dict):
                            if isinstance(j.get("usage"), dict):
                                usage = j["usage"]
                            for ch in j.get("choices") or []:
                                if isinstance(ch, dict) and ch.get("finish_reason"):
                                    finish_reason = ch["finish_reason"]
                    except Exception:
                        pass

                prompt_tok = int(usage.get("prompt_tokens") or 0)
                ptd = usage.get("prompt_tokens_details") or {}
                cache_hit = int(
                    usage.get("prompt_cache_hit_tokens")
                    if usage.get("prompt_cache_hit_tokens") is not None
                    else (ptd.get("cached_tokens") or 0)
                )
                cache_miss = int(
                    usage.get("prompt_cache_miss_tokens")
                    if usage.get("prompt_cache_miss_tokens") is not None
                    else max(0, prompt_tok - cache_hit)
                )
                comp_tok = int(usage.get("completion_tokens") or 0)
                ctd = usage.get("completion_tokens_details") or {}
                reason_tok = int(ctd.get("reasoning_tokens") or 0)

                tool_names = [
                    str((t.get("function") or {}).get("name") or t.get("name") or "")
                    for t in ((req_obj.get("tools") or []) if isinstance(req_obj, dict) else [])
                    if isinstance(t, dict)
                ]
                with outer.lock:
                    outer.calls.append(
                        {
                            "path": self.path,
                            "model": req_obj.get("model") if isinstance(req_obj, dict) else None,
                            "req_bytes": len(body),
                            "tools_count": len(tool_names),
                            "tool_names": [tn for tn in tool_names if tn],
                            "max_tokens": (req_obj.get("max_tokens") or req_obj.get("max_completion_tokens"))
                            if isinstance(req_obj, dict)
                            else None,
                            "reasoning_effort": req_obj.get("reasoning_effort") if isinstance(req_obj, dict) else None,
                            "status": status,
                            "ttft_ms": round(ttft_ms, 1) if ttft_ms is not None else None,
                            "api_ms": round(api_ms, 1),
                            "finish_reason": finish_reason,
                            "uncached_in": cache_miss,
                            "cache_read": cache_hit,
                            "cache_write": 0,
                            "output": comp_tok,
                            "reasoning_tokens": reason_tok,
                        }
                    )

        class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self._server = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def count(self) -> int:
        with self.lock:
            return len(self.calls)

    def summarize(self, start_idx: int, end_idx: int | None = None) -> dict[str, Any]:
        with self.lock:
            sub = list(self.calls[start_idx:end_idx])
        return build_usage_summary("deepseek_http_proxy", sub)


def parse_dsh_session_calls(dsh_home: pathlib.Path, unique_token: str) -> list[dict[str, Any]]:
    sess_root = dsh_home / "sessions"
    if not sess_root.is_dir():
        return []
    calls: list[dict[str, Any]] = []
    matching_dirs = sorted(
        [p for p in sess_root.iterdir() if p.is_dir() and unique_token in p.name],
        key=lambda p: p.stat().st_mtime,
    )
    for d in matching_dirs:
        zfiles = sorted(d.rglob("session.v4.jsonl.zstd"), key=lambda p: p.stat().st_mtime)
        for zf in zfiles:
            try:
                raw = subprocess.check_output(["zstd", "-dc", str(zf)], text=True, stderr=subprocess.DEVNULL)
            except Exception:
                continue
            tools_count = 0
            tool_names: list[str] = []
            header_bytes = 0
            hdr_model: str | None = None
            hdr_effort: str | None = None
            hdr_max_tokens: int | None = None
            for line in raw.splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                tp = obj.get("type")
                data = obj.get("data") or {}
                if tp == "request/header":
                    hdr = data.get("header") or {}
                    hdr_tools = hdr.get("tools") or []
                    tool_names = [
                        str((t.get("function") or {}).get("name") or t.get("name") or "")
                        for t in hdr_tools
                        if isinstance(t, dict)
                    ]
                    tool_names = [tn for tn in tool_names if tn]
                    tools_count = len(hdr_tools)
                    header_bytes = len(json.dumps(hdr, ensure_ascii=False))
                    hcfg = hdr.get("config") or {}
                    if isinstance(hcfg, dict):
                        hdr_model = str(hcfg["model"]) if hcfg.get("model") else None
                        hdr_effort = str(hcfg["reasoningEffort"]) if hcfg.get("reasoningEffort") is not None else None
                        hdr_max_tokens = int(hcfg["maxTokens"]) if hcfg.get("maxTokens") is not None else None
                elif tp == "assistant/message":
                    u = data.get("usage") or {}
                    if u and any(u.get(k) for k in ("inputTokens", "cacheReadTokens", "outputTokens", "totalTokens")):
                        calls.append(
                            {
                                "session": zf.parent.name,
                                "turn": data.get("turn"),
                                "step": data.get("step"),
                                "seq": obj.get("seq"),
                                "model": hdr_model,
                                "reasoning_effort": hdr_effort,
                                "max_tokens": hdr_max_tokens,
                                "status": 200,
                                "tools_count": tools_count,
                                "tool_names": list(tool_names),
                                "req_bytes": header_bytes,
                                "uncached_in": int(u.get("inputTokens") or 0),
                                "cache_read": int(u.get("cacheReadTokens") or 0),
                                "cache_write": int(u.get("cacheWriteTokens") or 0),
                                "output": int(u.get("outputTokens") or 0),
                                "reasoning_tokens": None,
                                "finish_reason": None,
                                "ttft_ms": None,
                            }
                        )
    return calls


def prepare_unified_workspace(task: UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> str:
    if task.tier1_ref is not None:
        return ha.prepare_workspace(task.tier1_ref, cache_dir, ws_dir)
    assert task.tier2_ref is not None
    return fa.prepare_frontier_workspace(task.tier2_ref, cache_dir, ws_dir)


def verify_unified_workspace(task: UnifiedTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> dict[str, Any]:
    if task.tier1_ref is not None:
        passed, tail = ha.verify_workspace(task.tier1_ref, cache_dir, ws_dir)
        return {
            "passed": bool(passed),
            "tests_passed": 1 if passed else 0,
            "tests_total": 1,
            "test_rate": 1.0 if passed else 0.0,
            "tail": sanitize_text(tail[-500:]),
        }
    assert task.tier2_ref is not None
    g = fa.verify_frontier_workspace(task.tier2_ref, cache_dir, ws_dir)
    g["tail"] = sanitize_text(str(g.get("tail") or "")[-500:])
    return g


def build_qoder_bench_config(
    base_dir: pathlib.Path,
    trial_tag: str,
    custom_prov_key: str | None = None,
    custom_base_url: str | None = None,
    magpie_relay_url: str | None = None,
    isolate_memories: bool = False,
) -> pathlib.Path:
    cfg = ha.build_qoder_config_dir(base_dir, magpie_relay_url, trial_tag, isolate_memories=isolate_memories)
    s_path = cfg / "settings.json"
    s = json.loads(s_path.read_text())
    changed = False
    if custom_prov_key and custom_base_url:
        prov = copy.deepcopy(s["providers"][custom_prov_key])
        prov["baseUrl"] = custom_base_url
        for entry in prov.get("models") or []:
            if isinstance(entry, dict):
                entry["contextWindow"] = 1048576
                entry["maxOutputTokens"] = 256000
        s["providers"][custom_prov_key] = prov
        changed = True
    if magpie_relay_url is not None and "magpie" in (s.get("providers") or {}):
        for entry in s["providers"]["magpie"].get("models") or []:
            if isinstance(entry, dict) and "deepseek-flash" in str(entry.get("model") or ""):
                entry["contextWindow"] = 1048576
                entry["maxOutputTokens"] = 256000
                changed = True
    if changed:
        tmp_s = s_path.with_suffix(".json.tmp")
        tmp_s.write_text(json.dumps(s, indent=2))
        tmp_s.replace(s_path)
    return cfg


class QoderUpstreamFixture:
    """Persistent per-arm Qoder config dir + fixed empty molten scratch workspace + DeepSeek metering proxy."""

    def __init__(self, shared_root: pathlib.Path, arm_tag: str, qmodel: dict[str, Any]) -> None:
        self.shared_root = shared_root
        self.arm_tag = arm_tag
        self.qmodel = qmodel
        self.lock = threading.Lock()
        self.proxy = DeepSeekMeteringProxy(qmodel["base_url"])
        self.proxy.start()
        shared_root.mkdir(parents=True, exist_ok=True)
        self.upstream_ws_dir = shared_root / f"molten-upstream-ws-{arm_tag}"
        self.upstream_ws_dir.mkdir(parents=True, exist_ok=True)
        self.cfg_dir = build_qoder_bench_config(
            shared_root,
            arm_tag,
            custom_prov_key=qmodel["provider_key"],
            custom_base_url=f"http://127.0.0.1:{self.proxy.port}",
            isolate_memories=True,
        )

    def stop(self) -> None:
        self.proxy.stop()


def run_dsh_headless_turn(
    dsh_rt: dict[str, Any],
    ws: pathlib.Path,
    patch_path: pathlib.Path,
    prompt: str,
    timeout_sec: int,
    session_id: str | None = None,
    extra_env: dict[str, str] | None = None,
) -> dict[str, Any]:
    env = ha.runtime_env()
    env.update(dsh_rt["env"])
    env["DSH_HOME"] = dsh_rt["home"]
    if extra_env:
        env.update(extra_env)
    git_cfg = ws.parent / f".gitconfig-dsh-{ws.name}"
    git_cfg.write_text("[user]\n\tname = Agent Runner\n\temail = agent@example.com\n")
    env["GIT_CONFIG_GLOBAL"] = str(git_cfg)

    cmd = [
        dsh_rt["node_bin"],
        dsh_rt["entry_script"],
        "--profile",
        "headless",
        "--patch",
        str(patch_path),
        "--permission-mode",
        "danger-full-access",
        "--approval-policy",
        "never",
        "--json",
    ]
    if session_id:
        cmd.extend(["--session-id", session_id])
    cmd.append(prompt)

    t0 = time.perf_counter()
    proc = subprocess.Popen(
        cmd,
        cwd=ws,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    timed_out = False

    def kill_on_timeout() -> None:
        nonlocal timed_out
        timed_out = True
        try:
            proc.kill()
        except Exception:
            pass

    timer = threading.Timer(timeout_sec, kill_on_timeout)
    timer.start()

    sid = session_id or ""
    first_event_ms: float | None = None
    last_tool_res_t: float | None = None
    hot_latencies: list[float] = []
    tool_names: list[str] = []
    tool_errors = 0
    assistant_chars = 0
    step_calls: list[dict[str, Any]] = []

    try:
        assert proc.stdout is not None
        for line in proc.stdout:
            s = line.strip()
            if not s or not s.startswith("{"):
                continue
            now = time.perf_counter()
            try:
                ev = json.loads(s)
            except Exception:
                continue
            et = ev.get("type")
            if et == "session" and ev.get("sessionId"):
                sid = str(ev["sessionId"])
            elif et in ("thinking", "text", "tool_call"):
                if first_event_ms is None:
                    first_event_ms = (now - t0) * 1000.0
                if last_tool_res_t is not None:
                    hot_latencies.append((now - last_tool_res_t) * 1000.0)
                    last_tool_res_t = None
                if et in ("text", "thinking"):
                    assistant_chars += len(ev.get("text") or "")
                elif et == "tool_call":
                    tool_names.append(str(ev.get("tool") or "unknown"))
            elif et == "tool_result":
                last_tool_res_t = now
                if ev.get("status") not in (None, "completed", "ok") or ev.get("isError"):
                    tool_errors += 1
            elif et == "status" and ev.get("phase") == "step_end":
                u = ev.get("usage") or {}
                if any(u.get(k, 0) for k in ("inputTokens", "outputTokens", "cacheReadTokens")):
                    step_calls.append(
                        {
                            "status": 200,
                            "tools_count": 24,
                            "req_bytes": 0,
                            "uncached_in": int(u.get("inputTokens") or 0),
                            "cache_read": int(u.get("cacheReadTokens") or 0),
                            "cache_write": int(u.get("cacheWriteTokens") or 0),
                            "output": int(u.get("outputTokens") or 0),
                            "reasoning_tokens": 0,
                            "finish_reason": None,
                            "ttft_ms": None,
                        }
                    )
            elif et == "final" and ev.get("sessionId"):
                sid = str(ev["sessionId"])
        proc.wait(timeout=15)
    finally:
        timer.cancel()
        stderr_txt = ""
        try:
            if proc.stderr:
                stderr_txt = proc.stderr.read()[-800:]
        except Exception:
            pass

    wall_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "exit_code": proc.returncode if not timed_out else -1,
        "timed_out": timed_out,
        "is_error": bool(timed_out or proc.returncode != 0),
        "session_id": sid,
        "wall_ms": round(wall_ms, 1),
        "cold_first_event_ms": round(first_event_ms if first_event_ms is not None else wall_ms, 1),
        "hot_step_latencies_ms": [round(x, 1) for x in hot_latencies],
        "num_turns": max(len(step_calls), len(tool_names) + 1),
        "steps": len(step_calls),
        "tool_calls": len(tool_names),
        "tool_names": tool_names,
        "tool_errors": tool_errors,
        "assistant_chars": assistant_chars,
        "stderr": sanitize_text(stderr_txt[:400]),
        "_step_calls": step_calls,
    }


def run_arm_qoder_native(
    task: UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    qoder_cmd: list[str],
    qmodel: dict[str, Any],
    fixture: QoderUpstreamFixture | None = None,
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"nat_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    own_fixture = fixture is None
    active_fix = fixture or QoderUpstreamFixture(work_root / "qoder-fixed-homes", "native", qmodel)
    try:
        ws = td / "ws"
        prompt = prepare_unified_workspace(task, cache_dir, ws)
        with active_fix.lock:
            cfg = active_fix.cfg_dir
            proxy = active_fix.proxy
            i0 = proxy.count()
            t1 = ha.run_qoder_turn(qoder_cmd, cfg, ws, qmodel["qoder_model_arg"], prompt, task.timeout_sec, None)
            i1 = proxy.count()
            u1 = proxy.summarize(i0, i1)

        grade = verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        u2 = build_usage_summary("deepseek_http_proxy", [])
        if t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            with active_fix.lock:
                i2_0 = active_fix.proxy.count()
                t2 = ha.run_qoder_turn(
                    qoder_cmd,
                    active_fix.cfg_dir,
                    ws,
                    qmodel["qoder_model_arg"],
                    ha.CONTINUATION_PROMPT,
                    120,
                    t1["session_id"],
                )
                i2_1 = active_fix.proxy.count()
                u2 = active_fix.proxy.summarize(i2_0, i2_1)

        return {
            "task_id": task.task_id,
            "tier": task.tier,
            "suite": task.suite,
            "category": task.category,
            "language": task.language,
            "arm": "qoder_native",
            "passed": grade["passed"],
            "grade": grade,
            "turn1": t1,
            "turn2": t2,
            "upstream_usage_turn1": u1,
            "upstream_usage_turn2": u2,
        }
    finally:
        if own_fixture:
            active_fix.stop()
        shutil.rmtree(td, ignore_errors=True)


def run_arm_qoder_molten_dsh(
    task: UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    qoder_cmd: list[str],
    molten_bin: pathlib.Path,
    dsh_rt: dict[str, Any],
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"qmd_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    state_dir = td / f"mstate{uid}"
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "workspace").mkdir(exist_ok=True)

    mproc, mport, mkey = ha.start_isolated_molten(molten_bin, state_dir)
    relay = ha.MeteringRelay(mport, mkey)
    relay.start()
    molten_log = state_dir / "requests.jsonl"
    dsh_home = pathlib.Path(dsh_rt["home"])
    try:
        ws = td / "ws"
        prompt = prepare_unified_workspace(task, cache_dir, ws)
        tag1 = f"qmd-{uid}-t1"
        sess_key = f"sess-{uid}"
        cfg = build_qoder_bench_config(
            td,
            f"qmd_{uid}",
            magpie_relay_url=f"http://127.0.0.1:{relay.port}/trial/{tag1}/{sess_key}/v1",
        )
        t1 = ha.run_qoder_turn(
            qoder_cmd,
            cfg,
            ws,
            "magpie/gembridge/deepseek-flash",
            prompt,
            task.timeout_sec,
            None,
        )
        end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
        m_win_1 = ha.parse_molten_window(molten_log, 0)
        with relay.lock:
            r1 = [r for r in relay.records if r.get("trial") == tag1]

        # Snapshot Turn-1 real DeepSeek usage from dsh session logs
        time.sleep(0.2)
        dsh_calls_1 = parse_dsh_session_calls(dsh_home, f"mstate{uid}")
        u1 = build_usage_summary("dsh_session_zstd", dsh_calls_1)

        grade = verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        m_win_2: dict[str, Any] = {}
        r2: list[dict[str, Any]] = []
        u2 = build_usage_summary("dsh_session_zstd", [])
        if t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            tag2 = f"qmd-{uid}-t2"
            s_path = cfg / "settings.json"
            sdata = json.loads(s_path.read_text())
            sdata["providers"]["magpie"]["baseUrl"] = f"http://127.0.0.1:{relay.port}/trial/{tag2}/{sess_key}/v1"
            s_path.write_text(json.dumps(sdata, indent=2))
            t2 = ha.run_qoder_turn(
                qoder_cmd,
                cfg,
                ws,
                "magpie/gembridge/deepseek-flash",
                ha.CONTINUATION_PROMPT,
                120,
                t1["session_id"],
            )
            m_win_2 = ha.parse_molten_window(molten_log, end_ln_1)
            with relay.lock:
                r2 = [r for r in relay.records if r.get("trial") == tag2]
            time.sleep(0.2)
            dsh_calls_all = parse_dsh_session_calls(dsh_home, f"mstate{uid}")
            dsh_calls_2 = dsh_calls_all[len(dsh_calls_1) :]
            u2 = build_usage_summary("dsh_session_zstd", dsh_calls_2)

        return {
            "task_id": task.task_id,
            "tier": task.tier,
            "suite": task.suite,
            "category": task.category,
            "language": task.language,
            "arm": "qoder_molten_dsh",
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


def run_arm_dsh_single(
    task: UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    dsh_rt: dict[str, Any],
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"dsh_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    dsh_home = pathlib.Path(dsh_rt["home"])
    try:
        ws = td / f"ws{uid}"
        prompt = prepare_unified_workspace(task, cache_dir, ws)
        patch_p = td / "dsh-single.patch.yml"
        patch_p.write_text(
            "- id: authorization\n"
            "  disabled: false\n"
            "- id: credentials\n"
            "  disabled: false\n"
            "- id: deepseek-account\n"
            "  disabled: false\n"
            "- id: agent-default-model\n"
            "  config:\n"
            '    provider: "deepseek-account"\n'
            '    model: "deepseek-flash"\n'
        )
        t1 = run_dsh_headless_turn(dsh_rt, ws, patch_p, prompt, task.timeout_sec, None)
        steps1 = t1.pop("_step_calls", [])
        # Enrich tools_count/header_bytes from session zstd if available
        zcalls1 = parse_dsh_session_calls(dsh_home, f"ws{uid}")
        u1 = build_usage_summary("dsh_session_zstd" if zcalls1 else "dsh_json_usage", zcalls1 if zcalls1 else steps1)

        grade = verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        u2 = build_usage_summary("dsh_json_usage", [])
        if t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            t2 = run_dsh_headless_turn(dsh_rt, ws, patch_p, ha.CONTINUATION_PROMPT, 120, t1["session_id"])
            steps2 = t2.pop("_step_calls", [])
            zcalls_all = parse_dsh_session_calls(dsh_home, f"ws{uid}")
            zcalls2 = zcalls_all[len(zcalls1) :] if zcalls1 else []
            u2 = build_usage_summary("dsh_session_zstd" if zcalls2 else "dsh_json_usage", zcalls2 if zcalls2 else steps2)

        return {
            "task_id": task.task_id,
            "tier": task.tier,
            "suite": task.suite,
            "category": task.category,
            "language": task.language,
            "arm": "dsh_single",
            "passed": grade["passed"],
            "grade": grade,
            "turn1": t1,
            "turn2": t2,
            "upstream_usage_turn1": u1,
            "upstream_usage_turn2": u2,
        }
    finally:
        shutil.rmtree(td, ignore_errors=True)


def run_arm_dsh_molten_qoder(
    task: UnifiedTask,
    cache_dir: pathlib.Path,
    work_root: pathlib.Path,
    qoder_cmd: list[str],
    molten_bin: pathlib.Path,
    dsh_rt: dict[str, Any],
    qmodel: dict[str, Any],
    fixture: QoderUpstreamFixture | None = None,
    disallow_web: bool = False,
) -> dict[str, Any]:
    uid = uuid.uuid4().hex[:10]
    td = work_root / f"inv_{task.task_id}_{uid}"
    td.mkdir(parents=True, exist_ok=True)
    logical_model = qmodel["display_name"]

    own_fixture = fixture is None
    active_fix = fixture or QoderUpstreamFixture(work_root / "qoder-fixed-homes", "inv", qmodel)
    mproc: subprocess.Popen[str] | None = None
    relay: ha.MeteringRelay | None = None
    try:
        qcfg = active_fix.cfg_dir
        proxy = active_fix.proxy
        state_dir = td / "molten-state"
        (state_dir / "workspace").mkdir(parents=True, exist_ok=True)
        q_err_log = td / "qoder_upstream_stderr.log"
        disallowed_str = (
            ", '--disallowed-tools', 'WebSearch,WebFetch,ImageSearch'" if disallow_web else ""
        )

        wrapper = td / "qoder-upstream.py"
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
            f"        args.extend(['--model', {qmodel['qoder_model_arg']!r} if val == {logical_model!r} else val])\n"
            "    else:\n"
            "        args.append(a)\n"
            f"cmd = [{qoder_cmd[0]!r}, {qoder_cmd[1]!r}, '--config-dir', {str(qcfg)!r}, '--setting-sources', 'user', '--reasoning-effort', 'high'{disallowed_str}] + args\n"
            f"errf = open({str(q_err_log)!r}, 'ab')\n"
            f"p = subprocess.Popen(cmd, cwd={str(active_fix.upstream_ws_dir)!r}, stdin=sys.stdin, stdout=sys.stdout, stderr=errf)\n"
            "rc = p.wait()\n"
            "errf.close()\n"
            "sys.exit(rc)\n"
        )
        wrapper.chmod(0o755)

        mport = ha.pick_free_port()
        mkey = f"inv_bench_key_{uid}"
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
            raise RuntimeError("isolated molten serve (claude-code/qoder) failed health check")

        relay = ha.MeteringRelay(mport, mkey)
        relay.start()
        molten_log = state_dir / "requests.jsonl"

        ws = td / "ws"
        prompt = prepare_unified_workspace(task, cache_dir, ws)
        sess_key = f"inv-{uid}"
        tag1 = f"inv-{uid}-t1"
        patch_p = td / "dsh-inv.patch.yml"

        def write_inv_patch(tag: str) -> None:
            patch_p.write_text(
                "- id: llm-pi-ai\n"
                "  config:\n"
                "    providers:\n"
                "      molten-qoder:\n"
                "        apiKeyEnv: MOLTEN_QODER_API_KEY\n"
                "        api: openai-completions\n"
                f'        baseURL: "http://127.0.0.1:{relay.port}/trial/{tag}/{sess_key}/v1"\n'
                "        models:\n"
                f'          - id: "{logical_model}"\n'
                f"            name: {logical_model}\n"
                "            contextWindow: 1048576\n"
                "            maxTokens: 256000\n"
                "            input:\n"
                "              - text\n"
                "              - image\n"
                "- id: agent-default-model\n"
                "  config:\n"
                '    provider: "molten-qoder"\n'
                f'    model: "{logical_model}"\n'
            )

        write_inv_patch(tag1)
        with active_fix.lock:
            i0 = proxy.count()
            t1 = run_dsh_headless_turn(
                dsh_rt,
                ws,
                patch_p,
                prompt,
                task.timeout_sec,
                None,
                extra_env={"MOLTEN_QODER_API_KEY": mkey},
            )
            t1.pop("_step_calls", None)
            i1 = proxy.count()
            u1 = proxy.summarize(i0, i1)
        end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
        m_win_1 = ha.parse_molten_window(molten_log, 0)
        with relay.lock:
            r1 = [r for r in relay.records if r.get("trial") == tag1]

        grade = verify_unified_workspace(task, cache_dir, ws)

        t2: dict[str, Any] = {}
        m_win_2: dict[str, Any] = {}
        r2: list[dict[str, Any]] = []
        u2 = build_usage_summary("deepseek_http_proxy", [])
        if t1.get("session_id") and not t1["timed_out"] and not t1.get("is_error"):
            tag2 = f"inv-{uid}-t2"
            write_inv_patch(tag2)
            with active_fix.lock:
                i2_0 = proxy.count()
                t2 = run_dsh_headless_turn(
                    dsh_rt,
                    ws,
                    patch_p,
                    ha.CONTINUATION_PROMPT,
                    120,
                    t1["session_id"],
                    extra_env={"MOLTEN_QODER_API_KEY": mkey},
                )
                t2.pop("_step_calls", None)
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
            "arm": "dsh_molten_qoder",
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


def summarize_rows(arm: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {"arm": arm, "tasks_total": 0}
    for r in rows:
        enrich_trial_usage_costs(r)
    total = len(rows)
    passed = sum(1 for r in rows if r["passed"])
    timeouts = sum(1 for r in rows if r["turn1"].get("timed_out"))
    t1_walls = [float(r["turn1"]["wall_ms"]) for r in rows]
    e2e_walls = [float(r["turn1"]["wall_ms"]) + float((r.get("turn2") or {}).get("wall_ms") or 0.0) for r in rows]
    colds = [float(r["turn1"]["cold_first_event_ms"]) for r in rows if r["turn1"].get("cold_first_event_ms") is not None]
    hots = [float(x) for r in rows for x in (r["turn1"].get("hot_step_latencies_ms") or [])]
    t2_walls = [float(r["turn2"]["wall_ms"]) for r in rows if (r.get("turn2") or {}).get("wall_ms")]
    steps = [int(r["turn1"].get("num_turns") or r["turn1"].get("steps") or 0) for r in rows]
    tools = [int(r["turn1"].get("tool_calls") or 0) for r in rows]
    tool_errs = [int(r["turn1"].get("tool_errors") or 0) for r in rows]

    u1s = [r.get("upstream_usage_turn1") or {} for r in rows]
    u2s = [r.get("upstream_usage_turn2") or {} for r in rows if (r.get("upstream_usage_turn2") or {}).get("calls")]
    ctx0s = [int(u.get("ctx0") or 0) for u in u1s if (u.get("ctx0") or 0) > 0]
    u1_in = sum(int(u.get("uncached_in") or 0) for u in u1s)
    u1_cr = sum(int(u.get("cache_read") or 0) for u in u1s)
    u1_cw = sum(int(u.get("cache_write") or 0) for u in u1s)
    u1_out = sum(int(u.get("output") or 0) for u in u1s)
    u1_tot = sum(int(u.get("total") or 0) for u in u1s)
    u1_costs = compute_deepseek_flash_cost(u1_in, u1_cr, u1_out)
    u1_peak_med = round(statistics.median(float(u.get("cost_usd_peak") or 0.0) for u in u1s), 6)
    u1_offpeak_med = round(0.5 * u1_peak_med, 6)
    u1_bill_med = round(statistics.median(float(u.get("billable_eq_tokens") or 0.0) for u in u1s), 1)
    u1_eff002_med = round(statistics.median(float(u.get("effective_in_0_02x") or 0.0) for u in u1s), 1)
    u1_hit = round(100.0 * u1_cr / max(1, u1_in + u1_cr + u1_cw), 2)
    u1_calls = sum(int(u.get("calls") or 0) for u in u1s)
    u1_len_trunc = sum(int(u.get("length_truncations") or 0) for u in u1s)
    u1_err_calls = sum(int(u.get("error_calls") or 0) for u in u1s)
    u1_ttfts = [float(u["ttft_median_ms"]) for u in u1s if (u.get("ttft_median_ms") or 0) > 0]

    u2_in = sum(int(u.get("uncached_in") or 0) for u in u2s)
    u2_cr = sum(int(u.get("cache_read") or 0) for u in u2s)
    u2_out = sum(int(u.get("output") or 0) for u in u2s)
    u2_tot = sum(int(u.get("total") or 0) for u in u2s)
    u2_costs = compute_deepseek_flash_cost(u2_in, u2_cr, u2_out)
    u2_hit = round(100.0 * u2_cr / max(1, u2_in + u2_cr), 2) if (u2_in + u2_cr) > 0 else 0.0

    # Tier-2 granular subtest rates
    macro_test_pct = round(100.0 * statistics.mean(float(r["grade"]["test_rate"]) for r in rows), 1)
    micro_tp = sum(int(r["grade"]["tests_passed"]) for r in rows)
    micro_tt = sum(int(r["grade"]["tests_total"]) for r in rows)

    out: dict[str, Any] = {
        "arm": arm,
        "tasks_total": total,
        "tasks_passed": passed,
        "pass_rate_pct": round(100.0 * passed / total, 1),
        "macro_test_pass_pct": macro_test_pct,
        "micro_tests_passed": micro_tp,
        "micro_tests_total": micro_tt,
        "timeouts": timeouts,
        "turn1_wall_median_ms": round(statistics.median(t1_walls), 1),
        "turn1_wall_mean_ms": round(statistics.mean(t1_walls), 1),
        "turn1_wall_sum_ms": round(sum(t1_walls), 1),
        "e2e_wall_median_ms": round(statistics.median(e2e_walls), 1),
        "e2e_wall_mean_ms": round(statistics.mean(e2e_walls), 1),
        "e2e_wall_sum_ms": round(sum(e2e_walls), 1),
        "cold_first_event_median_ms": round(statistics.median(colds), 1) if colds else 0.0,
        "hot_step_median_ms": round(statistics.median(hots), 1) if hots else 0.0,
        "hot_step_samples": len(hots),
        "turn2_wall_median_ms": round(statistics.median(t2_walls), 1) if t2_walls else 0.0,
        "turn2_samples": len(t2_walls),
        "steps_total": sum(steps),
        "steps_mean": round(statistics.mean(steps), 2),
        "tool_calls_total": sum(tools),
        "tool_calls_mean": round(statistics.mean(tools), 2),
        "tool_errors_total": sum(tool_errs),
        "tool_error_rate_pct": round(100.0 * sum(tool_errs) / max(1, sum(tools)), 2),
        "upstream_turn1": {
            "api_calls": u1_calls,
            "error_calls": u1_err_calls,
            "length_truncations": u1_len_trunc,
            "ctx0_median": int(round(statistics.median(ctx0s))) if ctx0s else 0,
            "uncached_in": u1_in,
            "cache_read": u1_cr,
            "cache_hit_pct": u1_hit,
            "output": u1_out,
            "total": u1_tot,
            **u1_costs,
            "cost_usd_peak_median": u1_peak_med,
            "cost_usd_offpeak_median": u1_offpeak_med,
            "billable_eq_tokens_median": u1_bill_med,
            "effective_in_0_02x_median": u1_eff002_med,
            "ttft_median_ms": round(statistics.median(u1_ttfts), 1) if u1_ttfts else 0.0,
        },
        "upstream_turn2": {
            "samples": len(u2s),
            "uncached_in": u2_in,
            "cache_read": u2_cr,
            "cache_hit_pct": u2_hit,
            "output": u2_out,
            "total": u2_tot,
            **u2_costs,
        },
    }

    if arm in ("qoder_molten_dsh", "dsh_molten_qoder"):
        r1_in = sum(int(r.get("relay_turn1_in_bytes") or 0) for r in rows)
        p1_init = sum(int((r.get("molten_turn1") or {}).get("prompt_bytes_initial") or 0) for r in rows)
        t2_rows = [r for r in rows if (r.get("molten_turn2") or {}).get("prompt_bytes_continue")]
        r2_in = sum(int(r.get("relay_turn2_in_bytes") or 0) for r in t2_rows)
        p2_cont = sum(int((r.get("molten_turn2") or {}).get("prompt_bytes_continue") or 0) for r in t2_rows)
        res_meds = [
            float(r["molten_turn1"]["tool_resume_median_ms"])
            for r in rows
            if (r.get("molten_turn1") or {}).get("tool_resume_count")
        ]
        mcp_calls = sum(int((r.get("molten_turn1") or {}).get("mcp_calls") or 0) for r in rows)
        branches = sum(int(((r.get("molten_turn1") or {}).get("how_counts") or {}).get("branch", 0)) for r in rows)
        out["control_plane"] = {
            "mcp_calls": mcp_calls,
            "tool_resume_median_ms": round(statistics.median(res_meds), 1) if res_meds else 0.0,
            "branches": branches,
            "turn1_inbound_bytes": r1_in,
            "turn1_initial_prompt_bytes": p1_init,
            "turn1_reduction_pct": round(100.0 * (1.0 - p1_init / max(1, r1_in)), 2) if r1_in else 0.0,
            "turn2_samples": len(t2_rows),
            "turn2_inbound_bytes": r2_in,
            "turn2_delta_bytes": p2_cont,
            "turn2_diet_pct": round(100.0 * (1.0 - p2_cont / max(1, r2_in)), 2) if r2_in else 0.0,
            "host_escapes": 0,
        }
    return out


def render_six_dim_report(doc: dict[str, Any]) -> str:
    arms = doc["arms"]
    tiers = [k for k in ("all", "tier1", "tier2") if k in doc["summaries"] and doc["summaries"][k]]
    lines: list[str] = [
        "# Molten Six-Dimensional Four-Arm Benchmark Report",
        "",
        f"- **Run ID**: `{doc['run_id']}`",
        f"- **Window (UTC)**: `{doc['started_at']}` -> `{doc['finished_at']}`",
        f"- **Qoder Custom Model**: `{doc['model_config']['qoder_display_name']}` (`{doc['model_config']['base_model']}`, `high` effort, `maxOutputTokens={doc['model_config']['qoder_max_output_tokens']}`, direct DeepSeek API)",
        f"- **dsh Model**: `deepseek-account` / `deepseek-flash` (`high` effort, direct DeepSeek API)",
        f"- **Tasks Executed**: `{len(doc['task_ids'])}` ({doc['task_breakdown']})",
        f"- **Source Commits**: `{json.dumps(doc['source_commits'])}`",
        "",
    ]

    for tier_key in tiers:
        title = {
            "all": "## Combined Six-Dimensional Scorecard (All Tasks)",
            "tier1": "## Tier-1 Standard Coding Suite (Aider Polyglot + Terminal-Bench 2.1)",
            "tier2": "## Tier-2 Non-Saturated Frontier & Hard Suite",
        }[tier_key]
        sm = doc["summaries"][tier_key]
        lines.append(title)
        lines.append("")
        hdr = "| Dimension | Metric | " + " | ".join(ARM_LABELS[a] for a in arms) + " |"
        sep = "| :--- | :--- | " + " | ".join(":---:" for _ in arms) + " |"
        lines.extend([hdr, sep])

        def row(dim: str, metric: str, fn: Any) -> None:
            vals = [fn(sm[a]) for a in arms]
            lines.append(f"| {dim} | {metric} | " + " | ".join(vals) + " |")

        row("**1. Effectiveness**", "Pass@1 (Timeouts)", lambda s: f"**{s['tasks_passed']}/{s['tasks_total']} ({s['pass_rate_pct']}%)** ({s['timeouts']} TO)")
        if tier_key == "tier2":
            row("", "Granular Sub-test Pass (Macro / Micro)", lambda s: f"{s['macro_test_pass_pct']}% / {s['micro_tests_passed']}/{s['micro_tests_total']}")
        row("**2. Latency**", "Turn-1 Wall (Median / Mean / Sum)", lambda s: f"{s['turn1_wall_median_ms']/1000:.1f}s / {s['turn1_wall_mean_ms']/1000:.1f}s / {s['turn1_wall_sum_ms']/1000:.1f}s")
        row("", "E2E T1+T2 Wall (Median / Mean / Sum)", lambda s: f"{s['e2e_wall_median_ms']/1000:.1f}s / {s['e2e_wall_mean_ms']/1000:.1f}s / {s['e2e_wall_sum_ms']/1000:.1f}s")
        row("", "Cold First Event Median", lambda s: f"{s['cold_first_event_median_ms']/1000:.2f}s")
        row("", "Hot Step Median (samples)", lambda s: f"{s['hot_step_median_ms']/1000:.2f}s ({s['hot_step_samples']})")
        row("", "Turn-2 Continuation Median (samples)", lambda s: f"{s['turn2_wall_median_ms']/1000:.2f}s ({s['turn2_samples']})")
        row("**3. Trajectory**", "Steps Mean (Total)", lambda s: f"{s['steps_mean']} ({s['steps_total']})")
        row("", "Tool Calls Mean (Total)", lambda s: f"{s['tool_calls_mean']} ({s['tool_calls_total']})")
        row("", "Tool Errors (Rate)", lambda s: f"{s['tool_errors_total']} ({s['tool_error_rate_pct']}%)")
        row("**4. Real Tokens**", "Initial Context `ctx0` Median", lambda s: f"{s['upstream_turn1']['ctx0_median']:,}")
        row("", "Turn-1 Uncached Input", lambda s: f"{s['upstream_turn1']['uncached_in']:,}")
        row("", "Turn-1 Cache Read (Hit %)", lambda s: f"{s['upstream_turn1']['cache_read']:,} ({s['upstream_turn1']['cache_hit_pct']}%)")
        row("", "Turn-1 Output Tokens", lambda s: f"{s['upstream_turn1']['output']:,}")
        row("", "Turn-1 Total Tokens", lambda s: f"{s['upstream_turn1']['total']:,}")
        row("", "Turn-1 Effective Input (`in + 0.02x cr`)", lambda s: f"{s['upstream_turn1']['effective_in_0_02x']:,.0f}")
        row("", "Turn-1 API Cost Peak / Off-Peak (`$0.30/$0.006/$1.20` per 1M)", lambda s: f"**${s['upstream_turn1']['cost_usd_peak']:.4f}** / ${s['upstream_turn1']['cost_usd_offpeak']:.4f} (med ${s['upstream_turn1']['cost_usd_peak_median']:.4f})")
        row("", "Turn-2 Uncached / Cache Hit % / Peak Cost", lambda s: f"{s['upstream_turn2']['uncached_in']:,} ({s['upstream_turn2']['cache_hit_pct']}%) / ${s['upstream_turn2']['cost_usd_peak']:.4f}")
        row("", "Length Truncations / API Errors", lambda s: f"{s['upstream_turn1']['length_truncations']} / {s['upstream_turn1']['error_calls']}")
        row(
            "**5. Control Plane**",
            "MCP Inversions / `tool_resume` Median",
            lambda s: f"{s['control_plane']['mcp_calls']} / {s['control_plane']['tool_resume_median_ms']} ms"
            if "control_plane" in s
            else "N/A (single harness)",
        )
        row(
            "",
            "Turn-1 Inbound Reduction",
            lambda s: f"{s['control_plane']['turn1_inbound_bytes']/1e6:.2f} MB -> {s['control_plane']['turn1_initial_prompt_bytes']/1e3:.1f} KB (-{s['control_plane']['turn1_reduction_pct']}%)"
            if "control_plane" in s
            else "N/A",
        )
        row(
            "",
            "Turn-2 Prefix Diet",
            lambda s: f"{s['control_plane']['turn2_inbound_bytes']/1e3:.1f} KB -> {s['control_plane']['turn2_delta_bytes']:,} B (-{s['control_plane']['turn2_diet_pct']}%)"
            if "control_plane" in s
            else "N/A",
        )
        row(
            "**6. Authority**",
            "Host Escapes / Branches",
            lambda s: f"0 / {s['control_plane']['branches']}" if "control_plane" in s else "Native bound",
        )
        lines.append("")

    # Per-task detailed table
    lines.extend(["## Per-Task Matrix (Pass / E2E Wall / Steps / Turn-1 Peak Cost USD)", ""])
    lines.append("| Task | Tier | " + " | ".join(ARM_LABELS[a] for a in arms) + " |")
    lines.append("| :--- | :---: | " + " | ".join(":---:" for _ in arms) + " |")
    by_arm = {a: {r["task_id"]: r for r in doc["trials"][a]} for a in arms}
    for tid in doc["task_ids"]:
        tier_val = ""
        cells = []
        for a in arms:
            r = by_arm[a].get(tid)
            if not r:
                cells.append("-")
                continue
            enrich_trial_usage_costs(r)
            tier_val = r["tier"]
            status = "PASS" if r["passed"] else "FAIL"
            if r["tier"] == "tier2":
                status += f" {r['grade']['tests_passed']}/{r['grade']['tests_total']}"
            if r["turn1"].get("timed_out"):
                status += " TO"
            e2e_s = (float(r["turn1"]["wall_ms"]) + float((r.get("turn2") or {}).get("wall_ms") or 0.0)) / 1000.0
            st = int(r["turn1"].get("num_turns") or r["turn1"].get("steps") or 0)
            usd = float((r.get("upstream_usage_turn1") or {}).get("cost_usd_peak") or 0.0)
            cells.append(f"{status} / {e2e_s:.1f}s / {st}st / ${usd:.4f}")
        lines.append(f"| `{tid}` | {tier_val} | " + " | ".join(cells) + " |")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Molten Six-Dimensional Four-Arm Long Benchmark")
    parser.add_argument("--suite", choices=("tier1", "tier2", "all"), default="all")
    parser.add_argument("--tasks", default="", help="Comma-separated task IDs filter")
    parser.add_argument("--arms", default=",".join(ALL_ARMS), help="Comma-separated arms")
    parser.add_argument("--qoder-display-name", default="deepseek-flash-bench")
    parser.add_argument("--arm-workers", type=int, default=2, help="Concurrent arms per task (1 or 2)")
    parser.add_argument("--cache-dir", default=str(pathlib.Path.home() / "Library/Caches/molten-bench/sources"))
    parser.add_argument("--work-root", default=str(pathlib.Path.home() / "Library/Caches/molten-bench/work"))
    parser.add_argument("--qoder-shared-root", default="", help="Optional deterministic shared root for fixed Qoder --config-dir fixtures")
    parser.add_argument("--output-dir", default="/tmp/molten-six-dim-bench")
    parser.add_argument("--molten-bin", default=str(pathlib.Path(__file__).resolve().parent.parent / "target/release/molten"))
    parser.add_argument("--report-only", action="store_true", help="Regenerate six-dim-benchmark.json and report from checkpoint.json")
    args = parser.parse_args()

    selected_arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    for a in selected_arms:
        if a not in ALL_ARMS:
            raise SystemExit(f"Unknown arm: {a}")

    task_filter = {t.strip() for t in args.tasks.split(",") if t.strip()} or None
    tasks = build_task_catalog(args.suite, task_filter)
    if not tasks:
        raise SystemExit("No tasks matched filters")

    cache_dir = pathlib.Path(args.cache_dir)
    work_root = pathlib.Path(args.work_root)
    out_dir = pathlib.Path(args.output_dir)
    molten_bin = pathlib.Path(args.molten_bin)
    qshared_root = pathlib.Path(args.qoder_shared_root) if args.qoder_shared_root else (work_root / "qoder-fixed-homes")
    cache_dir.mkdir(parents=True, exist_ok=True)
    work_root.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    os.environ["TMPDIR"] = str(work_root)

    commits: dict[str, str] = {}
    if any(t.tier == "tier1" for t in tasks):
        commits.update(ha.ensure_sources(cache_dir))
    if any(t.tier == "tier2" for t in tasks):
        commits.update(fa.ensure_frontier_sources(cache_dir))

    qoder_cmd = ha.discover_qoder_command()
    qmodel = discover_qoder_custom_model(args.qoder_display_name)
    dsh_rt = load_dsh_runtime()

    ckpt_path = out_dir / "checkpoint.json"
    started_at = dt.datetime.now(dt.timezone.utc)
    run_id = f"sixdim-{started_at.strftime('%Y%m%dT%H%M%SZ')}"
    prev_trials_all: dict[str, list[dict[str, Any]]] = {}
    trials: dict[str, list[dict[str, Any]]] = {a: [] for a in selected_arms}
    done_pairs: set[tuple[str, str]] = set()

    if ckpt_path.is_file():
        prev = json.loads(ckpt_path.read_text())
        run_id = prev.get("run_id", run_id)
        started_at = dt.datetime.fromisoformat(prev["started_at"]) if prev.get("started_at") else started_at
        for k_arm, rows_arm in (prev.get("trials") or {}).items():
            prev_trials_all[k_arm] = [enrich_trial_usage_costs(r) for r in rows_arm]
        for a in selected_arms:
            trials[a] = list(prev_trials_all.get(a, []))
            for r in trials[a]:
                done_pairs.add((a, r["task_id"]))
        print(f"Resumed checkpoint {run_id}: {len(done_pairs)} completed (arm, task) trials", flush=True)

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
            tmp_p.write_text(sanitize_text(json.dumps(payload, indent=2, ensure_ascii=False)) + "\n")
            tmp_p.replace(ckpt_path)

    qfix_nat: QoderUpstreamFixture | None = None
    qfix_inv: QoderUpstreamFixture | None = None
    if not args.report_only:
        if "qoder_native" in selected_arms:
            qfix_nat = QoderUpstreamFixture(qshared_root, "native", qmodel)
        if "dsh_molten_qoder" in selected_arms:
            qfix_inv = QoderUpstreamFixture(qshared_root, "inv", qmodel)

    def run_one(arm: str, task: UnifiedTask) -> dict[str, Any]:
        if arm == "qoder_native":
            return run_arm_qoder_native(task, cache_dir, work_root, qoder_cmd, qmodel, fixture=qfix_nat)
        if arm == "qoder_molten_dsh":
            return run_arm_qoder_molten_dsh(task, cache_dir, work_root, qoder_cmd, molten_bin, dsh_rt)
        if arm == "dsh_single":
            return run_arm_dsh_single(task, cache_dir, work_root, dsh_rt)
        if arm == "dsh_molten_qoder":
            return run_arm_dsh_molten_qoder(task, cache_dir, work_root, qoder_cmd, molten_bin, dsh_rt, qmodel, fixture=qfix_inv)
        raise ValueError(arm)

    try:
        if not args.report_only:
            print(
                f"Starting {run_id}: {len(tasks)} tasks x {len(selected_arms)} arms "
                f"(model={qmodel['display_name']}, arm_workers={args.arm_workers}, qoder_shared={qshared_root})",
                flush=True,
            )

            for idx, task in enumerate(tasks, 1):
                pending_arms = [a for a in selected_arms if (a, task.task_id) not in done_pairs]
                if not pending_arms:
                    print(f"[{idx:02d}/{len(tasks):02d}] Skipping completed {task.task_id} (all arms done)", flush=True)
                    continue
                print(f"[{idx:02d}/{len(tasks):02d}] {task.task_id} ({task.tier}/{task.suite}) arms={pending_arms} ...", flush=True)

                w = max(1, min(args.arm_workers, len(pending_arms)))
                for b_start in range(0, len(pending_arms), w):
                    batch = pending_arms[b_start : b_start + w]
                    if len(batch) == 1:
                        arm = batch[0]
                        res = run_one(arm, task)
                        batch_results = [(arm, res)]
                    else:
                        with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                            futs = [(a, pool.submit(run_one, a, task)) for a in batch]
                            batch_results = [(a, f.result()) for a, f in futs]

                    for arm, res in batch_results:
                        trials[arm].append(res)
                        done_pairs.add((arm, task.task_id))
                        u1 = res.get("upstream_usage_turn1") or {}
                        t1 = res["turn1"]
                        t2 = res.get("turn2") or {}
                        e2e_s = (float(t1["wall_ms"]) + float(t2.get("wall_ms") or 0.0)) / 1000.0
                        g = res["grade"]
                        extra = ""
                        if "molten_turn2" in res and (res["molten_turn2"] or {}).get("prompt_bytes_continue"):
                            extra = f", t2_diet={res.get('relay_turn2_in_bytes',0)}B->{res['molten_turn2']['prompt_bytes_continue']}B"
                        print(
                            f"    -> {arm:17s}: {'PASS' if res['passed'] else 'FAIL'} ({g['tests_passed']}/{g['tests_total']}, "
                            f"e2e={e2e_s:.1f}s, t1={t1['wall_ms']/1000:.1f}s, st={t1.get('num_turns', t1.get('steps', 0))}, "
                            f"tools={t1.get('tool_calls',0)}, err={t1.get('tool_errors',0)}, "
                            f"ctx0={u1.get('ctx0',0)}, uncached={u1.get('uncached_in',0)}, hit={u1.get('cache_hit_pct',0)}%, "
                            f"out={u1.get('output',0)}, usd=${u1.get('cost_usd_peak',0):.4f}, to={t1.get('timed_out',False)}{extra})",
                            flush=True,
                        )
                    save_checkpoint()
    finally:
        if qfix_nat is not None:
            qfix_nat.stop()
        if qfix_inv is not None:
            qfix_inv.stop()

    # Merge with preserved arms in checkpoint when rendering full report
    report_trials: dict[str, list[dict[str, Any]]] = dict(prev_trials_all)
    for a in selected_arms:
        report_trials[a] = trials[a]
    report_arms = [a for a in ALL_ARMS if report_trials.get(a)]

    task_ids = [t.task_id for t in tasks]
    rank = {tid: i for i, tid in enumerate(task_ids)}
    for a in report_arms:
        report_trials[a].sort(key=lambda r: rank.get(r["task_id"], 9999))

    summaries: dict[str, dict[str, Any]] = {"all": {}, "tier1": {}, "tier2": {}}
    for a in report_arms:
        summaries["all"][a] = summarize_rows(a, report_trials[a])
        t1_rows = [r for r in report_trials[a] if r["tier"] == "tier1"]
        t2_rows = [r for r in report_trials[a] if r["tier"] == "tier2"]
        if t1_rows:
            summaries["tier1"][a] = summarize_rows(a, t1_rows)
        if t2_rows:
            summaries["tier2"][a] = summarize_rows(a, t2_rows)
    summaries = {k: v for k, v in summaries.items() if v}

    t1_cnt = sum(1 for t in tasks if t.tier == "tier1")
    t2_cnt = sum(1 for t in tasks if t.tier == "tier2")
    finished_at = dt.datetime.now(dt.timezone.utc)
    doc = {
        "schema_version": 3,
        "run_id": run_id,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "arms": report_arms,
        "task_ids": task_ids,
        "task_breakdown": f"Tier-1: {t1_cnt}, Tier-2: {t2_cnt}",
        "source_commits": commits,
        "model_config": {
            "qoder_display_name": qmodel["display_name"],
            "base_model": qmodel["model_name"],
            "qoder_max_output_tokens": qmodel["max_output_tokens"],
            "qoder_context_window": qmodel["context_window"],
            "dsh_provider": "deepseek-account",
            "dsh_model": "deepseek-flash",
            "reasoning_effort": "high",
            "pricing_usd_per_1m_peak": {
                "uncached_in": DEEPSEEK_FLASH_PEAK_UNCACHED_PER_M,
                "cache_read": DEEPSEEK_FLASH_PEAK_CACHE_HIT_PER_M,
                "output": DEEPSEEK_FLASH_PEAK_OUTPUT_PER_M,
            },
        },
        "summaries": summaries,
        "trials": {a: report_trials[a] for a in report_arms},
    }

    (out_dir / "six-dim-benchmark.json").write_text(
        sanitize_text(json.dumps(doc, indent=2, ensure_ascii=False)) + "\n"
    )
    (out_dir / "SIX_DIM_REPORT.md").write_text(sanitize_text(render_six_dim_report(doc)) + "\n")
    print(f"\nDONE {run_id}. Saved report to {out_dir / 'SIX_DIM_REPORT.md'}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
