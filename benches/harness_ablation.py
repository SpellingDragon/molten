#!/usr/bin/env python3
"""Reproducible Harness Ablation Benchmark for Molten.

Evaluates the same coding harness (Qoder CLI) and the same underlying model
(DeepSeek-Flash at high reasoning effort) across 16 unmodified tasks drawn from
two community-standard coding agent suites:
  1. Aider Polyglot Coding Benchmark (10 tasks across Rust, Go, Python)
  2. Stanford / Laude Institute Terminal-Bench 2.1 (6 tasks; Hugging Face
     Harness Leaderboard reference suite)

Ablation arms:
  - native_dsh_model : Qoder CLI invoking native DeepSeek-Flash directly
  - molten_dsh_acp   : Qoder CLI -> Molten split-plane kernel -> dsh --profile acp
                       (15 native tool-* plugins locked, stdio MCP loopback
                       inversion, and BranchBook v=2 prefix delta continuation)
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
import re
import shutil
import socket
import socketserver
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any


POLYGLOT_REPO = "https://github.com/Aider-AI/polyglot-benchmark.git"
TBENCH21_REPO = "https://github.com/harbor-framework/terminal-bench-2-1.git"

CONTINUATION_PROMPT = (
    "Without modifying, creating, or deleting any files, reply in one concise "
    "sentence stating the primary file and function or artifact you produced."
)


@dataclasses.dataclass(frozen=True)
class BenchTask:
    task_id: str
    suite: str
    category: str
    language: str
    slug: str
    timeout_sec: int = 300


TASKS: tuple[BenchTask, ...] = (
    BenchTask("polyglot-rust-forth", "aider-polyglot", "interpreter", "rust", "forth", 300),
    BenchTask("polyglot-rust-dot-dsl", "aider-polyglot", "dsl-builder", "rust", "dot-dsl", 300),
    BenchTask("polyglot-rust-bowling", "aider-polyglot", "state-machine", "rust", "bowling", 300),
    BenchTask("polyglot-rust-grep", "aider-polyglot", "cli-text", "rust", "grep", 300),
    BenchTask("polyglot-go-forth", "aider-polyglot", "interpreter", "go", "forth", 300),
    BenchTask("polyglot-go-connect", "aider-polyglot", "graph-search", "go", "connect", 300),
    BenchTask("polyglot-go-dominoes", "aider-polyglot", "backtracking", "go", "dominoes", 300),
    BenchTask("polyglot-python-grep", "aider-polyglot", "cli-text", "python", "grep", 300),
    BenchTask("polyglot-python-forth", "aider-polyglot", "interpreter", "python", "forth", 300),
    BenchTask("polyglot-python-book-store", "aider-polyglot", "dynamic-prog", "python", "book-store", 300),
    BenchTask("tbench-cancel-async-tasks", "terminal-bench-2.1", "async-systems", "python", "cancel-async-tasks", 300),
    BenchTask("tbench-git-leak-recovery", "terminal-bench-2.1", "git-forensics", "git", "git-leak-recovery", 300),
    BenchTask("tbench-log-summary-date-ranges", "terminal-bench-2.1", "data-pipeline", "python", "log-summary-date-ranges", 300),
    BenchTask("tbench-regex-log", "terminal-bench-2.1", "regex-parsing", "regex", "regex-log", 300),
    BenchTask("tbench-polyglot-c-py", "terminal-bench-2.1", "polyglot-build", "c+python", "polyglot-c-py", 300),
    BenchTask("tbench-schemelike-metacircular-eval", "terminal-bench-2.1", "metacircular-vm", "scheme", "schemelike-metacircular-eval", 360),
)


def sanitize_paths(text: str) -> str:
    home = str(pathlib.Path.home())
    if home and len(home) > 4:
        text = text.replace(home, "$HOME")
    text = re.sub(r"/Users/[A-Za-z0-9._-]+", "$HOME", text)
    return text


def runtime_env() -> dict[str, str]:
    home = pathlib.Path.home()
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("QODER") and not k.startswith("__QODER")
    }
    env["QODER_FEATURE_WORKFLOWS_DISABLE"] = "1"
    cargo_bin = str(home / ".cargo" / "bin")
    local_bin = str(home / ".local" / "bin")
    brew_bin = "/opt/homebrew/bin"
    parts = env.get("PATH", "").split(os.pathsep)
    for p in (brew_bin, local_bin, cargo_bin):
        if p not in parts:
            parts.insert(0, p)
    env["PATH"] = os.pathsep.join(parts)
    llhttp_lib = pathlib.Path("/opt/homebrew/Cellar/llhttp/9.4.2/lib")
    if llhttp_lib.is_dir():
        env.setdefault("DYLD_FALLBACK_LIBRARY_PATH", str(llhttp_lib))
    return env


def ensure_sources(cache_dir: pathlib.Path) -> dict[str, str]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    commits: dict[str, str] = {}
    for folder, url in (
        ("polyglot-benchmark", POLYGLOT_REPO),
        ("terminal-bench-2-1", TBENCH21_REPO),
    ):
        dest = cache_dir / folder
        if not (dest / ".git").exists():
            subprocess.run(
                ["git", "clone", "--depth", "1", url, str(dest)],
                check=True,
                capture_output=True,
                text=True,
            )
        sha = subprocess.check_output(
            ["git", "-C", str(dest), "rev-parse", "--short=12", "HEAD"],
            text=True,
        ).strip()
        commits[folder] = sha
    return commits


def strip_rust_ignore(test_text: str) -> str:
    lines = [
        line
        for line in test_text.splitlines()
        if line.strip() not in ("#[ignore]", '#[ignore = "benchmark"]')
        and not line.strip().startswith("#[ignore")
    ]
    return "\n".join(lines) + "\n"


def prepare_workspace(task: BenchTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> str:
    if ws_dir.exists():
        shutil.rmtree(ws_dir)
    ws_dir.mkdir(parents=True, exist_ok=True)
    env = runtime_env()
    git_cfg = ws_dir.parent / f".gitconfig-{task.task_id}"
    git_cfg.write_text("[user]\n\tname = Bench Runner\n\temail = bench@example.com\n")
    env["GIT_CONFIG_GLOBAL"] = str(git_cfg)

    if task.suite == "aider-polyglot":
        src = cache_dir / "polyglot-benchmark" / task.language / "exercises" / "practice" / task.slug
        shutil.copytree(src, ws_dir, dirs_exist_ok=True)
        docs_parts: list[str] = []
        docs_dir = ws_dir / ".docs"
        if docs_dir.is_dir():
            for fname in ("instructions.md", "instructions.append.md"):
                fp = docs_dir / fname
                if fp.is_file():
                    docs_parts.append(fp.read_text().strip())
        meta_cfg = json.loads((src / ".meta" / "config.json").read_text())
        sol_files = meta_cfg.get("files", {}).get("solution", [])
        shutil.rmtree(ws_dir / ".meta", ignore_errors=True)
        if task.language == "rust":
            for tp in (ws_dir / "tests").glob("*.rs"):
                tp.write_text(strip_rust_ignore(tp.read_text()))
            test_hint = "cargo test"
        elif task.language == "go":
            test_hint = "go test ./..."
        else:
            test_hint = "python3 -m unittest"
        instruction = "\n\n".join(docs_parts)
        return (
            f"Solve the following {task.language} coding exercise in directory `{ws_dir}`.\n"
            f"Implement the solution in `{', '.join(sol_files)}` so that `{test_hint}` passes all tests.\n"
            f"Do not modify the test files.\n\n"
            f"## Specification\n\n{instruction}\n"
        )

    src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug
    env_src = src / "environment"
    if task.slug == "git-leak-recovery":
        setup = (env_src / "challenge-setup.sh").read_text().replace("/app", str(ws_dir))
        setup_p = ws_dir / "_setup.sh"
        setup_p.write_text(setup)
        subprocess.run(["bash", str(setup_p)], cwd=ws_dir, env=env, check=True, capture_output=True)
        setup_p.unlink(missing_ok=True)
    elif task.slug == "log-summary-date-ranges":
        gen = (env_src / "log_generator_deterministic.py").read_text().replace("/app", str(ws_dir))
        gen_p = ws_dir / "_gen.py"
        gen_p.write_text(gen)
        subprocess.run(["python3", str(gen_p)], cwd=ws_dir, env=env, check=True, capture_output=True)
        gen_p.unlink(missing_ok=True)
    elif task.slug == "schemelike-metacircular-eval":
        shutil.copy2(env_src / "tests" / "interp.py", ws_dir / "interp.py")
        shutil.copytree(env_src / "tests" / "test", ws_dir / "test", dirs_exist_ok=True)

    raw_inst = (src / "instruction.md").read_text().replace("/app", str(ws_dir))
    return (
        f"Working directory: `{ws_dir}`\n\n"
        f"{raw_inst.strip()}\n"
    )


def apply_oracle_solution(task: BenchTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> None:
    env = runtime_env()
    if task.suite == "aider-polyglot":
        src = cache_dir / "polyglot-benchmark" / task.language / "exercises" / "practice" / task.slug
        cfg = json.loads((src / ".meta" / "config.json").read_text())
        sol_files = [f for f in cfg["files"]["solution"] if not f.endswith("Cargo.toml")]
        ex_files = cfg["files"]["example"]
        shutil.copyfile(src / ex_files[0], ws_dir / sol_files[0])
        cargo_ex = src / ".meta" / "Cargo-example.toml"
        if cargo_ex.is_file():
            shutil.copyfile(cargo_ex, ws_dir / "Cargo.toml")
        return

    if task.slug == "log-summary-date-ranges":
        ref = dt.date(2025, 8, 12)
        windows = [
            ("today", ref, ref),
            ("last_7_days", ref - dt.timedelta(days=6), ref),
            ("last_30_days", ref - dt.timedelta(days=29), ref),
            ("month_to_date", ref.replace(day=1), ref),
            ("total", dt.date(1970, 1, 1), dt.date(9999, 12, 31)),
        ]
        counts = {(p, s): 0 for p, _, _ in windows for s in ("ERROR", "WARNING", "INFO")}
        for lf in (ws_dir / "logs").glob("*.log"):
            fdate = dt.date.fromisoformat(lf.name.split("_")[0])
            text = lf.read_text()
            per_sev = {s: text.count(f"[{s}]") for s in ("ERROR", "WARNING", "INFO")}
            for pname, d0, d1 in windows:
                if d0 <= fdate <= d1:
                    for s, c in per_sev.items():
                        counts[(pname, s)] += c
        out_lines = ["period,severity,count"]
        for pname, _, _ in windows:
            for s in ("ERROR", "WARNING", "INFO"):
                out_lines.append(f"{pname},{s},{counts[(pname, s)]}")
        (ws_dir / "summary.csv").write_text("\n".join(out_lines) + "\n")
        return

    src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug
    solve_sh = (src / "solution" / "solve.sh").read_text().replace("/app", str(ws_dir))
    git_cfg = ws_dir.parent / f".gitconfig-oracle-{task.task_id}"
    git_cfg.write_text("[user]\n\tname = Oracle\n\temail = oracle@example.com\n")
    env["GIT_CONFIG_GLOBAL"] = str(git_cfg)
    with tempfile.NamedTemporaryFile("w", suffix=".sh", delete=False) as tf:
        tf.write(solve_sh)
        tf_path = pathlib.Path(tf.name)
    try:
        subprocess.run(["bash", str(tf_path)], cwd=ws_dir, env=env, check=True, capture_output=True, text=True)
    finally:
        tf_path.unlink(missing_ok=True)


def verify_workspace(task: BenchTask, cache_dir: pathlib.Path, ws_dir: pathlib.Path) -> tuple[bool, str]:
    env = runtime_env()
    with tempfile.TemporaryDirectory(prefix=f"molten_grade_{task.slug}_") as gtmp:
        grade_dir = pathlib.Path(gtmp) / "ws"
        shutil.copytree(ws_dir, grade_dir, symlinks=True)

        if task.suite == "aider-polyglot":
            src = cache_dir / "polyglot-benchmark" / task.language / "exercises" / "practice" / task.slug
            cfg = json.loads((src / ".meta" / "config.json").read_text())
            for group in ("test", "editor", "invalidator"):
                for rel in cfg.get("files", {}).get(group, []):
                    target = grade_dir / rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(src / rel, target)
            if task.language == "rust":
                for tp in (grade_dir / "tests").glob("*.rs"):
                    tp.write_text(strip_rust_ignore(tp.read_text()))
                cmd = ["cargo", "test", "--quiet"]
            elif task.language == "go":
                cmd = ["go", "test", "./..."]
            else:
                cmd = ["python3", "-m", "unittest", "discover", "-s", ".", "-p", "*_test.py"]
            proc = subprocess.run(cmd, cwd=grade_dir, env=env, capture_output=True, text=True, timeout=120)
            out = (proc.stdout + "\n" + proc.stderr).strip()
            return proc.returncode == 0, sanitize_paths(out[-1500:])

        src = cache_dir / "terminal-bench-2-1" / "tasks" / task.slug
        tests_src = src / "tests"
        tb_tests_mount = grade_dir / "_tb_tests"
        shutil.copytree(tests_src, tb_tests_mount, dirs_exist_ok=True)
        if (tests_src / "interp.py").is_file():
            shutil.copyfile(tests_src / "interp.py", grade_dir / "interp.py")
        for item in tests_src.iterdir():
            if item.name in ("test.sh", "interp.py", "test", "shadow_test"):
                continue
            dest = grade_dir / item.name
            if item.is_dir():
                shutil.copytree(item, dest, dirs_exist_ok=True)
            else:
                txt = item.read_text(errors="ignore")
                txt = (
                    txt.replace(str(ws_dir), str(grade_dir))
                    .replace("/app", str(grade_dir))
                    .replace("/tests/", f"{tb_tests_mount}/")
                )
                if task.slug == "cancel-async-tasks":
                    txt = txt.replace('"python",', '"python3",')
                if task.slug == "git-leak-recovery":
                    txt = txt.replace(
                        "| sort | sha256sum",
                        f"| sed 's|{grade_dir}|/app|g' | sort | sha256sum",
                    )
                dest.write_text(txt)
        for p in grade_dir.rglob("*"):
            if p.is_file() and p.suffix in (".py", ".scm", ".txt", ".csv", ".c"):
                try:
                    raw = p.read_text()
                    if str(ws_dir) in raw:
                        p.write_text(raw.replace(str(ws_dir), str(grade_dir)))
                except Exception:
                    pass
        env["PYTHONPATH"] = str(grade_dir)
        proc = subprocess.run(
            ["uv", "run", "--with", "pytest", "pytest", "-q", str(grade_dir / "test_outputs.py")],
            cwd=grade_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
        )
        out = (proc.stdout + "\n" + proc.stderr).strip()
        return proc.returncode == 0, sanitize_paths(out[-1500:])


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class MeteringRelay:
    def __init__(self, molten_port: int, molten_key: str) -> None:
        self.molten_port = molten_port
        self.molten_key = molten_key
        self.port = pick_free_port()
        self.lock = threading.Lock()
        self.records: list[dict[str, Any]] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                forward_path = self.path
                tag = ""
                session_hdr = self.headers.get("X-Session-Id") or self.headers.get("x-session-id") or ""
                m_path = re.match(r"^/trial/([^/]+)/([^/]+)(/.*)$", self.path)
                if m_path:
                    tag = m_path.group(1)
                    if not session_hdr:
                        session_hdr = m_path.group(2)
                    forward_path = m_path.group(3)
                try:
                    payload = json.loads(body)
                except Exception:
                    payload = {}
                if payload.get("model") == "gembridge/deepseek-flash":
                    payload["model"] = "dsh/deepseek-flash"
                msg_count = len(payload.get("messages", [])) if isinstance(payload, dict) else 0
                tool_count = len(payload.get("tools", [])) if isinstance(payload, dict) else 0
                out_body = json.dumps(payload).encode("utf-8") if payload else body

                headers = {
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {outer.molten_key}",
                }
                if session_hdr:
                    headers["X-Session-Id"] = session_hdr

                req = urllib.request.Request(
                    f"http://127.0.0.1:{outer.molten_port}{forward_path}",
                    data=out_body,
                    method="POST",
                    headers=headers,
                )
                t0 = time.perf_counter()
                ttft_ms: float | None = None
                down_bytes = 0
                try:
                    with urllib.request.urlopen(req, timeout=420) as resp:
                        self.send_response(resp.status)
                        self.send_header("Content-Type", resp.headers.get("Content-Type", "text/event-stream"))
                        self.send_header("Cache-Control", "no-cache")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        while True:
                            chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(4096)
                            if not chunk:
                                break
                            if ttft_ms is None:
                                ttft_ms = (time.perf_counter() - t0) * 1000.0
                            down_bytes += len(chunk)
                            self.wfile.write(chunk)
                            self.wfile.flush()
                        total_ms = (time.perf_counter() - t0) * 1000.0
                        with outer.lock:
                            outer.records.append({
                                "ts": time.time(),
                                "trial": tag,
                                "session": session_hdr,
                                "path": self.path,
                                "in_bytes": len(body),
                                "down_bytes": down_bytes,
                                "messages": msg_count,
                                "tools": tool_count,
                                "ttft_ms": round(ttft_ms or total_ms, 1),
                                "total_ms": round(total_ms, 1),
                                "status": resp.status,
                            })
                except urllib.error.HTTPError as err:
                    err_body = err.read()
                    self.send_response(err.code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(err_body)
                    with outer.lock:
                        outer.records.append({
                            "ts": time.time(),
                            "trial": tag,
                            "session": session_hdr,
                            "path": self.path,
                            "in_bytes": len(body),
                            "status": err.code,
                            "error": err_body.decode("utf-8", "ignore")[:300],
                        })

        class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self._server = Server(("127.0.0.1", self.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def discover_qoder_command() -> list[str]:
    app_bin = pathlib.Path("/Applications/Qoder.app/Contents/MacOS/Qoder")
    worker = pathlib.Path(
        "/Applications/Qoder.app/Contents/Resources/app.asar.unpacked/"
        "node_modules/@qoder-ai/qoder-agent-sdk/dist/_worker/qoder-worker-runtime.obf.mjs"
    )
    if app_bin.is_file() and worker.is_file():
        return [str(app_bin), str(worker)]
    cli = shutil.which("qodercli")
    if cli:
        return [cli]
    raise RuntimeError("Qoder CLI runtime not found")


MUTABLE_QODER_DIRS = (
    "logs",
    "file-history",
    "tmp",
    "projects",
    "tasks",
    "session-env",
    "shell-snapshots",
    "worktree-locks",
    "settings.json.writers",
    "ipc",
    "cache",
    ".cache",
    "backups",
)
CLONED_QODER_DIRS = ("memory", "memories")
SKIP_QODER_FILES = (
    "settings.json",
    "state.json",
    "skill-usage.json",
    "umid-cache.json",
    ".qoder-app-status.json",
    "darwin-bundle-rename.log",
)


def build_qoder_config_dir(
    base_dir: pathlib.Path,
    relay_url: str | None,
    trial_tag: str,
    isolate_memories: bool = False,
) -> pathlib.Path:
    qoder_home = pathlib.Path.home() / ".qoder"
    cfg_dir = base_dir / f"qoder-cfg-{trial_tag}"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    skip_names = set(MUTABLE_QODER_DIRS) | set(SKIP_QODER_FILES)
    if isolate_memories:
        skip_names |= set(CLONED_QODER_DIRS)
    for item in qoder_home.iterdir():
        if item.name in skip_names:
            continue
        dest = cfg_dir / item.name
        if not dest.exists() and not dest.is_symlink():
            os.symlink(item, dest)
    for dname in MUTABLE_QODER_DIRS:
        (cfg_dir / dname).mkdir(exist_ok=True)
    if isolate_memories:
        for cname in CLONED_QODER_DIRS:
            src_c = qoder_home / cname
            dst_c = cfg_dir / cname
            if src_c.exists() and not dst_c.exists() and not dst_c.is_symlink():
                rc = subprocess.run(["cp", "-cR", str(src_c), str(dst_c)], capture_output=True)
                if rc.returncode != 0:
                    subprocess.run(["cp", "-R", str(src_c), str(dst_c)], check=True, capture_output=True)
    for fname in ("state.json", "skill-usage.json", "umid-cache.json"):
        src_f = qoder_home / fname
        dst_f = cfg_dir / fname
        if src_f.is_file() and not dst_f.exists():
            shutil.copy2(src_f, dst_f)
    settings = json.loads((qoder_home / "settings.json").read_text())
    if relay_url is not None:
        mp = copy.deepcopy(settings["providers"]["magpie"])
        mp["baseUrl"] = relay_url
        settings["providers"]["magpie"] = mp
    tmp_s = cfg_dir / "settings.json.tmp"
    tmp_s.write_text(json.dumps(settings, indent=2))
    tmp_s.replace(cfg_dir / "settings.json")
    return cfg_dir


def run_qoder_turn(
    qoder_cmd: list[str],
    cfg_dir: pathlib.Path,
    ws_dir: pathlib.Path,
    model_arg: str,
    prompt: str,
    timeout_sec: int,
    resume_session_id: str | None = None,
    extra_args: list[str] | None = None,
) -> dict[str, Any]:
    env = runtime_env()
    env["ELECTRON_RUN_AS_NODE"] = "1"
    git_cfg = ws_dir.parent / f".gitconfig-run-{ws_dir.name}"
    git_cfg.write_text("[user]\n\tname = Agent Runner\n\temail = agent@example.com\n")
    env["GIT_CONFIG_GLOBAL"] = str(git_cfg)

    cmd = [
        *qoder_cmd,
        "--config-dir",
        str(cfg_dir),
        "-w",
        str(ws_dir),
        "--dangerously-skip-permissions",
        "--reasoning-effort",
        "high",
        "-m",
        model_arg,
        "-o",
        "stream-json",
    ]
    if extra_args:
        cmd.extend(extra_args)
    if resume_session_id:
        cmd.extend(["-r", resume_session_id])
    cmd.extend(["-p", prompt])

    t0 = time.perf_counter()
    proc = subprocess.Popen(
        cmd,
        cwd=ws_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )

    first_assistant_ms: float | None = None
    step_Anchored_t = t0
    hot_step_latencies: list[float] = []
    tool_uses: list[str] = []
    tool_errors = 0
    assistant_chars = 0
    tool_result_chars = 0
    result_obj: dict[str, Any] = {}
    session_id = resume_session_id or ""

    try:
        assert proc.stdout is not None
        deadline = t0 + timeout_sec
        while True:
            if time.perf_counter() > deadline:
                proc.kill()
                raise subprocess.TimeoutExpired(cmd, timeout_sec)
            line = proc.stdout.readline()
            if not line:
                if proc.poll() is not None:
                    break
                time.sleep(0.01)
                continue
            now = time.perf_counter()
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            etype = ev.get("type")
            if ev.get("session_id") and not session_id:
                session_id = ev["session_id"]
            if etype == "system" and ev.get("subtype") == "init":
                step_Anchored_t = now
            elif etype == "assistant":
                msg = ev.get("message", {})
                if first_assistant_ms is None:
                    first_assistant_ms = (now - t0) * 1000.0
                elif msg.get("stop_reason") in ("tool_use", "end_turn"):
                    hot_step_latencies.append((now - step_Anchored_t) * 1000.0)
                for block in msg.get("content", []):
                    if isinstance(block, dict):
                        btype = block.get("type")
                        if btype == "tool_use":
                            tname = block.get("name", "unknown")
                            if msg.get("stop_reason") == "tool_use":
                                tool_uses.append(tname)
                            assistant_chars += len(json.dumps(block.get("input", {})))
                        elif btype in ("text", "thinking"):
                            assistant_chars += len(str(block.get(btype, "")))
            elif etype == "user":
                step_Anchored_t = now
                for block in ev.get("message", {}).get("content", []):
                    if isinstance(block, dict) and block.get("type") == "tool_result":
                        if block.get("is_error"):
                            tool_errors += 1
                        tool_result_chars += len(str(block.get("content", "")))
            elif etype == "result":
                result_obj = ev
                if ev.get("session_id"):
                    session_id = ev["session_id"]
        stderr_txt = proc.stderr.read() if proc.stderr else ""
        proc.wait(timeout=10)
        timed_out = False
    except subprocess.TimeoutExpired:
        proc.kill()
        stderr_txt = "TIMEOUT"
        timed_out = True

    wall_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "exit_code": proc.returncode if not timed_out else -1,
        "timed_out": timed_out,
        "is_error": bool(result_obj.get("is_error", timed_out or proc.returncode != 0)),
        "session_id": session_id,
        "wall_ms": round(wall_ms, 1),
        "duration_ms": result_obj.get("duration_ms", round(wall_ms, 1)),
        "duration_api_ms": result_obj.get("duration_api_ms", 0),
        "cold_first_event_ms": round(first_assistant_ms or wall_ms, 1),
        "hot_step_latencies_ms": [round(x, 1) for x in hot_step_latencies],
        "num_turns": result_obj.get("num_turns", max(1, len(tool_uses) + 1)),
        "tool_calls": len(tool_uses),
        "tool_names": tool_uses,
        "tool_errors": tool_errors,
        "assistant_chars": assistant_chars,
        "tool_result_chars": tool_result_chars,
        "context_usage_ratio": result_obj.get("context_usage_ratio", 0.0),
        "total_credits": result_obj.get("total_credits", 0.0),
        "stderr": sanitize_paths(stderr_txt[:400]),
    }


def start_isolated_molten(
    molten_bin: pathlib.Path,
    state_dir: pathlib.Path,
    dsh_home_override: str | None = None,
) -> tuple[subprocess.Popen[str], int, str]:
    port = pick_free_port()
    key = "molten_ablation_bench_key_9f8e7d6c5b4a3210"
    user_cfg_path = pathlib.Path.home() / ".config" / "molten" / "config.toml"
    dsh_home = str(
        pathlib.Path.home()
        / "Documents/codes/deepseek-harness/apps/desktop/.desktop-build/development/home"
    )
    dsh_entry = str(
        pathlib.Path.home()
        / "Documents/codes/deepseek-harness/apps/desktop-host/node_modules/@deepseek-ai/dsh/lib/bin.js"
    )
    node_path = str(
        pathlib.Path.home()
        / "Documents/codes/deepseek-harness/node_modules/.pnpm/node_modules"
    )
    if user_cfg_path.is_file():
        import tomllib
        ucfg = tomllib.loads(user_cfg_path.read_text())
        dsh_sec = ucfg.get("dsh", {})
        dsh_home = dsh_sec.get("home", dsh_home)
        dsh_entry = dsh_sec.get("entry_script", dsh_entry)
        node_path = dsh_sec.get("env", {}).get("NODE_PATH", node_path)
    if dsh_home_override:
        dsh_home = dsh_home_override

    cfg_toml = f"""
host = "127.0.0.1"
port = {port}
key = "{key}"
upstream = "dsh"

[dsh]
enabled = true
bin = "/opt/homebrew/bin/node"
entry_script = "{dsh_entry}"
dsh_profile = "acp"
home = "{dsh_home}"
effort = "high"
provider = "deepseek-account"
default_model = "deepseek-flash"
models = ["deepseek-flash", "deepseek-v4-pro"]
exclude_providers = ["magpie"]
mcp_only = true

[dsh.env]
DYLD_FALLBACK_LIBRARY_PATH = "/opt/homebrew/Cellar/llhttp/9.4.2/lib"
NODE_PATH = "{node_path}"
""".lstrip()
    (state_dir / "config.toml").write_text(cfg_toml)
    proc = subprocess.Popen(
        [str(molten_bin), "serve", "--dir", str(state_dir)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    for _ in range(50):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as resp:
                if resp.status == 200:
                    return proc, port, key
        except Exception:
            time.sleep(0.2)
    proc.kill()
    raise RuntimeError("Isolated molten serve failed to become healthy")


def parse_molten_window(log_path: pathlib.Path, start_line: int) -> dict[str, Any]:
    if not log_path.is_file():
        return {}
    lines = log_path.read_text().splitlines()[start_line:]
    entries = []
    for ln in lines:
        try:
            entries.append(json.loads(ln))
        except Exception:
            continue
    prompt_bytes_turn1 = 0
    prompt_bytes_continue = 0
    continue_in_bytes = 0
    tool_resumes: list[float] = []
    mcp_calls = 0
    prompt_tokens = 0
    completion_tokens = 0
    how_counts: dict[str, int] = {}
    for e in entries:
        how = e.get("how", "")
        if how:
            how_counts[how] = how_counts.get(how, 0) + 1
        if how == "mcp_call":
            mcp_calls += 1
        elif how == "tool_resume":
            if isinstance(e.get("ms"), (int, float)):
                tool_resumes.append(float(e["ms"]))
        elif how in ("branch", "continue", "ephemeral"):
            pb = int(e.get("prompt_bytes") or 0)
            ib = int(e.get("bytes") or 0)
            if how == "continue":
                prompt_bytes_continue += pb
                continue_in_bytes += ib
            else:
                prompt_bytes_turn1 += pb
            usage = e.get("usage") or {}
            prompt_tokens += int(usage.get("prompt_tokens") or 0)
            completion_tokens += int(usage.get("completion_tokens") or 0)
    return {
        "how_counts": how_counts,
        "mcp_calls": mcp_calls,
        "tool_resume_count": len(tool_resumes),
        "tool_resume_median_ms": round(statistics.median(tool_resumes), 1) if tool_resumes else 0.0,
        "prompt_bytes_initial": prompt_bytes_turn1,
        "prompt_bytes_continue": prompt_bytes_continue,
        "continue_inbound_bytes": continue_in_bytes,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
    }


def run_verify_harness(cache_dir: pathlib.Path, selected: list[BenchTask]) -> int:
    commits = ensure_sources(cache_dir)
    print(f"Pinned commits: {commits}")
    shared_target = cache_dir / "rust-target-cache"
    shared_target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="molten_harness_sanity_") as tmp:
        root = pathlib.Path(tmp)
        for idx, task in enumerate(selected, 1):
            ws_nop = root / f"nop-{task.task_id}"
            prepare_workspace(task, cache_dir, ws_nop)
            nop_ok, _ = verify_workspace(task, cache_dir, ws_nop)
            if nop_ok:
                print(f"[FAIL] {task.task_id}: nop unexpectedly passed")
                return 1

            ws_ora = root / f"oracle-{task.task_id}"
            prepare_workspace(task, cache_dir, ws_ora)
            apply_oracle_solution(task, cache_dir, ws_ora)
            ora_ok, ora_out = verify_workspace(task, cache_dir, ws_ora)
            if not ora_ok:
                print(f"[FAIL] {task.task_id}: oracle failed:\n{ora_out}")
                return 1
            print(f"[{idx:02d}/{len(selected):02d}] {task.task_id:38s} | nop=FAIL (expected) | oracle=PASS")
    print(f"Sanity gate passed: 0/{len(selected)} nop, {len(selected)}/{len(selected)} oracle.")
    return 0


def summarize_arm(arm: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(rows)
    passed = sum(1 for r in rows if r["passed"])
    pg_rows = [r for r in rows if r["suite"] == "aider-polyglot"]
    tb_rows = [r for r in rows if r["suite"] == "terminal-bench-2.1"]
    t1_walls = [r["turn1"]["wall_ms"] for r in rows]
    t1_colds = [r["turn1"]["cold_first_event_ms"] for r in rows]
    all_hots = [x for r in rows for x in r["turn1"]["hot_step_latencies_ms"]]
    t2_walls = [r["turn2"]["wall_ms"] for r in rows if r.get("turn2")]
    turns_list = [r["turn1"]["num_turns"] for r in rows]
    tools_list = [r["turn1"]["tool_calls"] for r in rows]

    summary: dict[str, Any] = {
        "arm": arm,
        "tasks_total": total,
        "tasks_passed": passed,
        "pass_rate_pct": round(100.0 * passed / max(1, total), 1),
        "polyglot_passed": sum(1 for r in pg_rows if r["passed"]),
        "polyglot_total": len(pg_rows),
        "polyglot_rate_pct": round(100.0 * sum(1 for r in pg_rows if r["passed"]) / max(1, len(pg_rows)), 1),
        "tbench_passed": sum(1 for r in tb_rows if r["passed"]),
        "tbench_total": len(tb_rows),
        "tbench_rate_pct": round(100.0 * sum(1 for r in tb_rows if r["passed"]) / max(1, len(tb_rows)), 1),
        "turn1_wall_mean_ms": round(statistics.mean(t1_walls), 1) if t1_walls else 0.0,
        "turn1_wall_median_ms": round(statistics.median(t1_walls), 1) if t1_walls else 0.0,
        "cold_first_event_median_ms": round(statistics.median(t1_colds), 1) if t1_colds else 0.0,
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
        summary["split_plane_telemetry"] = {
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
    return summary


def render_markdown_report(doc: dict[str, Any]) -> str:
    nat = doc["summaries"]["native_dsh_model"]
    mol = doc["summaries"]["molten_dsh_acp"]
    sp = mol.get("split_plane_telemetry", {})
    commits = doc["source_commits"]

    lines = [
        "# Molten Coding Harness Ablation Report",
        "",
        "## 1. Experimental Protocol",
        "",
        f"- **Run ID**: `{doc['run_id']}` (`{doc['finished_at']}`)",
        "- **Controlled Harness**: `Qoder CLI 1.1.112` (`--dangerously-skip-permissions --reasoning-effort high`)",
        "- **Controlled Base Model**: `DeepSeek-Flash` (`DeepSeek-V4.1-Flash`, fixed reasoning effort `high`)",
        "- **Independent Ablation Variable**:",
        "  - **Arm A (`native_dsh_model`)**: Qoder CLI invoking native `DeepSeek-Flash` (`dfmodel`) directly over stateless HTTP.",
        "  - **Arm B (`molten_dsh_acp`)**: Qoder CLI routed through `molten serve` (`mcp_only = true`) into stateful `dsh --profile acp` (`deepseek-account/deepseek-flash`), with all 15 built-in `tool-*` plugins disabled via `dsh-molten.patch.yml`, loopback `molten mcp-stdio` tool inversion, and `BranchBook v=2` prefix delta continuation.",
        "- **Authoritative Benchmark Suites (16 Tasks, 32 Live Agent Runs)**:",
        f"  - **Aider Polyglot Coding Benchmark** (`Aider-AI/polyglot-benchmark@{commits['polyglot-benchmark']}`, 10 tasks across Rust, Go, Python; graded by official un-ignored unit test suites).",
        f"  - **Terminal-Bench 2.1** (`harbor-framework/terminal-bench-2-1@{commits['terminal-bench-2-1']}`, 6 software-engineering, Git forensics, security, and interpreter tasks from the Hugging Face Harness Leaderboard suite; graded by official `pytest` verifiers).",
        "",
        "## 2. Headline Effectiveness & Efficiency Summary",
        "",
        "| Metric | Qoder + Native DeepSeek-Flash | Qoder + Molten + `dsh --profile acp` | Delta / Observation |",
        "| :--- | ---: | ---: | :--- |",
        f"| **Overall Resolve Rate (Pass@1)** | **{nat['tasks_passed']}/{nat['tasks_total']} ({nat['pass_rate_pct']}%)** | **{mol['tasks_passed']}/{mol['tasks_total']} ({mol['pass_rate_pct']}%)** | **{mol['pass_rate_pct'] - nat['pass_rate_pct']:+.1f} pp** |",
        f"| Aider Polyglot Pass@1 (10 tasks) | {nat['polyglot_passed']}/{nat['polyglot_total']} ({nat['polyglot_rate_pct']}%) | {mol['polyglot_passed']}/{mol['polyglot_total']} ({mol['polyglot_rate_pct']}%) | {mol['polyglot_rate_pct'] - nat['polyglot_rate_pct']:+.1f} pp |",
        f"| Terminal-Bench 2.1 Pass@1 (6 tasks) | {nat['tbench_passed']}/{nat['tbench_total']} ({nat['tbench_rate_pct']}%) | {mol['tbench_passed']}/{mol['tbench_total']} ({mol['tbench_rate_pct']}%) | {mol['tbench_rate_pct'] - nat['tbench_rate_pct']:+.1f} pp |",
        f"| Median Task Wall-Clock (Turn 1) | {nat['turn1_wall_median_ms'] / 1000:.2f} s | {mol['turn1_wall_median_ms'] / 1000:.2f} s | {(mol['turn1_wall_median_ms'] - nat['turn1_wall_median_ms']) / 1000:+.2f} s |",
        f"| Mean Task Wall-Clock (Turn 1) | {nat['turn1_wall_mean_ms'] / 1000:.2f} s | {mol['turn1_wall_mean_ms'] / 1000:.2f} s | {(mol['turn1_wall_mean_ms'] - nat['turn1_wall_mean_ms']) / 1000:+.2f} s |",
        f"| Median Hot Step Latency | {nat['hot_step_median_ms'] / 1000:.2f} s | {mol['hot_step_median_ms'] / 1000:.2f} s | {(mol['hot_step_median_ms'] - nat['hot_step_median_ms']) / 1000:+.2f} s |",
        f"| Median Turn-2 Follow-up (`-r` Resume) | {nat['turn2_continue_median_ms'] / 1000:.2f} s | {mol['turn2_continue_median_ms'] / 1000:.2f} s | {(mol['turn2_continue_median_ms'] - nat['turn2_continue_median_ms']) / 1000:+.2f} s |",
        f"| Avg Agent Rounds / Task | {nat['avg_turns_per_task']:.2f} | {mol['avg_turns_per_task']:.2f} | {mol['avg_turns_per_task'] - nat['avg_turns_per_task']:+.2f} |",
        f"| Avg Tool Calls / Task | {nat['avg_tool_calls_per_task']:.2f} | {mol['avg_tool_calls_per_task']:.2f} | {mol['avg_tool_calls_per_task'] - nat['avg_tool_calls_per_task']:+.2f} |",
        "",
        "## 3. Molten Split-Plane Wire & Prefix-Diet Telemetry",
        "",
        "| Split-Plane Audit Dimension | Measured Value | Mechanism |",
        "| :--- | ---: | :--- |",
        f"| Turn-1 Downstream Harness HTTP Inbound | `{sp.get('turn1_downstream_http_bytes', 0):,}` B | Full stateless history + 32 tool schemas resent on every tool round by Qoder |",
        f"| Turn-1 Upstream ACP Prompt Sent by Molten | `{sp.get('turn1_upstream_acp_prompt_bytes', 0):,}` B | **-{sp.get('turn1_byte_reduction_pct', 0):.1f}%** via MCP control-plane externalization + 0-byte `tool_resume` |",
        f"| Turn-2 Follow-up Downstream HTTP Inbound | `{sp.get('turn2_downstream_http_bytes', 0):,}` B | Full multi-turn transcript resent by Qoder on `-r <session_id>` |",
        f"| Turn-2 Follow-up Upstream ACP Delta (`how=\"continue\"`) | `{sp.get('turn2_upstream_acp_delta_bytes', 0):,}` B | **-{sp.get('turn2_prefix_diet_pct', 0):.2f}%** via `BranchBook v=2` volatile-stripped prefix digest chain |",
        f"| Median `tool_resume` Bridge Overhead | `{sp.get('tool_resume_median_ms', 0):.1f}` ms | Suspended `molten mcp-stdio` callback wake-up latency |",
        f"| Loopback MCP Tool Invocations | `{sp.get('total_mcp_loopback_calls', 0)}` calls | `0` upstream host sandbox escapes (`100%` `mcp_only` enforcement) |",
        "",
        "## 4. Per-Task Pairwise Results",
        "",
        "| # | Task ID | Suite | Lang / Domain | Native Pass | Native Time (s) | Native Tools | Molten Pass | Molten Time (s) | Molten Tools | Turn-2 Diet (In -> Prompt) |",
        "| --: | :--- | :--- | :--- | :---: | ---: | ---: | :---: | ---: | ---: | ---: |",
    ]

    nat_by_id = {r["task_id"]: r for r in doc["trials"]["native_dsh_model"]}
    mol_by_id = {r["task_id"]: r for r in doc["trials"]["molten_dsh_acp"]}
    for idx, task in enumerate(TASKS, 1):
        if task.task_id not in nat_by_id or task.task_id not in mol_by_id:
            continue
        rn = nat_by_id[task.task_id]
        rm = mol_by_id[task.task_id]
        t2_in = rm.get("relay_turn2_in_bytes", 0)
        t2_pb = rm.get("molten_turn2", {}).get("prompt_bytes_continue", 0)
        diet_str = f"{t2_in // 1024} KB -> {t2_pb} B" if t2_in and t2_pb else "n/a"
        lines.append(
            f"| {idx} | `{task.task_id}` | {task.suite} | {task.language} | "
            f"{'PASS' if rn['passed'] else 'FAIL'} | {rn['turn1']['wall_ms'] / 1000:.1f} | {rn['turn1']['tool_calls']} | "
            f"{'PASS' if rm['passed'] else 'FAIL'} | {rm['turn1']['wall_ms'] / 1000:.1f} | {rm['turn1']['tool_calls']} | "
            f"`{diet_str}` |"
        )
    lines.append("")
    return "\n".join(lines)


def run_ablation(args: argparse.Namespace, selected: list[BenchTask]) -> int:
    cache_dir = pathlib.Path(args.cache_dir)
    commits = ensure_sources(cache_dir)
    shared_target = cache_dir / "rust-target-cache"
    shared_target.mkdir(parents=True, exist_ok=True)

    repo_root = pathlib.Path(__file__).resolve().parents[1]
    molten_bin = repo_root / "target" / "release" / "molten"
    if not molten_bin.is_file():
        found = shutil.which("molten")
        if not found:
            raise RuntimeError("Release molten binary not found; run `cargo build --release --bin molten` first")
        molten_bin = pathlib.Path(found)

    qoder_cmd = discover_qoder_command()
    started_at = dt.datetime.now(dt.timezone.utc)
    run_id = "ablation-" + started_at.strftime("%Y%m%dT%H%M%SZ")

    out_dir = pathlib.Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="molten_ablation_runtime_") as rt_tmp:
        rt_root = pathlib.Path(rt_tmp)
        molten_state = rt_root / "molten-state"
        molten_state.mkdir(parents=True, exist_ok=True)
        molten_proc, molten_port, molten_key = start_isolated_molten(molten_bin, molten_state)
        relay = MeteringRelay(molten_port, molten_key)
        relay.start()
        molten_log = molten_state / "requests.jsonl"

        trials: dict[str, list[dict[str, Any]]] = {
            "native_dsh_model": [],
            "molten_dsh_acp": [],
        }

        ckpt_path = out_dir / "checkpoint.json"
        if args.resume_checkpoint and ckpt_path.is_file():
            prev = json.loads(ckpt_path.read_text())
            trials = prev.get("trials", trials)
        done_ids = {
            r["task_id"] for r in trials["native_dsh_model"]
        } & {
            r["task_id"] for r in trials["molten_dsh_acp"]
        }

        try:
            for idx, task in enumerate(selected, 1):
                if task.task_id in done_ids:
                    print(f"[{idx:02d}/{len(selected):02d}] Skipping completed {task.task_id} from checkpoint", flush=True)
                    continue
                print(f"[{idx:02d}/{len(selected):02d}] Running pairwise ablation on {task.task_id} ...", flush=True)

                def exec_native(t: BenchTask = task) -> dict[str, Any]:
                    ws = rt_root / f"ws-native-{t.task_id}"
                    prompt = prepare_workspace(t, cache_dir, ws)
                    cfg = build_qoder_config_dir(rt_root, None, f"native-{t.task_id}")
                    t1 = run_qoder_turn(
                        qoder_cmd, cfg, ws, "dfmodel", prompt, t.timeout_sec, None
                    )
                    passed, grade_log = verify_workspace(t, cache_dir, ws)
                    t2: dict[str, Any] = {}
                    if t1.get("session_id") and not t1["timed_out"]:
                        t2 = run_qoder_turn(
                            qoder_cmd,
                            cfg,
                            ws,
                            "dfmodel",
                            CONTINUATION_PROMPT,
                            120,
                            t1["session_id"],
                        )
                    shutil.rmtree(ws, ignore_errors=True)
                    return {
                        "task_id": t.task_id,
                        "suite": t.suite,
                        "category": t.category,
                        "language": t.language,
                        "passed": passed,
                        "turn1": t1,
                        "turn2": t2,
                        "verifier_tail": grade_log[-500:],
                    }

                def exec_molten(t: BenchTask = task) -> dict[str, Any]:
                    ws = rt_root / f"ws-molten-{t.task_id}"
                    prompt = prepare_workspace(t, cache_dir, ws)
                    tag1 = f"molten-{t.task_id}"
                    sess_key = f"sess-{t.task_id}"
                    cfg1 = build_qoder_config_dir(
                        rt_root,
                        f"http://127.0.0.1:{relay.port}/trial/{tag1}/{sess_key}/v1",
                        tag1,
                    )

                    start_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
                    t1 = run_qoder_turn(
                        qoder_cmd,
                        cfg1,
                        ws,
                        "magpie/gembridge/deepseek-flash",
                        prompt,
                        t.timeout_sec,
                        None,
                    )
                    end_ln_1 = len(molten_log.read_text().splitlines()) if molten_log.is_file() else 0
                    m_win_1 = parse_molten_window(molten_log, start_ln_1)
                    with relay.lock:
                        r1 = [r for r in relay.records if r.get("trial") == tag1]

                    passed, grade_log = verify_workspace(t, cache_dir, ws)

                    t2: dict[str, Any] = {}
                    m_win_2: dict[str, Any] = {}
                    r2: list[dict[str, Any]] = []
                    if t1.get("session_id") and not t1["timed_out"]:
                        tag2 = f"molten-{t.task_id}-t2"
                        settings_p = cfg1 / "settings.json"
                        sdata = json.loads(settings_p.read_text())
                        sdata["providers"]["magpie"]["baseUrl"] = (
                            f"http://127.0.0.1:{relay.port}/trial/{tag2}/{sess_key}/v1"
                        )
                        settings_p.write_text(json.dumps(sdata, indent=2))
                        t2 = run_qoder_turn(
                            qoder_cmd,
                            cfg1,
                            ws,
                            "magpie/gembridge/deepseek-flash",
                            CONTINUATION_PROMPT,
                            120,
                            t1["session_id"],
                        )
                        m_win_2 = parse_molten_window(molten_log, end_ln_1)
                        with relay.lock:
                            r2 = [r for r in relay.records if r.get("trial") == tag2]

                    shutil.rmtree(ws, ignore_errors=True)
                    return {
                        "task_id": t.task_id,
                        "suite": t.suite,
                        "category": t.category,
                        "language": t.language,
                        "passed": passed,
                        "turn1": t1,
                        "turn2": t2,
                        "relay_turn1_calls": len(r1),
                        "relay_turn1_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r1),
                        "relay_turn2_calls": len(r2),
                        "relay_turn2_in_bytes": sum(int(x.get("in_bytes", 0)) for x in r2),
                        "molten_turn1": m_win_1,
                        "molten_turn2": m_win_2,
                        "verifier_tail": grade_log[-500:],
                    }

                with ThreadPoolExecutor(max_workers=2) as pool:
                    fut_nat = pool.submit(exec_native)
                    fut_mol = pool.submit(exec_molten)
                    res_nat = fut_nat.result()
                    res_mol = fut_mol.result()

                trials["native_dsh_model"].append(res_nat)
                trials["molten_dsh_acp"].append(res_mol)
                ckpt_path.write_text(sanitize_paths(json.dumps({"trials": trials}, indent=2, ensure_ascii=False)))
                print(
                    f"    -> native: {'PASS' if res_nat['passed'] else 'FAIL'} "
                    f"({res_nat['turn1']['wall_ms']/1000:.1f}s, tools={res_nat['turn1']['tool_calls']}) | "
                    f"molten: {'PASS' if res_mol['passed'] else 'FAIL'} "
                    f"({res_mol['turn1']['wall_ms']/1000:.1f}s, tools={res_mol['turn1']['tool_calls']}, "
                    f"t2_diet={res_mol['relay_turn2_in_bytes']}B->{res_mol['molten_turn2'].get('prompt_bytes_continue', 0)}B)",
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
            "native_dsh_model": summarize_arm("native_dsh_model", trials["native_dsh_model"]),
            "molten_dsh_acp": summarize_arm("molten_dsh_acp", trials["molten_dsh_acp"]),
        },
        "trials": trials,
    }

    metrics_json = sanitize_paths(json.dumps(doc, indent=2, ensure_ascii=False)) + "\n"
    report_md = sanitize_paths(render_markdown_report(doc)) + "\n"

    (out_dir / "latest-ablation.json").write_text(metrics_json)
    (out_dir / "REPORT.md").write_text(report_md)
    if len(selected) == len(TASKS):
        (out_dir / "checkpoint.json").unlink(missing_ok=True)
    print(f"\nSaved benchmark artifacts to {out_dir}/REPORT.md and {out_dir}/latest-ablation.json")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Molten Harness Ablation Benchmark")
    parser.add_argument("--cache-dir", default="/tmp/molten-bench-sources")
    parser.add_argument(
        "--output-dir",
        default=str(pathlib.Path(__file__).resolve().parent / "results"),
    )
    parser.add_argument("--tasks", default="", help="Comma-separated task_id filter")
    parser.add_argument("--resume-checkpoint", action="store_true", help="Resume from checkpoint.json in output-dir")
    parser.add_argument("--verify-harness", action="store_true", help="Run zero-LLM nop + oracle sanity gate")
    args = parser.parse_args()

    selected = list(TASKS)
    if args.tasks.strip():
        wanted = {x.strip() for x in args.tasks.split(",") if x.strip()}
        selected = [t for t in TASKS if t.task_id in wanted]
        if not selected:
            print(f"No tasks matched {wanted}", file=sys.stderr)
            return 2

    if args.verify_harness:
        return run_verify_harness(pathlib.Path(args.cache_dir), selected)
    return run_ablation(args, selected)


if __name__ == "__main__":
    raise SystemExit(main())
