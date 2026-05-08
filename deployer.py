#!/usr/bin/env python3
"""
Webhook Deployer — Tiny GitHub webhook listener that triggers git pull + commands.

Runs asynchronously: returns HTTP 202 immediately, deploys in background.
This makes self-updates possible (container can restart itself after rebuild).
"""

import argparse
import hmac
import hashlib
import json
import os
import queue
import subprocess
import threading
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse

import yaml


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

@dataclass
class RepoConfig:
    name: str
    repo: str          # e.g. "myuser/my-app"
    branch: str
    path: str          # absolute path on the host (inside container)
    command: str       # e.g. "docker compose up -d --build"
    webhook_secret: str = ""
    sudo: bool = False


class ConfigManager:
    def __init__(self, path: str):
        self.path = path
        self.repos: list[RepoConfig] = []
        self.load()

    def load(self):
        with open(self.path, "r") as f:
            data = yaml.safe_load(f) or {}

        self.repos = []
        for i, item in enumerate(data.get("repos", [])):
            name = item.get("name", "").strip()
            repo = item.get("repo", "").strip()
            branch = item.get("branch", "").strip()
            path = item.get("path", "").strip()
            command = item.get("command", "").strip()

            if not all([name, repo, branch, path, command]):
                raise ValueError(f"repo entry {i}: missing required field")

            self.repos.append(RepoConfig(
                name=name,
                repo=repo,
                branch=branch,
                path=path,
                command=command,
                webhook_secret=item.get("webhook_secret", ""),
                sudo=bool(item.get("sudo", False)),
            ))

    def find(self, repo: str, branch: str) -> Optional[RepoConfig]:
        for r in self.repos:
            if r.repo == repo and r.branch == branch:
                return r
        return None


# ---------------------------------------------------------------------------
# Status tracking
# ---------------------------------------------------------------------------

@dataclass
class DeployRecord:
    name: str
    repo: str
    branch: str
    status: str              # "pending" | "success" | "failed" | "interrupted"
    started_at: str
    finished_at: Optional[str] = None
    duration_ms: int = 0
    error: Optional[str] = None


class StatusTracker:
    """Thread-safe status store backed by a JSON file."""

    def __init__(self, data_dir: str):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.status_file = self.data_dir / "status.json"
        self.history_file = self.data_dir / "history.json"
        self.lock = threading.Lock()
        self.statuses: dict[str, DeployRecord] = {}
        self.history: list[dict] = []
        self._load()
        self._recover_interrupted()

    def _load(self):
        if self.status_file.exists():
            try:
                with open(self.status_file, "r") as f:
                    raw = json.load(f)
                self.statuses = {
                    k: DeployRecord(**v) for k, v in raw.items()
                }
            except Exception:
                self.statuses = {}
        if self.history_file.exists():
            try:
                with open(self.history_file, "r") as f:
                    self.history = json.load(f)
            except Exception:
                self.history = []

    def _save(self):
        with open(self.status_file, "w") as f:
            json.dump({k: asdict(v) for k, v in self.statuses.items()}, f, indent=2)
        with open(self.history_file, "w") as f:
            json.dump(self.history[-100:], f, indent=2)

    def _recover_interrupted(self):
        """Mark any leftover 'pending' jobs as 'interrupted' from a previous run."""
        changed = False
        for rec in self.statuses.values():
            if rec.status == "pending":
                rec.status = "interrupted"
                rec.finished_at = datetime.now(timezone.utc).isoformat()
                rec.error = "Deployer was restarted before this deployment finished."
                changed = True
        if changed:
            self._save()

    def start(self, name: str, repo: str, branch: str):
        rec = DeployRecord(
            name=name,
            repo=repo,
            branch=branch,
            status="pending",
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        with self.lock:
            self.statuses[name] = rec
            self._save()

    def finish(self, name: str, success: bool, error: Optional[str] = None):
        with self.lock:
            rec = self.statuses.get(name)
            if not rec:
                return
            rec.status = "success" if success else "failed"
            rec.finished_at = datetime.now(timezone.utc).isoformat()
            start = datetime.fromisoformat(rec.started_at)
            end = datetime.fromisoformat(rec.finished_at)
            rec.duration_ms = int((end - start).total_seconds() * 1000)
            rec.error = (error or "")[:500]
            self.history.append({
                "name": rec.name,
                "repo": rec.repo,
                "branch": rec.branch,
                "status": rec.status,
                "time": rec.finished_at,
            })
            self._save()

    def get_statuses(self) -> list[DeployRecord]:
        with self.lock:
            return list(self.statuses.values())

    def get_history(self) -> list[dict]:
        with self.lock:
            return list(self.history[-30:])


# ---------------------------------------------------------------------------
# Deployment worker
# ---------------------------------------------------------------------------

class DeployWorker(threading.Thread):
    def __init__(self, tracker: StatusTracker, q: queue.Queue):
        super().__init__(daemon=True)
        self.tracker = tracker
        self.q = q

    def run(self):
        while True:
            cfg: RepoConfig = self.q.get()
            try:
                self._deploy(cfg)
            except Exception as exc:
                err = f"Unhandled exception: {exc}"
                print(f"[ERROR] {cfg.name}: {err}")
                self.tracker.finish(cfg.name, False, err)
            finally:
                self.q.task_done()

    def _run_cmd(self, desc: str, command: list[str], cwd: Optional[str] = None):
        """Run a command, return (ok, stdout, stderr)."""
        print(f"[DEPLOY] {desc}: {' '.join(command)}")
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            cwd=cwd,
        )
        if result.returncode != 0:
            print(f"[DEPLOY] {desc} failed: {result.stderr.strip()}")
            return False, result.stdout, result.stderr
        out = result.stdout.strip()
        if out:
            print(f"[DEPLOY] {desc} ok: {out[:200]}")
        else:
            print(f"[DEPLOY] {desc} ok")
        return True, result.stdout, result.stderr

    def _deploy(self, cfg: RepoConfig):
        print(f"[DEPLOY] {'='*50}")
        print(f"[DEPLOY] Starting '{cfg.name}' ({cfg.repo} @ {cfg.branch})")
        print(f"[DEPLOY] Path: {cfg.path}")
        self.tracker.start(cfg.name, cfg.repo, cfg.branch)

        # Ensure path exists
        if not Path(cfg.path).exists():
            self.tracker.finish(
                cfg.name, False,
                f"Path does not exist: {cfg.path}"
            )
            return

        # 1. git pull
        ok, _, err = self._run_cmd(
            "git pull",
            ["git", "-C", cfg.path, "pull"],
        )
        if not ok:
            self.tracker.finish(cfg.name, False, f"git pull failed: {err}")
            return

        # 2. Run user command
        shell_cmd = cfg.command
        if cfg.sudo:
            shell_cmd = f"sudo -n {shell_cmd}"
            print(f"[DEPLOY] Using sudo wrapper")

        print(f"[DEPLOY] Running command: {shell_cmd}")
        ok, _, err = self._run_cmd(
            "deploy command",
            ["sh", "-c", shell_cmd],
            cwd=cfg.path,
        )
        if not ok:
            self.tracker.finish(cfg.name, False, f"Command failed: {err}")
            return

        print(f"[DEPLOY] '{cfg.name}' finished successfully")
        self.tracker.finish(cfg.name, True)


# ---------------------------------------------------------------------------
# HTTP handlers
# ---------------------------------------------------------------------------

class WebhookHandler(BaseHTTPRequestHandler):
    # injected by main()
    config: ConfigManager
    tracker: StatusTracker
    deploy_queue: queue.Queue

    def log_message(self, fmt, *args):
        # Custom minimal logging
        print(f"[HTTP] {self.address_string()} - {fmt % args}")

    # -- helpers ----------------------------------------------------------

    def _json(self, status: int, data: dict):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _html(self, status: int, html: str):
        body = html.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _verify_signature(self, payload: bytes, secret: str) -> bool:
        sig = self.headers.get("X-Hub-Signature-256", "")
        if not sig.startswith("sha256="):
            return False
        expected = "sha256=" + hmac.new(
            secret.encode(), payload, hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(expected, sig)

    # -- routes -----------------------------------------------------------

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/status":
            self._handle_status()
        elif parsed.path == "/health":
            self._json(200, {"status": "ok"})
        else:
            self.send_error(404)

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/webhook":
            self._handle_webhook()
        else:
            self.send_error(404)

    # -- status page ------------------------------------------------------

    def _handle_status(self):
        statuses = self.tracker.get_statuses()
        history = self.tracker.get_history()

        def status_color(s: str) -> str:
            return {
                "success": "#10b981",
                "failed": "#ef4444",
                "interrupted": "#f59e0b",
            }.get(s, "#6b7280")

        rows = ""
        for s in statuses:
            badge_color = status_color(s.status)
            badge_text = s.status.upper()
            duration = f"{s.duration_ms:,} ms" if s.duration_ms else "-"
            finished = s.finished_at or "-"
            error_hint = ""
            if s.error:
                safe_err = s.error.replace("<", "&lt;").replace(">", "&gt;")
                error_hint = f'<div style="margin-top:4px;color:#ef4444;font-size:12px;">{safe_err}</div>'

            rows += f"""
            <tr>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;font-weight:500;">{s.name}</td>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;">{s.repo}</td>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;">{s.branch}</td>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;font-size:12px;">{finished}</td>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;font-size:12px;">{duration}</td>
                <td style="padding:10px;border-bottom:1px solid #e5e7eb;">
                    <span style="background:{badge_color};color:white;padding:4px 10px;border-radius:999px;font-size:11px;font-weight:700;letter-spacing:0.5px;">{badge_text}</span>
                    {error_hint}
                </td>
            </tr>
            """

        hist_rows = ""
        for h in reversed(history):
            c = status_color(h["status"])
            hist_rows += f"""
            <tr>
                <td style="padding:8px;border-bottom:1px solid #e5e7eb;font-size:13px;">{h['time']}</td>
                <td style="padding:8px;border-bottom:1px solid #e5e7eb;font-size:13px;">{h['name']}</td>
                <td style="padding:8px;border-bottom:1px solid #e5e7eb;font-size:13px;">
                    <span style="color:{c};font-weight:700;font-size:12px;">{h['status'].upper()}</span>
                </td>
            </tr>
            """

        html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Webhook Deployer — Status</title>
<style>
body {{
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    background:#f3f4f6; margin:0; padding:40px 20px; color:#111827;
}}
.container {{
    max-width:960px; margin:0 auto;
}}
h1 {{
    font-size:26px; margin-bottom:6px; letter-spacing:-0.5px;
}}
.subtitle {{
    color:#6b7280; margin-bottom:32px; font-size:14px;
}}
.card {{
    background:white; border-radius:12px; padding:24px; margin-bottom:24px;
    box-shadow:0 1px 3px rgba(0,0,0,0.07);
}}
h3 {{
    margin-top:0; margin-bottom:18px; font-size:16px; color:#374151;
}}
table {{
    width:100%; border-collapse:collapse; font-size:14px;
}}
th {{
    text-align:left; padding:10px; border-bottom:2px solid #e5e7eb;
    color:#6b7280; font-weight:600; font-size:11px; text-transform:uppercase; letter-spacing:0.5px;
}}
.footer {{
    text-align:center; color:#9ca3af; font-size:12px; margin-top:8px;
}}
</style>
</head>
<body>
<div class="container">
    <h1>Deployment Status</h1>
    <p class="subtitle">Public status of webhook-triggered deployments &middot; Auto-updating</p>

    <div class="card">
        <h3>Current Services</h3>
        <table>
            <thead>
                <tr>
                    <th>Service</th>
                    <th>Repo</th>
                    <th>Branch</th>
                    <th>Last Run</th>
                    <th>Duration</th>
                    <th>Status</th>
                </tr>
            </thead>
            <tbody>
                {rows if rows else '<tr><td colspan="6" style="padding:24px;color:#6b7280;text-align:center;">No deployments yet.</td></tr>'}
            </tbody>
        </table>
    </div>

    <div class="card">
        <h3>Recent History</h3>
        <table>
            <thead>
                <tr>
                    <th style="width:220px">Time</th>
                    <th>Service</th>
                    <th>Status</th>
                </tr>
            </thead>
            <tbody>
                {hist_rows if hist_rows else '<tr><td colspan="3" style="padding:24px;color:#6b7280;text-align:center;">No history yet.</td></tr>'}
            </tbody>
        </table>
    </div>

    <p class="footer">Webhook Deployer &middot; Only repo names and deployment outcomes are public.</p>
</div>
</body>
</html>"""
        self._html(200, html)

    # -- webhook ----------------------------------------------------------

    def _handle_webhook(self):
        content_len = int(self.headers.get("Content-Length", 0))
        if content_len == 0:
            self._json(400, {"error": "empty body"})
            return

        payload = self.rfile.read(content_len)
        event = self.headers.get("X-GitHub-Event", "")
        delivery = self.headers.get("X-GitHub-Delivery", "unknown")

        if event != "push":
            self._json(200, {"message": f"ignored event: {event}"})
            return

        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            self._json(400, {"error": "invalid json"})
            return

        repo_full = data.get("repository", {}).get("full_name", "")
        ref = data.get("ref", "")

        if not repo_full or not ref:
            self._json(400, {"error": "missing repository or ref"})
            return

        branch = ref.removeprefix("refs/heads/")
        cfg = self.config.find(repo_full, branch)

        if not cfg:
            self._json(200, {"message": "no matching repo config"})
            return

        # Signature verification (only when secret configured)
        if cfg.webhook_secret:
            if not self._verify_signature(payload, cfg.webhook_secret):
                print(f"[WEBHOOK] delivery={delivery} INVALID SIGNATURE for {cfg.name}")
                self._json(401, {"error": "invalid signature"})
                return

        print(f"[WEBHOOK] delivery={delivery} matched {cfg.name} ({cfg.repo}@{cfg.branch})")

        self.deploy_queue.put(cfg)
        self._json(202, {
            "message": "deployment queued",
            "repo": cfg.repo,
            "branch": cfg.branch,
            "name": cfg.name,
        })


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Webhook Deployer")
    parser.add_argument("--config", default="/config/config.yaml", help="Config file path")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port")
    parser.add_argument("--data-dir", default="/data", help="Directory for status JSON persistence")
    parser.add_argument("--workers", type=int, default=2, help="Number of background deploy workers")
    args = parser.parse_args()

    print(f"[INIT] Loading config from {args.config}")
    cfg = ConfigManager(args.config)
    print(f"[INIT] Watching {len(cfg.repos)} repo(s):")
    for r in cfg.repos:
        print(f"       - {r.name} ({r.repo}@{r.branch})")

    tracker = StatusTracker(args.data_dir)
    q: queue.Queue[RepoConfig] = queue.Queue()

    for i in range(args.workers):
        w = DeployWorker(tracker, q)
        w.start()
        print(f"[INIT] Deploy worker {i+1}/{args.workers} started")

    WebhookHandler.config = cfg
    WebhookHandler.tracker = tracker
    WebhookHandler.deploy_queue = q

    server = HTTPServer(("0.0.0.0", args.port), WebhookHandler)
    print(f"[INIT] Server listening on 0.0.0.0:{args.port}")
    print(f"[INIT] Status page:  http://localhost:{args.port}/status")
    print(f"[INIT] Health check: http://localhost:{args.port}/health")
    print(f"[INIT] Webhook:      POST http://localhost:{args.port}/webhook")
    print("[INIT] Ready.")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[INIT] Caught interrupt, shutting down...")
        server.shutdown()


if __name__ == "__main__":
    main()
