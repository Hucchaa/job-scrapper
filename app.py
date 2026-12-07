"""Localhost-only web server and JSON API for JobRadar."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import re
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import radar

HOST = "127.0.0.1"
PORT = 8000
DASHBOARD_FILE = Path(__file__).parent / "dashboard" / "index.html"
_SCAN_LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    """Serve the static dashboard and local SQLite/JSON API."""

    server_version = "JobRadarLocal/3.0"

    def _send_json(self, status: int, payload: object) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > 1_000_000:
            raise ValueError("Invalid request body size")
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            html = DASHBOARD_FILE.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                "connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'self';",
            )
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(html)
            return

        conn = radar.init_db()
        radar.seed_companies(conn)
        try:
            if path == "/api/jobs":
                rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT id, company, title, url, location, posted, experience, "
                        "skills, missing, score, employment, status, first_seen, last_seen, "
                        "source_type, ai_reason "
                        "FROM jobs ORDER BY score DESC, first_seen DESC"
                    ).fetchall()
                ]
                self._send_json(HTTPStatus.OK, {"jobs": rows, "statuses": list(radar.STATUSES)})
            elif path == "/api/export.csv":
                rows = conn.execute(
                    "SELECT company, title, location, score, status, employment, experience, "
                    "posted, source_type, skills, missing, ai_reason, url, first_seen "
                    "FROM jobs ORDER BY score DESC, company ASC"
                ).fetchall()
                buf = io.StringIO()
                writer = csv.writer(buf)
                writer.writerow([
                    "company", "title", "location", "score", "status", "employment",
                    "experience", "posted", "source_type", "skills", "missing",
                    "ai_reason", "url", "first_seen",
                ])
                for r in rows:
                    writer.writerow(list(r))
                data = buf.getvalue().encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/csv; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="jobradar_export.csv"')
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            elif path == "/api/companies":
                rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT id, name, adapter, board, enabled, last_result, updated_at "
                        "FROM companies ORDER BY enabled DESC, name ASC"
                    ).fetchall()
                ]
                self._send_json(HTTPStatus.OK, {"companies": rows, "adapters": list(radar.ADAPTERS)})
            elif path == "/api/profile":
                self._send_json(HTTPStatus.OK, radar.load_profile())
            elif path == "/api/runs":
                rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT run_at, company, result FROM runs ORDER BY id DESC LIMIT 100"
                    ).fetchall()
                ]
                self._send_json(HTTPStatus.OK, {"runs": rows})
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
        finally:
            conn.close()

    def do_PATCH(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        m = re.fullmatch(r"/api/jobs/([a-f0-9]{64})", path)
        if not m:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
            return
        try:
            data = self._read_json()
            status = str(data.get("status", "")).strip()
            if status not in radar.STATUSES:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid status"})
                return
            conn = radar.init_db()
            try:
                cur = conn.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, m.group(1)))
                conn.commit()
                if cur.rowcount == 0:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"})
                else:
                    self._send_json(HTTPStatus.OK, {"ok": True, "status": status})
            finally:
                conn.close()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path == "/api/scan":
            if not _SCAN_LOCK.acquire(blocking=False):
                self._send_json(HTTPStatus.CONFLICT, {"error": "Scan already running"})
                return
            try:
                body = {}
                try:
                    body = self._read_json()
                except Exception:
                    pass
                summary = radar.run_scan(
                    include_jobspy=bool(body.get("include_jobspy", True)),
                    force=bool(body.get("force", False)),
                )
                self._send_json(HTTPStatus.OK, summary)
            finally:
                _SCAN_LOCK.release()
            return

        if path == "/api/discover":
            try:
                data = self._read_json()
                target = str(data.get("target", "")).strip()
                res = asyncio.run(radar.discover_board(target))
                if not res:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Could not auto-detect an active board or URL"})
                    return
                name, adapter, board = res
                conn = radar.init_db()
                try:
                    conn.execute(
                        """
                        INSERT INTO companies (name, adapter, board, enabled, last_result, updated_at)
                        VALUES (?, ?, ?, 1, 'Auto-discovered', ?)
                        ON CONFLICT(name) DO UPDATE SET
                            adapter = excluded.adapter,
                            board = excluded.board,
                            enabled = 1,
                            updated_at = excluded.updated_at
                        """,
                        (name, adapter, board, radar.now_iso()),
                    )
                    conn.commit()
                finally:
                    conn.close()
                self._send_json(HTTPStatus.OK, {"ok": True, "name": name, "adapter": adapter, "board": board})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if path == "/api/companies":
            try:
                data = self._read_json()
                name = str(data.get("name", "")).strip()
                adapter = str(data.get("adapter", "")).strip().lower()
                board = str(data.get("board", "")).strip()
                enabled = 1 if data.get("enabled") else 0
                if not name:
                    raise ValueError("Company name is required")
                if enabled:
                    if adapter not in radar.ADAPTERS:
                        raise ValueError("Unsupported adapter")
                    if adapter == "web" and not radar.safe_url(board):
                        raise ValueError("Web adapter requires a valid https:// URL")
                    if adapter == "workday" and not re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+", board):
                        raise ValueError("Workday board must be 'tenant/wdX/site'")
                    if adapter not in ("web", "workday") and not re.fullmatch(r"[A-Za-z0-9_-]+", board):
                        raise ValueError("Enabled company needs a valid board slug")
                conn = radar.init_db()
                try:
                    conn.execute(
                        """
                        INSERT INTO companies (name, adapter, board, enabled, last_result, updated_at)
                        VALUES (?, ?, ?, ?, 'Configured', ?)
                        ON CONFLICT(name) DO UPDATE SET
                            adapter = excluded.adapter,
                            board = excluded.board,
                            enabled = excluded.enabled,
                            updated_at = excluded.updated_at
                        """,
                        (name, adapter, board, enabled, radar.now_iso()),
                    )
                    conn.commit()
                    self._send_json(HTTPStatus.OK, {"ok": True})
                finally:
                    conn.close()
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        if path == "/api/profile":
            try:
                data = self._read_json()
                profile = {
                    "skills": [str(s).strip() for s in data.get("skills", []) if str(s).strip()],
                    "roles": [str(r).strip() for r in data.get("roles", []) if str(r).strip()],
                    "max_years": max(0, min(20, int(data.get("max_years", 3)))),
                    "min_score": max(0, min(100, int(data.get("min_score", 60)))),
                }
                radar.PROFILE_PATH.write_text(json.dumps(profile, indent=2), encoding="utf-8")
                self._send_json(HTTPStatus.OK, {"ok": True})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def log_message(self, format: str, *args: object) -> None:
        return


def main() -> None:
    """Start local dashboard server."""
    conn = radar.init_db()
    radar.seed_companies(conn)
    conn.close()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"JobRadar local dashboard running at http://{HOST}:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.server_close()


if __name__ == "__main__":
    main()
