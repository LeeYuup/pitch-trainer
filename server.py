#!/usr/bin/env python3
"""Lightweight SQLite + file-backed API server for Pitch Trainer recordings."""

import base64
import json
import os
import re
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DATA_DIR = os.environ.get("DATA_DIR", "/data")
AUDIO_DIR = os.path.join(DATA_DIR, "audio")
DB_PATH = os.path.join(DATA_DIR, "recordings.db")
API_PORT = int(os.environ.get("API_PORT", "8096"))
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")


def init_storage():
    os.makedirs(AUDIO_DIR, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS recordings (
                id TEXT PRIMARY KEY,
                time_str TEXT NOT NULL,
                duration_sec REAL NOT NULL,
                mime_type TEXT NOT NULL,
                audio_filename TEXT NOT NULL,
                frames_json TEXT NOT NULL,
                stats_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
            )
            """
        )
        conn.commit()


def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


class PitchAPIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Private-Network", "true")

    def _send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self._send_cors_headers()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_OPTIONS(self):
        self.send_response(204)
        self._send_cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/api/health":
            return self._send_json(200, {"status": "ok"})

        if path == "/api/recordings":
            with get_conn() as conn:
                rows = conn.execute(
                    "SELECT id, time_str, duration_sec, mime_type, frames_json, stats_json, created_at "
                    "FROM recordings ORDER BY created_at DESC"
                ).fetchall()
            items = []
            for row in rows:
                items.append(
                    {
                        "id": row["id"],
                        "timeStr": row["time_str"],
                        "durationSec": row["duration_sec"],
                        "mimeType": row["mime_type"],
                        "audioUrl": f"/api/recordings/{row['id']}/audio",
                        "frames": json.loads(row["frames_json"]),
                        "stats": json.loads(row["stats_json"]),
                        "createdAt": row["created_at"],
                    }
                )
            return self._send_json(200, {"recordings": items})

        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})/audio$", path)
        if m:
            rec_id = m.group(1)
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT mime_type, audio_filename FROM recordings WHERE id = ?",
                    (rec_id,),
                ).fetchone()
            if not row:
                return self._send_json(404, {"error": "Recording not found"})

            audio_path = os.path.join(AUDIO_DIR, row["audio_filename"])
            if not os.path.isfile(audio_path):
                return self._send_json(404, {"error": "Audio file missing"})

            file_size = os.path.getsize(audio_path)
            range_header = self.headers.get("Range")
            if range_header and range_header.startswith("bytes="):
                spec = range_header[6:].split(",")[0].strip()
                start_s, _, end_s = spec.partition("-")
                start = int(start_s) if start_s else 0
                end = int(end_s) if end_s else file_size - 1
                end = min(end, file_size - 1)
                if start > end or start >= file_size:
                    self.send_response(416)
                    self._send_cors_headers()
                    self.send_header("Content-Range", f"bytes */{file_size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                length = end - start + 1
                with open(audio_path, "rb") as f:
                    f.seek(start)
                    data = f.read(length)
                self.send_response(206)
                self._send_cors_headers()
                self.send_header("Content-Type", row["mime_type"])
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
                self.send_header("Content-Length", str(length))
                self.end_headers()
                self.wfile.write(data)
                return

            with open(audio_path, "rb") as f:
                data = f.read()
            self.send_response(200)
            self._send_cors_headers()
            self.send_header("Content-Type", row["mime_type"])
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return

        return self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path != "/api/recordings":
            return self._send_json(404, {"error": "Not found"})

        content_len = int(self.headers.get("Content-Length", "0"))
        if content_len <= 0 or content_len > 500 * 1024 * 1024:
            return self._send_json(400, {"error": "Invalid payload size"})

        try:
            raw = self.rfile.read(content_len)
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return self._send_json(400, {"error": "Invalid JSON"})

        rec_id = str(data.get("id", "")).strip()
        if not SAFE_ID_RE.match(rec_id):
            return self._send_json(400, {"error": "Invalid recording id"})

        audio_b64 = data.get("audioBase64", "")
        if not audio_b64:
            return self._send_json(400, {"error": "Missing audioBase64"})

        try:
            audio_bytes = base64.b64decode(audio_b64)
        except Exception:
            return self._send_json(400, {"error": "Invalid base64 audio"})

        mime_type = str(data.get("mimeType") or "audio/webm")
        ext = "ogg" if "ogg" in mime_type else "webm"
        filename = f"{rec_id}.{ext}"
        audio_path = os.path.join(AUDIO_DIR, filename)

        with open(audio_path, "wb") as f:
            f.write(audio_bytes)

        with get_conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO recordings
                (id, time_str, duration_sec, mime_type, audio_filename, frames_json, stats_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec_id,
                    str(data.get("timeStr", "")),
                    float(data.get("durationSec", 0)),
                    mime_type,
                    filename,
                    json.dumps(data.get("frames", []), ensure_ascii=False),
                    json.dumps(data.get("stats", {}), ensure_ascii=False),
                    int(data.get("createdAt", 0)),
                ),
            )
            conn.commit()

        return self._send_json(
            201,
            {"id": rec_id, "audioUrl": f"/api/recordings/{rec_id}/audio"},
        )

    def do_DELETE(self):
        path = urlparse(self.path).path

        if path == "/api/recordings":
            with get_conn() as conn:
                rows = conn.execute("SELECT audio_filename FROM recordings").fetchall()
                conn.execute("DELETE FROM recordings")
                conn.commit()
            for row in rows:
                p = os.path.join(AUDIO_DIR, row["audio_filename"])
                if os.path.isfile(p):
                    os.remove(p)
            return self._send_json(200, {"deleted": "all"})

        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})$", path)
        if m:
            rec_id = m.group(1)
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT audio_filename FROM recordings WHERE id = ?",
                    (rec_id,),
                ).fetchone()
                conn.execute("DELETE FROM recordings WHERE id = ?", (rec_id,))
                conn.commit()
            if row:
                p = os.path.join(AUDIO_DIR, row["audio_filename"])
                if os.path.isfile(p):
                    os.remove(p)
            return self._send_json(200, {"deleted": rec_id})

        return self._send_json(404, {"error": "Not found"})

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    init_storage()
    server = ThreadingHTTPServer(("127.0.0.1", API_PORT), PitchAPIHandler)
    print(f"Pitch Trainer API listening on 127.0.0.1:{API_PORT}, DB={DB_PATH}", flush=True)
    server.serve_forever()
