#!/usr/bin/env python3
"""Lightweight SQLite + file-backed API server for Pitch Trainer recordings."""

import base64
from contextlib import contextmanager
import json
import os
import re
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DATA_DIR = os.environ.get("DATA_DIR", "/data")
AUDIO_DIR = os.path.join(DATA_DIR, "audio")
DB_PATH = os.path.join(DATA_DIR, "recordings.db")
STATIC_DIR = os.environ.get("STATIC_DIR", os.path.dirname(os.path.abspath(__file__)))
API_PORT = int(os.environ.get("API_PORT", "8896"))
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
CHUNK_SIZE = 65536
STATIC_HTML_ROUTES = {
    "/": "pitch_trainer.html",
    "/pitch_trainer.html": "pitch_trainer.html",
    "/index.html": "index.html",
}


def _parse_segments(raw_text):
    if not raw_text:
        return []
    try:
        data = json.loads(raw_text)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def init_storage():
    os.makedirs(AUDIO_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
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
                segments_json TEXT NOT NULL DEFAULT '[]',
                created_at INTEGER NOT NULL
            )
            """
        )
        cols = {
            row[1]
            for row in conn.execute("PRAGMA table_info(recordings)").fetchall()
        }
        if "segments_json" not in cols:
            conn.execute(
                "ALTER TABLE recordings ADD COLUMN segments_json TEXT NOT NULL DEFAULT '[]'"
            )
        conn.commit()
    finally:
        conn.close()


@contextmanager
def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


class PitchAPIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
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

    def _stream_file(self, file_path, mime_type, head_only=False, download_name=None):
        file_size = os.path.getsize(file_path)
        range_header = self.headers.get("Range")
        start = 0
        end = file_size - 1
        is_range = False

        if range_header and range_header.startswith("bytes="):
            spec = range_header[6:].split(",")[0].strip()
            start_s, sep, end_s = spec.partition("-")
            if not sep or (not start_s and not end_s):
                return self._send_416(file_size)
            try:
                if not start_s:
                    suffix = int(end_s)
                    if suffix <= 0 or file_size == 0:
                        return self._send_416(file_size)
                    start = max(0, file_size - suffix)
                    end = file_size - 1
                else:
                    start = int(start_s)
                    end = int(end_s) if end_s else file_size - 1
            except ValueError:
                return self._send_416(file_size)

            if start < 0 or end < start or start >= file_size:
                return self._send_416(file_size)
            end = min(end, file_size - 1)
            is_range = True

        length = max(0, end - start + 1)
        if is_range:
            self.send_response(206)
            self._send_cors_headers()
            self.send_header("Content-Type", mime_type)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
            self.send_header("Content-Length", str(length))
            if download_name:
                self.send_header("Content-Disposition", f'attachment; filename="{download_name}"')
            self.end_headers()
        else:
            self.send_response(200)
            self._send_cors_headers()
            self.send_header("Content-Type", mime_type)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(file_size))
            if download_name:
                self.send_header("Content-Disposition", f'attachment; filename="{download_name}"')
            self.end_headers()
            length = file_size

        if head_only:
            return

        remaining = length
        try:
            with open(file_path, "rb") as f:
                if start:
                    f.seek(start)
                while remaining > 0:
                    chunk = f.read(min(CHUNK_SIZE, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _send_416(self, file_size):
        self.send_response(416)
        self._send_cors_headers()
        self.send_header("Content-Range", f"bytes */{file_size}")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _send_static_html(self, filename, head_only=False):
        file_path = os.path.join(STATIC_DIR, filename)
        if not os.path.isfile(file_path):
            return self._send_json(404, {"error": "Static file not found"})
        with open(file_path, "rb") as f:
            data = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass

    def do_HEAD(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in STATIC_HTML_ROUTES:
            return self._send_static_html(STATIC_HTML_ROUTES[path], head_only=True)

        if path == "/favicon.ico":
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if path == "/api/health":
            self.send_response(200)
            self._send_cors_headers()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", "15")
            self.end_headers()
            return

        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})/audio$", path)
        if m:
            rec_id = m.group(1)
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT mime_type, audio_filename, time_str FROM recordings WHERE id = ?",
                    (rec_id,),
                ).fetchone()
            if not row:
                self.send_response(404)
                self._send_cors_headers()
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            audio_path = os.path.join(AUDIO_DIR, row["audio_filename"])
            if not os.path.isfile(audio_path):
                self.send_response(404)
                self._send_cors_headers()
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            qs = parse_qs(parsed.query)
            dl_name = None
            if qs.get("download", ["0"])[0] in ("1", "true", "yes"):
                ext = os.path.splitext(row["audio_filename"])[1] or ".webm"
                safe_time = re.sub(r"[^0-9A-Za-z_-]", "-", row["time_str"] or rec_id)
                dl_name = f"Pitch_Record_{safe_time}{ext}"
            return self._stream_file(audio_path, row["mime_type"], head_only=True, download_name=dl_name)

        self.send_response(404)
        self._send_cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in STATIC_HTML_ROUTES:
            return self._send_static_html(STATIC_HTML_ROUTES[path])

        if path == "/favicon.ico":
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if path == "/api/health":
            return self._send_json(200, {"status": "ok"})

        if path == "/api/recordings":
            qs = parse_qs(parsed.query)
            include_frames = qs.get("include_frames", ["0"])[0] in ("1", "true", "yes")
            cols = (
                "id, time_str, duration_sec, mime_type, frames_json, stats_json, segments_json, created_at"
                if include_frames
                else "id, time_str, duration_sec, mime_type, stats_json, segments_json, created_at"
            )
            with get_conn() as conn:
                rows = conn.execute(
                    f"SELECT {cols} FROM recordings ORDER BY created_at DESC"
                ).fetchall()
            items = []
            for row in rows:
                item = {
                    "id": row["id"],
                    "timeStr": row["time_str"],
                    "durationSec": row["duration_sec"],
                    "mimeType": row["mime_type"],
                    "audioUrl": f"/api/recordings/{row['id']}/audio",
                    "stats": json.loads(row["stats_json"]),
                    "segments": _parse_segments(row["segments_json"]),
                    "createdAt": row["created_at"],
                }
                if include_frames:
                    item["frames"] = json.loads(row["frames_json"])
                items.append(item)
            return self._send_json(200, {"recordings": items})

        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})$", path)
        if m:
            rec_id = m.group(1)
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT id, time_str, duration_sec, mime_type, frames_json, stats_json, segments_json, created_at "
                    "FROM recordings WHERE id = ?",
                    (rec_id,),
                ).fetchone()
            if not row:
                return self._send_json(404, {"error": "Recording not found"})
            return self._send_json(
                200,
                {
                    "id": row["id"],
                    "timeStr": row["time_str"],
                    "durationSec": row["duration_sec"],
                    "mimeType": row["mime_type"],
                    "audioUrl": f"/api/recordings/{row['id']}/audio",
                    "frames": json.loads(row["frames_json"]),
                    "stats": json.loads(row["stats_json"]),
                    "segments": _parse_segments(row["segments_json"]),
                    "createdAt": row["created_at"],
                },
            )

        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})/audio$", path)
        if m:
            rec_id = m.group(1)
            with get_conn() as conn:
                row = conn.execute(
                    "SELECT mime_type, audio_filename, time_str FROM recordings WHERE id = ?",
                    (rec_id,),
                ).fetchone()
            if not row:
                return self._send_json(404, {"error": "Recording not found"})

            audio_path = os.path.join(AUDIO_DIR, row["audio_filename"])
            if not os.path.isfile(audio_path):
                return self._send_json(404, {"error": "Audio file missing"})

            qs = parse_qs(parsed.query)
            dl_name = None
            if qs.get("download", ["0"])[0] in ("1", "true", "yes"):
                ext = os.path.splitext(row["audio_filename"])[1] or ".webm"
                safe_time = re.sub(r"[^0-9A-Za-z_-]", "-", row["time_str"] or rec_id)
                dl_name = f"Pitch_Record_{safe_time}{ext}"
            return self._stream_file(audio_path, row["mime_type"], download_name=dl_name)

        return self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path != "/api/recordings":
            return self._send_json(404, {"error": "Not found"})

        try:
            content_len = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send_json(400, {"error": "Invalid Content-Length"})
        if content_len <= 0 or content_len > 500 * 1024 * 1024:
            return self._send_json(400, {"error": "Invalid payload size"})

        try:
            raw = self.rfile.read(content_len)
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return self._send_json(400, {"error": "Invalid JSON"})

        if not isinstance(data, dict):
            return self._send_json(400, {"error": "Invalid JSON object"})

        rec_id = str(data.get("id", "")).strip()
        if not SAFE_ID_RE.match(rec_id):
            return self._send_json(400, {"error": "Invalid recording id"})

        audio_b64 = data.get("audioBase64", "")
        if not audio_b64 or not isinstance(audio_b64, str):
            return self._send_json(400, {"error": "Missing audioBase64"})

        try:
            audio_bytes = base64.b64decode(audio_b64, validate=True)
        except Exception:
            return self._send_json(400, {"error": "Invalid base64 audio"})

        try:
            duration_sec = float(data.get("durationSec", 0))
            created_at = int(data.get("createdAt", 0))
        except (TypeError, ValueError):
            return self._send_json(400, {"error": "Invalid numeric fields"})

        frames = data.get("frames", [])
        stats = data.get("stats", {})
        segments = data.get("segments", [])
        if (
            not isinstance(frames, list)
            or not isinstance(stats, dict)
            or not isinstance(segments, list)
        ):
            return self._send_json(400, {"error": "Invalid frames, stats, or segments format"})

        mime_type = str(data.get("mimeType") or "audio/webm")
        if "ogg" in mime_type:
            ext = "ogg"
        elif "mp4" in mime_type or "m4a" in mime_type:
            ext = "m4a"
        elif "wav" in mime_type:
            ext = "wav"
        else:
            ext = "webm"
        filename = f"{rec_id}.{ext}"
        audio_path = os.path.join(AUDIO_DIR, filename)

        with open(audio_path, "wb") as f:
            f.write(audio_bytes)

        with get_conn() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO recordings
                (id, time_str, duration_sec, mime_type, audio_filename, frames_json, stats_json, segments_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec_id,
                    str(data.get("timeStr", "")),
                    duration_sec,
                    mime_type,
                    filename,
                    json.dumps(frames, ensure_ascii=False),
                    json.dumps(stats, ensure_ascii=False),
                    json.dumps(segments, ensure_ascii=False),
                    created_at,
                ),
            )

        return self._send_json(
            201,
            {"id": rec_id, "audioUrl": f"/api/recordings/{rec_id}/audio"},
        )

    def do_PATCH(self):
        path = urlparse(self.path).path
        m = re.match(r"^/api/recordings/([A-Za-z0-9_-]{1,80})/segments$", path)
        if not m:
            return self._send_json(404, {"error": "Not found"})

        rec_id = m.group(1)
        try:
            content_len = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send_json(400, {"error": "Invalid Content-Length"})
        if content_len <= 0 or content_len > 2 * 1024 * 1024:
            return self._send_json(400, {"error": "Invalid payload size"})

        try:
            raw = self.rfile.read(content_len)
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return self._send_json(400, {"error": "Invalid JSON"})

        if not isinstance(data, dict) or not isinstance(data.get("segments"), list):
            return self._send_json(400, {"error": "Invalid segments list"})

        segments = data["segments"]
        with get_conn() as conn:
            cur = conn.execute(
                "UPDATE recordings SET segments_json = ? WHERE id = ?",
                (json.dumps(segments, ensure_ascii=False), rec_id),
            )
            if cur.rowcount == 0:
                return self._send_json(404, {"error": "Recording not found"})

        return self._send_json(200, {"id": rec_id, "segments": segments})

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
