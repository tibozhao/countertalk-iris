import os
import sys
import json
import time
import math
import base64
import threading
import urllib.request
import urllib.error
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM_BASE = "https://api.sign-speak.com/v1"
API_KEY = os.environ.get("SIGNSPEAK_API_KEY", "")
MODE = "live" if API_KEY.startswith("s8k_") else "mock"
HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8765"))
MAX_UPSTREAM = 200
TIMEOUT = 30
POLL_TIMEOUT = 120
POLL_INTERVAL = 1.5

# ---- hardening limits ----
ALLOWED_ORIGIN = "https://tibozhao.github.io"
MAX_BODY_BYTES = 25 * 1024 * 1024          # 25 MB request body cap
RATE_LIMIT_PER_MINUTE = 10                 # per-IP POST /api/*
RATE_LIMIT_PER_HOUR = 60                   # per-IP POST /api/*
_RATE_WINDOW_MINUTE = 60.0
_RATE_WINDOW_HOUR = 3600.0
_RATE_SWEEP_INTERVAL = 300.0

_lock = threading.Lock()
_upstream_calls = 0

_rl_lock = threading.Lock()
_rl_events = {}          # ip -> deque[float] of accepted request timestamps
_rl_last_sweep = 0.0


def _sweep_rate_limits(now):
    """Drop stale entries so the per-IP table cannot grow without bound."""
    global _rl_last_sweep
    if now - _rl_last_sweep < _RATE_SWEEP_INTERVAL:
        return
    _rl_last_sweep = now
    for ip in list(_rl_events.keys()):
        dq = _rl_events[ip]
        while dq and now - dq[0] > _RATE_WINDOW_HOUR:
            dq.popleft()
        if not dq:
            _rl_events.pop(ip, None)


def check_rate_limit(ip):
    """Return (allowed, retry_after_seconds). Counts only accepted requests."""
    now = time.time()
    with _rl_lock:
        _sweep_rate_limits(now)
        dq = _rl_events.get(ip)
        if dq is None:
            dq = deque()
            _rl_events[ip] = dq
        while dq and now - dq[0] > _RATE_WINDOW_HOUR:
            dq.popleft()

        minute_count = 0
        oldest_in_minute = None
        for ts in reversed(dq):
            if now - ts <= _RATE_WINDOW_MINUTE:
                minute_count += 1
                oldest_in_minute = ts
            else:
                break

        if minute_count >= RATE_LIMIT_PER_MINUTE:
            retry = int(math.ceil(_RATE_WINDOW_MINUTE - (now - oldest_in_minute)))
            return False, max(1, retry)

        if len(dq) >= RATE_LIMIT_PER_HOUR:
            retry = int(math.ceil(_RATE_WINDOW_HOUR - (now - dq[0])))
            return False, max(1, retry)

        dq.append(now)
        return True, 0


PHRASES = {
    "appt_today": "I have an appointment today.",
    "need_interp": "I need an interpreter, please.",
    "waiting_room": "I have been waiting for a long time.",
    "insurance_card": "Could you please check my insurance information?",
    "running_late": "I am sorry that I am late.",
    "thank_you": "Thank you very much for your help.",
}

ENDPOINTS = [
    "POST /api/sign-translations",
    "POST /api/sign-generations",
    "POST /api/audio-transcriptions",
    "POST /api/audio-speech",
    "POST /api/realtime/client-secret",
    "GET /api/jobs/<kind>/<id>",
]

MODEL_SIGN = "slg.3.md"
MODEL_TTS = "tts.1"
MODEL_ASR = "asr.1"
MODEL_IRIS = "iris.5.glance"


def bump_upstream():
    global _upstream_calls
    with _lock:
        if _upstream_calls >= MAX_UPSTREAM:
            return False
        _upstream_calls += 1
        return True


def upstream_calls():
    with _lock:
        return _upstream_calls


def upstream_request(method, path, body=None, content_type=None):
    """Returns (raw_bytes_or_parsed, content_type, status, error_dict_or_None)."""
    if not bump_upstream():
        return None, "application/json", 200, {"error": "rate_limit", "mode": "live",
                                                "detail": "upstream call cap reached"}
    url = UPSTREAM_BASE + path
    headers = {"Authorization": "Bearer " + API_KEY, "Accept": "*/*"}
    data = None
    if body is not None:
        data = body if isinstance(body, (bytes, bytearray)) else body.encode("utf-8")
        headers["Content-Type"] = content_type or "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            raw = resp.read()
            ct = resp.headers.get("Content-Type", "application/json")
            status = resp.getcode()
    except urllib.error.HTTPError as e:
        try:
            raw = e.read()
        except Exception:
            raw = b""
        ct = (e.headers.get("Content-Type") if e.headers else None) or "application/json"
        status = e.code
        try:
            parsed_err = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            parsed_err = {"raw": raw.decode("utf-8", "replace")}
        return None, "application/json", status, {
            "error": "upstream error", "upstream_status": status,
            "upstream_body": parsed_err, "mode": "live",
        }
    except Exception as e:
        return None, "application/json", 502, {"error": str(e), "mode": "live"}
    return raw, ct, status, None


def _json_upstream(method, path, payload):
    body = json.dumps(payload) if payload is not None else None
    raw, ct, status, err = upstream_request(method, path, body, "application/json")
    if err:
        return None, status, err
    if raw is None:
        return {}, status, None
    if "audio" in (ct or ""):
        return raw, status, None
    try:
        parsed = json.loads(raw.decode("utf-8")) if raw else {}
    except Exception:
        parsed = {"raw": raw.decode("utf-8", "replace")}
    return parsed, status, None


def poll_job(kind, job_id):
    """Poll async job until completed/failed or POLL_TIMEOUT seconds."""
    if kind == "generations":
        path = "/sign/generations/" + job_id
    elif kind == "translations":
        path = "/sign/translations/" + job_id
    elif kind == "transcriptions":
        path = "/audio/transcriptions/" + job_id
    else:
        return None, 400, {"error": "unknown kind", "mode": "live"}

    deadline = time.time() + POLL_TIMEOUT
    last = {}
    while time.time() < deadline:
        parsed, status, err = _json_upstream("GET", path, None)
        if err:
            return None, status, err
        last = parsed or {}
        st = last.get("status")
        if st in ("completed", "succeeded", "done", "failed", "error"):
            return last, status, None
        time.sleep(POLL_INTERVAL)
    return last, 200, {"error": "poll_timeout", "mode": "live",
                       "detail": "job did not finish within %ds" % POLL_TIMEOUT,
                       "last": last}


def parse_multipart(raw, content_type):
    """Return (fields_dict, files_dict) from a multipart/form-data body."""
    boundary = None
    for part in (content_type or "").split(";"):
        part = part.strip()
        if part.lower().startswith("boundary="):
            boundary = part[len("boundary="):].strip().strip('"')
            break
    if not boundary:
        return {}, {}
    if isinstance(boundary, str):
        boundary_b = boundary.encode("utf-8")
    else:
        boundary_b = boundary
    delim = b"--" + boundary_b
    fields, files = {}, {}
    chunks = raw.split(delim)
    for chunk in chunks:
        chunk = chunk.strip(b"\r\n")
        if not chunk or chunk == b"--":
            continue
        if b"\r\n\r\n" not in chunk:
            continue
        head, body = chunk.split(b"\r\n\r\n", 1)
        if body.endswith(b"\r\n"):
            body = body[:-2]
        headers = {}
        for line in head.split(b"\r\n"):
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.strip().lower()] = v.strip()
        disp = headers.get(b"content-disposition", b"").decode("utf-8", "replace")
        name = None
        filename = None
        for tok in disp.split(";"):
            tok = tok.strip()
            if tok.lower().startswith("name="):
                name = tok[5:].strip().strip('"')
            elif tok.lower().startswith("filename="):
                filename = tok[9:].strip().strip('"')
        if not name:
            continue
        if filename:
            ct = headers.get(b"content-type", b"application/octet-stream").decode("utf-8", "replace")
            files[name] = {"filename": filename, "content_type": ct, "data": body}
        else:
            fields[name] = body.decode("utf-8", "replace")
    return fields, files


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "signspeak"
    sys_version = ""

    def log_message(self, fmt, *args):
        sys.stdout.write("%s %s mode=%s\n" % (self.command, self.path, MODE))
        sys.stdout.flush()

    # ---------- CORS ----------
    def _allowed_cors_origin(self):
        """Return the Origin to echo in Access-Control-Allow-Origin, or None.

        Only https://tibozhao.github.io is allowed cross-origin. Same-origin
        requests (Origin netloc == Host) need no CORS header at all.
        """
        origin = (self.headers.get("Origin") or "").strip()
        if not origin:
            return None
        if origin == ALLOWED_ORIGIN:
            return origin
        host = (self.headers.get("Host") or "").strip().lower()
        netloc = origin.split("://", 1)[1] if "://" in origin else origin
        netloc = netloc.strip("/").lower()
        if host and netloc == host:
            return None  # same-origin: browser needs no CORS header
        return None      # unknown cross-origin: emit no CORS header

    def _send(self, status, body, content_type="application/json", extra_headers=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type or "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Vary", "Origin")
        acao = self._allowed_cors_origin()
        if acao:
            self.send_header("Access-Control-Allow-Origin", acao)
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _read_body(self):
        """Read the request body with a hard size cap.

        Returns bytes, or None if an error response was already sent.
        """
        te = (self.headers.get("Transfer-Encoding") or "").strip().lower()
        if te and te != "identity":
            self.close_connection = True
            self._send(411, {"error": "length required",
                             "detail": "chunked request bodies are not supported"},
                       extra_headers={"Connection": "close"})
            return None

        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            return b""
        try:
            length = int(raw_len)
        except (TypeError, ValueError):
            self.close_connection = True
            self._send(400, {"error": "invalid Content-Length"},
                       extra_headers={"Connection": "close"})
            return None
        if length < 0:
            self.close_connection = True
            self._send(400, {"error": "invalid Content-Length"},
                       extra_headers={"Connection": "close"})
            return None
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            self._send(413, {"error": "payload too large",
                             "limit_bytes": MAX_BODY_BYTES},
                       extra_headers={"Connection": "close"})
            return None
        if length == 0:
            return b""

        buf = bytearray()
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(remaining, 65536))
            if not chunk:
                break
            buf.extend(chunk)
            remaining -= len(chunk)
        if remaining > 0:
            # client truncated the body mid-flight; do not reuse the socket
            self.close_connection = True
        return bytes(buf)

    # ---------- OPTIONS ----------
    def do_OPTIONS(self):
        origin = (self.headers.get("Origin") or "").strip()
        self.send_response(204)
        self.send_header("Vary", "Origin")
        self.send_header("Allow", "GET, POST, OPTIONS")
        if origin == ALLOWED_ORIGIN:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, Accept")
            self.send_header("Access-Control-Max-Age", "600")
        self.end_headers()

    # ---------- GET ----------
    def do_GET(self):
        if self.path == "/" or self.path == "/index.html":
            path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
            try:
                with open(path, "rb") as f:
                    data = f.read()
                self._send(200, data, "text/html; charset=utf-8")
            except FileNotFoundError:
                self._send(404, {"error": "index.html not found"})
            return
        if self.path == "/api/health":
            self._send(200, {"ok": True, "mode": MODE, "endpoints": ENDPOINTS,
                             "upstream_calls": upstream_calls()})
            return
        if self.path.startswith("/api/jobs/"):
            parts = self.path.split("/")
            if len(parts) >= 5:
                kind = parts[3]
                job_id = parts[4]
                if MODE == "live":
                    result, status, err = poll_job(kind, job_id)
                    if err:
                        self._send(status, err)
                        return
                    self._send(status, result)
                else:
                    self._send(200, {"status": "completed", "mode": "mock"})
                return
        self._send(404, {"error": "not found"})

    # ---------- POST ----------
    def do_POST(self):
        path_only = self.path.split("?", 1)[0]
        if path_only.startswith("/api/"):
            allowed, retry_after = check_rate_limit(self.client_address[0])
            if not allowed:
                self.close_connection = True
                self._send(429, {"error": "rate_limited",
                                 "detail": "too many requests",
                                 "retry_after": retry_after},
                           extra_headers={"Retry-After": str(retry_after),
                                          "Connection": "close"})
                return
        raw = self._read_body()
        if raw is None:
            return
        ctype = self.headers.get("Content-Type", "")
        if self.path == "/api/sign-translations":
            self._sign_translations(raw, ctype)
        elif self.path == "/api/sign-generations":
            self._sign_generations(raw, ctype)
        elif self.path == "/api/audio-transcriptions":
            self._audio_transcriptions(raw, ctype)
        elif self.path == "/api/audio-speech":
            self._audio_speech(raw, ctype)
        elif self.path == "/api/realtime/client-secret":
            self._realtime_secret(raw)
        else:
            self._send(404, {"error": "not found"})

    # ---------- Sign translations (IRIS) ----------
    def _sign_translations(self, raw, ctype):
        fields, files = ({}, {})
        if "multipart/form-data" in (ctype or ""):
            fields, files = parse_multipart(raw, ctype)
        else:
            try:
                fields = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                fields = {}

        pid = fields.get("phrase_id") if isinstance(fields, dict) else None
        if pid in PHRASES:
            self._send(200, {"status": "done", "text": PHRASES[pid], "mode": "phrase",
                             "note": "Phrase library bypasses recognition"})
            return

        if MODE == "live":
            file_entry = files.get("file") or files.get("video") or files.get("audio")
            base64_data, mime = None, None
            if file_entry:
                base64_data = base64.b64encode(file_entry["data"]).decode("ascii")
                mime = file_entry["content_type"] or "video/mp4"
            elif fields.get("data"):
                base64_data = fields["data"]
                mime = fields.get("mime_type") or "video/mp4"

            if not base64_data:
                self._send(400, {"error": "missing file/data", "mode": "live"})
                return

            payload = {"model": MODEL_IRIS,
                       "input": {"data": base64_data, "mime_type": mime}}
            parsed, status, err = _json_upstream("POST", "/sign/translations", payload)
            if err:
                self._send(status, err)
                return
            job_id = parsed.get("id") if isinstance(parsed, dict) else None
            if not job_id:
                self._send(status, parsed)
                return
            result, pstatus, perr = poll_job("translations", job_id)
            if perr:
                self._send(pstatus, perr)
                return
            self._send(200, {
                "status": result.get("status", "completed"),
                "text": result.get("text", ""),
                "segments": result.get("segments", []),
                "mode": "live",
            })
            return

        self._send(200, {"status": "done", "text": "I have an appointment today.",
                         "segments": [], "confidence": 0.92, "mode": "mock",
                         "note": "Mock result — connect Sign-Speak key for live IRIS recognition"})

    # ---------- Sign generations (avatar) ----------
    def _sign_generations(self, raw, ctype):
        if "multipart/form-data" in (ctype or ""):
            fields, _files = parse_multipart(raw, ctype)
        else:
            try:
                fields = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                fields = {}
        text = fields.get("text", "") if isinstance(fields, dict) else ""

        if MODE == "live":
            payload = {"model": MODEL_SIGN, "input": {"text": text}}
            parsed, status, err = _json_upstream("POST", "/sign/generations", payload)
            if err:
                self._send(status, err)
                return
            job_id = parsed.get("id") if isinstance(parsed, dict) else None
            if not job_id:
                self._send(status, parsed)
                return
            result, pstatus, perr = poll_job("generations", job_id)
            if perr:
                self._send(pstatus, perr)
                return
            out = (result.get("output") or {}) if isinstance(result, dict) else {}
            self._send(200, {
                "status": result.get("status", "completed"),
                "video_url": out.get("url"),
                "file_id": out.get("file_id"),
                "duration_sec": out.get("duration_sec"),
                "mode": "live",
            })
            return

        self._send(200, {"status": "done", "avatar_text": text, "mode": "mock",
                         "note": "Mock avatar — live generation needs Sign-Speak key"})

    # ---------- Audio transcriptions (ASR) ----------
    def _audio_transcriptions(self, raw, ctype):
        fields, files = ({}, {})
        if "multipart/form-data" in (ctype or ""):
            fields, files = parse_multipart(raw, ctype)
        else:
            try:
                fields = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                fields = {}

        if MODE == "live":
            file_entry = files.get("file") or files.get("audio")
            base64_data, mime = None, None
            if file_entry:
                base64_data = base64.b64encode(file_entry["data"]).decode("ascii")
                mime = file_entry["content_type"] or "audio/wav"
            elif isinstance(fields, dict) and fields.get("data"):
                base64_data = fields["data"]
                mime = fields.get("mime_type") or "audio/wav"

            if not base64_data:
                self._send(400, {"error": "missing file/data", "mode": "live"})
                return

            payload = {"model": MODEL_ASR,
                       "input": {"data": base64_data, "mime_type": mime}}
            parsed, status, err = _json_upstream("POST", "/audio/transcriptions", payload)
            if err:
                self._send(status, err)
                return
            job_id = parsed.get("id") if isinstance(parsed, dict) else None
            if not job_id:
                self._send(status, parsed)
                return
            result, pstatus, perr = poll_job("transcriptions", job_id)
            if perr:
                self._send(pstatus, perr)
                return
            self._send(200, {
                "status": result.get("status", "completed"),
                "text": result.get("text", ""),
                "segments": result.get("segments", []),
                "mode": "live",
            })
            return

        text_hint = None
        if isinstance(fields, dict):
            text_hint = fields.get("text_hint")
        self._send(200, {"text": text_hint or "Please take a seat.", "mode": "mock"})

    # ---------- Audio speech (TTS) ----------
    def _audio_speech(self, raw, ctype):
        if "multipart/form-data" in (ctype or ""):
            fields, _files = parse_multipart(raw, ctype)
        else:
            try:
                fields = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                fields = {}
        text = fields.get("text", "") if isinstance(fields, dict) else ""

        if MODE == "live":
            payload = {"model": MODEL_TTS, "input": text}
            parsed, status, err = _json_upstream("POST", "/audio/speech", payload)
            if err:
                self._send(status, err)
                return
            if isinstance(parsed, (bytes, bytearray)):
                self._send(status, bytes(parsed), "audio/mpeg")
            else:
                self._send(status, parsed)
            return

        self._send(200, {"mode": "mock", "note": "browser voice fallback"})

    # ---------- Realtime secret ----------
    def _realtime_secret(self, raw):
        if MODE == "live":
            parsed, status, err = _json_upstream("POST", "/realtime/client_secrets", {})
            if err:
                self._send(status, err)
                return
            if isinstance(parsed, dict):
                parsed.setdefault("mode", "live")
            self._send(status, parsed)
            return
        self._send(200, {"mode": "mock", "error": "realtime needs live key"})


def main():
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    sys.stdout.write("Serving on http://%s:%d/ mode=%s\n" % (HOST, PORT, MODE))
    sys.stdout.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
