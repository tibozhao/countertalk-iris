import os
import sys
import json
import threading
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM_BASE = "https://api.sign-speak.com/v1"
API_KEY = os.environ.get("SIGNSPEAK_API_KEY", "")
MODE = "live" if API_KEY.startswith("s8k_") else "mock"
HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8765"))
MAX_UPSTREAM = 200
TIMEOUT = 30

_lock = threading.Lock()
_upstream_calls = 0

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
    if not bump_upstream():
        return None, None, 429
    url = UPSTREAM_BASE + path
    headers = {"Authorization": "Bearer " + API_KEY}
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
        raw = e.read()
        ct = e.headers.get("Content-Type", "application/json") if e.headers else "application/json"
        status = e.code
    except Exception as e:
        return None, "application/json", 502, {"error": str(e), "mode": "live"}
    if status >= 400:
        return None, "application/json", status, {"error": "upstream error", "upstream_status": status, "mode": "live"}
    if "audio" in (ct or ""):
        return raw, ct, status, None
    try:
        parsed = json.loads(raw.decode("utf-8")) if raw else {}
    except Exception:
        parsed = {"raw": raw.decode("utf-8", "replace")}
    if isinstance(parsed, dict):
        parsed.setdefault("mode", "live")
    return parsed, "application/json", status, None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stdout.write("%s %s mode=%s\n" % (self.command, self.path, MODE))
        sys.stdout.flush()

    def _send(self, status, body, content_type="application/json"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type or "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > 0:
            return self.rfile.read(length)
        return b""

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
            self._send(200, {"ok": True, "mode": MODE, "endpoints": ENDPOINTS, "upstream_calls": upstream_calls()})
            return
        if self.path.startswith("/api/jobs/"):
            parts = self.path.split("/")
            if len(parts) >= 5:
                kind = parts[3]
                job_id = parts[4]
                if MODE == "live":
                    if kind == "translations":
                        up = "/sign/translations/" + job_id
                    elif kind == "generations":
                        up = "/sign/generations/" + job_id
                    else:
                        self._send(400, {"error": "unknown kind", "mode": MODE})
                        return
                    parsed, ct, status, err = upstream_request("GET", up)
                    if err:
                        self._send(status, err)
                        return
                    self._send(status, parsed, ct)
                else:
                    self._send(200, {"status": "done", "mode": "mock"})
                return
        self._send(404, {"error": "not found"})

    def do_POST(self):
        raw = self._read_body()
        ctype = self.headers.get("Content-Type", "")
        if self.path == "/api/sign-translations":
            self._sign_translations(raw, ctype)
        elif self.path == "/api/sign-generations":
            self._sign_generations(raw)
        elif self.path == "/api/audio-transcriptions":
            self._audio_transcriptions(raw, ctype)
        elif self.path == "/api/audio-speech":
            self._audio_speech(raw)
        elif self.path == "/api/realtime/client-secret":
            self._realtime_secret(raw)
        else:
            self._send(404, {"error": "not found"})

    def _sign_translations(self, raw, ctype):
        if "multipart/form-data" in (ctype or "") and MODE == "live":
            parsed, ct, status, err = upstream_request("POST", "/sign/translations", raw, ctype)
            if err:
                self._send(status, err)
                return
            self._send(status, parsed, ct)
            return
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            payload = {}
        pid = payload.get("phrase_id")
        if pid in PHRASES:
            self._send(200, {"status": "done", "text": PHRASES[pid], "mode": "phrase",
                             "note": "Phrase library bypasses recognition"})
            return
        self._send(200, {"status": "done", "text": "I have an appointment today.",
                         "confidence": 0.92, "mode": "mock",
                         "note": "Mock result — connect Sign-Speak key for live IRIS recognition"})

    def _sign_generations(self, raw):
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            payload = {}
        text = payload.get("text", "")
        if MODE == "live":
            body = json.dumps({"text": text, "model": "iris.5.glance"})
            parsed, ct, status, err = upstream_request("POST", "/sign/generations", body, "application/json")
            if err:
                self._send(status, err)
                return
            if isinstance(parsed, dict):
                for k in ("url", "video_url", "output_url"):
                    if k in parsed:
                        parsed["video_url"] = parsed[k]
                        break
            self._send(status, parsed, ct)
            return
        self._send(200, {"status": "done", "avatar_text": text, "mode": "mock",
                         "note": "Mock avatar — live generation needs Sign-Speak key"})

    def _audio_transcriptions(self, raw, ctype):
        if MODE == "live" and "multipart/form-data" in (ctype or ""):
            parsed, ct, status, err = upstream_request("POST", "/audio/transcriptions", raw, ctype)
            if err:
                self._send(status, err)
                return
            self._send(status, parsed, ct)
            return
        text_hint = None
        if raw:
            try:
                payload = json.loads(raw.decode("utf-8"))
                text_hint = payload.get("text_hint")
            except Exception:
                pass
        self._send(200, {"text": text_hint or "Please take a seat.", "mode": "mock"})

    def _audio_speech(self, raw):
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            payload = {}
        if MODE == "live":
            body = json.dumps({"text": payload.get("text", "")})
            parsed, ct, status, err = upstream_request("POST", "/audio/speech", body, "application/json")
            if err:
                self._send(status, err)
                return
            self._send(status, parsed, ct)
            return
        self._send(200, {"mode": "mock", "note": "browser voice fallback"})

    def _realtime_secret(self, raw):
        if MODE == "live":
            parsed, ct, status, err = upstream_request("POST", "/realtime/client_secrets", "{}", "application/json")
            if err:
                self._send(status, err)
                return
            self._send(status, parsed, ct)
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
