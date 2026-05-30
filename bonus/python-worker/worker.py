import hashlib
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer


PORT = int(os.environ.get("PORT", "8091"))


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/analyze":
            self.respond(404, {"error": "not found"})
            return

        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
        except json.JSONDecodeError:
            self.respond(400, {"error": "invalid json"})
            return

        text = payload.get("text", "")
        words = [token for token in text.split() if token]
        response = {
            "worker": "python-worker",
            "stack": "Python standard library",
            "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
            "word_count": len(words),
            "line_count": len(text.splitlines()) or 1,
            "longest_word": max(words, key=len, default="")
        }
        self.respond(200, response)

    def log_message(self, fmt, *args):
        return

    def respond(self, status, payload):
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    print(f"python bonus worker listening on :{PORT}")
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
