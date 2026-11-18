"""Check the recovery probe's point stream framing over local HTTP."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from threading import Thread
import unittest

from recovery_probe import call, query


class RecoveryProbeTest(unittest.TestCase):
    def test_stream_point_and_pre_stream_error(self):
        request = query(45)
        header = b'{"ts":45,"scans":1}\n'
        entry = b'{"scan":0,"entry":{"key":"100001","ts":40,"value":""}}\n'
        done = b'{"done":true,"counts":[1]}\n'
        exchanges = [
            (200, header + entry + done),
            (200, header + b'{"done":true,"counts":[0]}\n'),
            (503, b'{"message":"publication lock timed out"}'),
            (200, header + entry),
            (200, header + entry + done.rstrip()),
            (200, header + entry + done.replace(b'[1]', b'[0]')),
            (200, header + entry + done + entry),
        ]
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                status, body = exchanges[len(requests) - 1]
                self.send_response(status)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            server.timeout = 5

            def serve():
                for _ in exchanges:
                    server.handle_request()

            worker = Thread(target=serve, daemon=True)
            worker.start()
            address = f"http://127.0.0.1:{server.server_port}"
            self.assertEqual((200, {"ts": 45, "scans": [[{"key": "100001", "ts": 40, "value": ""}]]}),
                             call(address, "/stream", request))
            self.assertEqual((200, {"ts": 45, "scans": [[]]}), call(address, "/stream", request))
            self.assertEqual((503, {"message": "publication lock timed out"}), call(address, "/stream", request))
            for _ in exchanges[3:]:
                with self.assertRaises(AssertionError):
                    call(address, "/stream", request)
            worker.join(5)
            self.assertEqual([("/stream", request)] * len(exchanges), requests)


if __name__ == "__main__":
    unittest.main()
