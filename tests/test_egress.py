"""Tests for 1.6 egress (second tunnel). Run: python3 -I tests/test_egress.py

The provider hosts are *.invalid names: only the fake proxy can reach them, so any connect that
skips the proxy fails the test (the point: no direct fallback, ever)."""
import base64, http.client, http.server, importlib.util, json, os, socket, sys, tempfile, threading, unittest

d = tempfile.mkdtemp()
os.environ.update(CONFIG=d + "/upstreams.conf", UPTIME_LOG=d + "/uptime.log", DNS_TIMEOUT="1",
                  EGRESS_USER="u", EGRESS_PASSWORD="p", CONNECT_TIMEOUT="2")
spec = importlib.util.spec_from_file_location("fo", os.path.join(os.path.dirname(__file__), "..", "failover.py"))
fo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fo)

SEEN = []  # (host:port) the proxy was asked to CONNECT to
AUTH = "Basic " + base64.b64encode(b"u:p").decode()


def serve(handler, cls=http.server.ThreadingHTTPServer):
    srv = cls(("127.0.0.1", 0), handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class Up(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        if self.path.startswith("/movie/") and self.headers["Host"].startswith("prov.invalid"):
            self.send_response(302); self.send_header("Location", "http://video.invalid/v.mkv")
            self.send_header("Content-Length", "0"); self.end_headers(); return
        if self.path.startswith("/player_api.php") and self.headers["Host"].startswith("prov.invalid"):
            body = b'{"user_info": {"auth": 1}}'
        else:
            body = b"VIDEO"
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers()
        self.wfile.write(body)


class Proxy(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_CONNECT(self):
        if self.headers.get("Proxy-Authorization") != AUTH:
            self.send_response(407); self.end_headers(); return
        SEEN.append(self.path)
        up = socket.create_connection(self.server.upstream)
        self.send_response(200); self.end_headers(); self.wfile.flush()

        def pipe(a, b):
            try:
                while True:
                    data = a.recv(65536)
                    if not data:
                        break
                    b.sendall(data)
            except OSError:
                pass
            try:
                b.shutdown(socket.SHUT_WR)
            except OSError:
                pass

        t = threading.Thread(target=pipe, args=(up, self.connection), daemon=True); t.start()
        pipe(self.connection, up)
        t.join(5)
        up.close()
        self.close_connection = True


class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.up = serve(Up)
        cls.proxy = serve(Proxy)
        cls.proxy.upstream = cls.up.server_address
        cls.egress = f"http://127.0.0.1:{cls.proxy.server_address[1]}"

    def account(self, egress):
        acct = fo.Account("E", 0, ["http://prov.invalid"], egress)
        fo.ACCOUNTS.clear(); fo.ACCOUNTS["E"] = acct
        srv = serve(fo.make_handler(acct), fo.Server)
        self.addCleanup(srv.shutdown)
        return acct, srv.server_address[1]

    def get(self, port, path):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        c.request("GET", path)
        r = c.getresponse()
        return r.status, r.read()

    def test_api_redirect_and_stream_go_through_proxy(self):
        SEEN.clear()
        acct, port = self.account(self.egress)
        self.assertEqual(self.get(port, "/player_api.php?username=a&password=b")[0], 200)
        self.assertEqual(self.get(port, "/movie/a/b/1.mkv"), (200, b"VIDEO"))  # redirect followed
        self.assertIn("prov.invalid:80", SEEN)
        self.assertIn("video.invalid:80", SEEN)

    def test_bench_and_probe_use_proxy(self):
        SEEN.clear()
        self.assertTrue(fo._bench_once("http://prov.invalid", ("a", "b"), self.egress)["ok"])
        self.assertEqual(fo.uptime_probe("http://prov.invalid", self.egress)[0], 200)
        self.assertEqual(SEEN, ["prov.invalid:80"] * 2)

    def test_proxy_down_is_an_error_not_direct(self):
        hits = []

        class Direct(Up):
            def do_GET(self):
                hits.append(self.path); super().do_GET()

        direct = serve(Direct)
        dead = "http://127.0.0.1:1"
        acct = fo.Account("E", 0, [f"http://127.0.0.1:{direct.server_address[1]}"], dead)
        fo.ACCOUNTS.clear(); fo.ACCOUNTS["E"] = acct
        srv = serve(fo.make_handler(acct), fo.Server)
        self.addCleanup(srv.shutdown)
        self.assertEqual(self.get(srv.server_address[1], "/player_api.php")[0], 502)
        self.assertEqual(fo.uptime_probe(acct.urls[0], dead), (None, 0))
        self.assertFalse(fo._bench_once(acct.urls[0], ("a", "b"), dead)["ok"])
        self.assertEqual(hits, [])
        self.assertEqual(acct.bad_until, {})  # the mirror is not blamed

    def test_wrong_proxy_login(self):
        conn = fo.open_conn(fo.urlsplit("http://prov.invalid"), 2,
                            egress=self.egress.replace("//", "//x:y@"))
        with self.assertRaises(fo.EgressDown):
            conn.connect()

    def test_config(self):
        path = d + "/c.conf"
        with open(path, "w") as f:
            f.write("[a]\nport = 1\nhttp://a.invalid\n[c]\nport = 2\negress = http://10.0.0.1:8888  # b\nhttp://c.invalid\n")
        eg = {}
        self.assertEqual(sorted(fo.load_config(path, eg)), ["a", "c"])
        self.assertEqual(eg, {"c": "http://10.0.0.1:8888"})
        with open(path, "w") as f:
            f.write("[c]\nport = 2\negress = nonsense\n")
        with self.assertRaises(ValueError):
            fo.load_config(path)

    def test_sort_and_url_writes_keep_egress(self):
        with open(fo.CONFIG, "w") as f:
            f.write("[c]\nport = 2\negress = http://10.0.0.1:8888\nhttp://a.invalid\nhttp://b.invalid\n")
        urls = ["http://a.invalid", "http://b.invalid"]
        ranked = fo._rank(urls, {u: [{"ok": True, "status": 200, "total": 0.1, "ip": None}] for u in urls})
        fo._write_sorted({"c": ranked}, "now")
        eg = {}
        fo.load_config(fo.CONFIG, eg)
        self.assertEqual(eg, {"c": "http://10.0.0.1:8888"})
        fo.write_urls("c", ["http://b.invalid", "http://a.invalid"])
        eg = {}
        cfg = fo.load_config(fo.CONFIG, eg)
        self.assertEqual(cfg["c"][1], ["http://b.invalid", "http://a.invalid"])
        self.assertEqual(eg, {"c": "http://10.0.0.1:8888"})


if __name__ == "__main__":
    unittest.main()
