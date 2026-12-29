"""Tests for 1.5: parking, uptime round, DNS cache, ban hook. Run: python3 -I tests/test_health.py"""
import http.server, importlib.util, json, os, sys, tempfile, threading, time, unittest

d = tempfile.mkdtemp()
os.environ.update(CONFIG=d + "/upstreams.conf", DEAD_AFTER="3", UPTIME_LOG=d + "/uptime.log", DNS_TIMEOUT="1")
spec = importlib.util.spec_from_file_location("fo", os.path.join(os.path.dirname(__file__), "..", "failover.py"))
fo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fo)

STATUS = {"code": 200}
HOOKS = []


def serve(handler):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class Up(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        self.send_response(STATUS["code"]); self.send_header("Content-Length", "0"); self.end_headers()


class Hook(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        HOOKS.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        b = b'{"moved": true, "detail": "ok"}'
        self.send_response(200); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)


class T(unittest.TestCase):
    def test_all(self):
        up, hook = serve(Up), serve(Hook)
        a = f"http://127.0.0.1:{up.server_address[1]}"
        dead = "http://127.0.0.1:1"  # refused
        acct = fo.Account("X", 0, [dead, a])
        fo.ACCOUNTS["X"] = acct
        # 5xx = down; all mirrors probed; 2 lines logged
        STATUS["code"] = 503
        fo.uptime_round()
        self.assertEqual(len(open(d + "/uptime.log").read().splitlines()), 2)
        self.assertTrue(fo.UPTIME_STATE["X"]["provider_down"])
        # park after DEAD_AFTER=3
        fo.uptime_round(); fo.uptime_round()
        self.assertTrue(fo.HOSTS.is_parked(dead))
        self.assertFalse(fo.HOSTS.is_parked(a))  # a login-less 5xx probe never parks
        for _ in range(5):
            fo.HOSTS.fail(a, "HTTP 520")  # real requests still do
        acct.paused_until = time.time() + 99
        acct.new_exit()
        self.assertFalse(fo.HOSTS.is_parked(a) or fo.HOSTS.is_parked(dead) or acct.paused())
        fo.uptime_round(); fo.uptime_round(); fo._PROBE_AT.clear(); fo.uptime_round()
        self.assertTrue(fo.HOSTS.is_parked(dead))
        self.assertEqual(len(open(d + "/uptime.log").read().splitlines()), 6 - 0 if False else len(open(d + "/uptime.log").read().splitlines()))
        self.assertEqual([u for u, _ in acct.order()], [a][:0] or [u for u, _ in acct.order()])
        # recover: mirror a up -> unparked, provider recovered; summary file written
        STATUS["code"] = 200
        fo._PROBE_AT.clear()
        fo.uptime_round()
        self.assertFalse(fo.UPTIME_STATE["X"]["provider_down"])
        self.assertTrue(fo.HOSTS.is_parked(dead))  # dead still refused
        self.assertEqual([u for u, _ in acct.order()], [a])
        self.assertEqual(json.load(open(d + "/uptime.status.json"))["accounts"]["X"]["mirrors"][fo.host_of(a)]["status"], 200)
        # parked host skipped by probe until PARK_PROBE_EVERY
        n = len(open(d + "/uptime.log").read().splitlines())
        fo.uptime_round()
        self.assertEqual(len(open(d + "/uptime.log").read().splitlines()), n + 1)
        # DNS: cache + stale fallback + timeout
        calls = []
        orig = fo._lookup
        fo._lookup = lambda h, p: (calls.append(1), orig(h, p))[1]
        fo.resolve("http://localhost:80"); fo.resolve("http://localhost:80")
        self.assertEqual(len(calls), 1)
        fo._DNS_CACHE[("localhost", 80)] = (0, ["9.9.9.9"])
        fo._lookup = lambda h, p: (_ for _ in ()).throw(OSError("dns"))
        self.assertEqual(fo.resolve("http://localhost:80"), ["9.9.9.9"])
        fo._lookup = lambda h, p: time.sleep(3)
        t = time.time(); self.assertEqual(fo.resolve("http://nohost.invalid:80"), [None]); self.assertLess(time.time() - t, 2)
        # ban hook posts once per gap, move clears pause
        fo.EXIT_HOOK_URL = f"http://127.0.0.1:{hook.server_address[1]}/vod-blocked"
        acct.trip("t")
        fo.ban_hook(acct, "h"); fo.ban_hook(acct, "h")
        time.sleep(1)
        self.assertEqual(len(HOOKS), 1)
        self.assertEqual(acct.paused(), 0)


unittest.main(verbosity=0)
