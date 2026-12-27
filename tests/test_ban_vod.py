"""403 in /__vod_check, ban notice gap across exit changes. Run: python3 -I tests/test_ban_vod.py"""
import http.server, importlib.util, json, os, tempfile, threading, time, unittest, urllib.request

d = tempfile.mkdtemp()
os.environ.update(CONFIG=d + "/upstreams.conf", UPTIME_LOG=d + "/uptime.log")
spec = importlib.util.spec_from_file_location("fo", os.path.join(os.path.dirname(__file__), "..", "failover.py"))
fo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fo)

CODES = {}  # file name -> status
HOOKS = []
ANSWER = {}


def serve(handler):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class Up(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        self.send_response(CODES.get(self.path.rsplit("/", 1)[-1], 206))
        self.send_header("Content-Length", "0"); self.end_headers()


class Hook(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        HOOKS.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        b = json.dumps(ANSWER).encode()
        self.send_response(200); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)


UP, HOOK = serve(Up), serve(Hook)
fo.EXIT_HOOK_URL = f"http://127.0.0.1:{HOOK.server_address[1]}/vod-blocked"


class T(unittest.TestCase):
    def setUp(self):
        HOOKS.clear(); CODES.clear(); fo._BAN_LAST.clear(); fo._BAN_MOVED.clear()
        ANSWER.clear(); ANSWER.update(moved=True, detail="ok")
        self.acct = fo.Account("Y", 0, [f"http://127.0.0.1:{UP.server_address[1]}"])
        fo.ACCOUNTS["Y"] = self.acct
        self.acct.creds = ("u", "p")
        self.acct.canaries = [("movie", "1.mkv"), ("movie", "2.mkv")]
        self.proxy = serve(fo.make_handler(self.acct))

    def tearDown(self):
        self.proxy.shutdown(); self.proxy.server_close()

    def get(self, path):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.proxy.server_address[1]}{path}") as r:
            return json.loads(r.read())

    def test_403_is_refused_and_kept(self):
        CODES.update({"1.mkv": 403, "2.mkv": 404})
        self.assertTrue(self.get("/__vod_check?forget=1")["refused"])
        self.assertEqual(self.acct.canaries, [("movie", "1.mkv")])

    def test_limit_status_is_not_refused(self):
        for code in (401, 458, 460):
            CODES.update({"1.mkv": code, "2.mkv": code})
            self.assertFalse(self.get("/__vod_check")["refused"], code)

    def test_one_playing_title_is_not_refused(self):
        CODES["1.mkv"] = 403
        self.assertFalse(self.get("/__vod_check")["refused"])

    def notify(self):
        fo.ban_hook(self.acct, "h")
        time.sleep(0.5)
        return len(HOOKS)

    def age(self, seconds):
        fo._BAN_LAST["Y"] -= seconds
        if "Y" in fo._BAN_MOVED:
            fo._BAN_MOVED["Y"] -= seconds

    def test_gap_resets_on_move_with_floor(self):
        self.assertEqual(self.notify(), 1)
        self.age(8)
        self.assertEqual(self.notify(), 1)  # same exit: full gap
        self.get("/__before_move")
        self.assertEqual(self.notify(), 2)  # new exit
        self.get("/__before_move")
        self.assertEqual(self.notify(), 2)  # floor: no storm

    def test_moved_moments_ago_keeps_short_pause(self):
        ANSWER["detail"] = "the exit moved moments ago"
        self.acct.backoff = 300
        self.acct.trip("t")
        self.assertEqual(self.notify(), 1)
        self.assertTrue(25 < self.acct.paused() <= 30)
        self.age(30)
        self.assertEqual(self.notify(), 2)  # not held for the full gap

    def test_real_move_clears_pause(self):
        self.acct.trip("t")
        self.notify()
        self.assertEqual(self.acct.paused(), 0)


unittest.main(verbosity=0)
