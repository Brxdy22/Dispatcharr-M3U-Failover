"""HTTP 52x notice: confirmed only when every mirror, parked too, fails repeatedly."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import failover as F  # noqa: E402

A, B = "http://a.example", "http://b.example"


class Outage(unittest.TestCase):
    def setUp(self):
        self.real = F.login_status
        self.account = F.Account("Provider A", 0, [A, B])
        self.account.creds = ("u", "p")
        self.asked = []
        F.HOSTS.reset([A, B])

    def tearDown(self):
        F.login_status = self.real
        F.HOSTS.reset([A, B])

    def confirm(self, answers):
        def fake(url, creds, egress=None):
            self.asked.append(url)
            return answers(url)
        F.login_status = fake
        return F.outage_confirmed(self.account, 1.0, wait=lambda s: None)

    def test_verdict(self):
        self.assertTrue(F.exit_down([520, 524]))
        self.assertTrue(F.exit_down([520, 403, 0]))
        for statuses in ([520, 200], [520, 502], [520, 401], [403, 403], [0, 0], [525], []):
            self.assertFalse(F.exit_down(statuses), statuses)

    def test_all_mirrors_down_every_sweep(self):
        self.assertTrue(self.confirm(lambda u: 520))
        self.assertEqual(len(self.asked), 2 * F.OUTAGE_SWEEPS)

    def test_one_dead_mirror_is_not_an_outage(self):
        self.assertFalse(self.confirm(lambda u: 520 if u == A else 200))

    def test_parked_mirror_is_asked_and_unparked(self):
        for _ in range(F.DEAD_AFTER):
            F.HOSTS.fail(B, "connect")
        self.assertFalse(self.confirm(lambda u: 403 if u == A else 200))
        self.assertFalse(F.HOSTS.is_parked(B))

    def test_blip_clears_on_a_later_sweep(self):
        self.assertFalse(self.confirm(lambda u: 520 if len(self.asked) <= 2 else 200))

    def test_real_success_or_egress_down_aborts(self):
        self.account.last_ok = 2.0
        self.assertFalse(self.confirm(lambda u: 520))
        self.account.last_ok = 0.0
        self.assertFalse(self.confirm(lambda u: None))

    def test_watch_sends_one_notice(self):
        sent = []
        saved = F.outage_confirmed, F.send_outage_notice
        F.outage_confirmed, F.send_outage_notice = lambda a, t: True, sent.append
        try:
            for _ in range(3):
                F.outage_watch(self.account)
                for t in F.threading.enumerate():
                    if t.name == "outage-watch":
                        t.join(2)
        finally:
            F.outage_confirmed, F.send_outage_notice = saved
        self.assertEqual(sent, [self.account])


if __name__ == "__main__":
    unittest.main()
