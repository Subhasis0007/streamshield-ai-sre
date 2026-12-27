import os, sys, time, unittest
os.environ["STREAMSHIELD_TRAFFIC"] = "0"  # deterministic: drive traffic manually
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import main

def drive(svc, n=20):
    return [main.call_service(svc, "test") for _ in range(n)]

class TestMeasured(unittest.TestCase):
    def setUp(self):
        main.FAULT.update(kind=None, since=None)
        main.VERSION["playback-api"] = "v2.4.1"
        for d in main.SAMPLES.values():
            d.clear()

    def test_healthy_measured(self):
        drive("playback-api"); drive("recommendation")
        s = main.stats("playback-api")
        self.assertEqual(s["requests"], 20)
        self.assertEqual(s["error_rate"], 0.0)
        self.assertLess(s["p95_ms"], 100)  # real measured, no fault

    def test_bad_deploy_really_fails_then_recovers(self):
        main.trigger("bad_deploy")
        drive("playback-api", 30)
        s = main.stats("playback-api")
        self.assertGreater(s["error_rate"], 0.4)  # measured failures, not a constant
        d = main.diagnose()
        self.assertIn("Rollback", d["recommended_remediation"])
        self.assertIn("measured error_rate=", d["diagnosis"])
        r = main.remediate()
        self.assertEqual(r["status"], "resolved")
        self.assertEqual(r["recovery_probe"]["error_rate"], 0.0)
        self.assertIsNotNone(r["mttr_s"])

    def test_latency_fault_really_slows(self):
        drive("recommendation", 10)
        base = main.stats("recommendation")["p95_ms"]
        main.trigger("latency")
        drive("recommendation", 10)
        self.assertGreater(main.stats("recommendation")["p95_ms"], base + 200)
        d = main.diagnose()
        self.assertIn("cache", d["diagnosis"].lower())
        main.remediate()

    def test_unsigned_blocked(self):
        inc = main.trigger("unsigned")
        self.assertEqual(inc["status"], "blocked")

if __name__ == "__main__":
    unittest.main()
