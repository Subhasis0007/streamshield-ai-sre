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

class TestObservability(unittest.TestCase):
    def test_histogram_counters_move_with_real_calls(self):
        before = main.COUNTERS["playback-api"]["ok"] + main.COUNTERS["playback-api"]["error"]
        hist_before = main.HIST["playback-api"][-1]
        drive("playback-api", 5)
        after = main.COUNTERS["playback-api"]["ok"] + main.COUNTERS["playback-api"]["error"]
        self.assertEqual(after - before, 5)
        self.assertEqual(main.HIST["playback-api"][-1] - hist_before, 5)
        # cumulative buckets are monotonic non-decreasing
        b = main.HIST["playback-api"]
        self.assertEqual(b, sorted(b))
    def test_loki_payload_shape(self):
        p = main.loki_payload({"ts": 1700000000.0, "service": "playback-api", "level": "ERROR", "msg": "x"})
        stream = p["streams"][0]
        self.assertEqual(stream["stream"]["app"], "streamshield")
        self.assertTrue(stream["values"][0][0].isdigit())
        self.assertIn("playback-api", stream["values"][0][1])

class TestLLMExtract(unittest.TestCase):
    def test_reasoning_content_fallback(self):
        r={"choices":[{"message":{"content":None,"reasoning_content":"<think>x</think>Rollback playback-api."}}]}
        self.assertEqual(main.extract_llm_text(r),"Rollback playback-api.")
    def test_content_preferred(self):
        r={"choices":[{"message":{"content":"Root cause: bad deploy.","reasoning_content":"noise"}}]}
        self.assertEqual(main.extract_llm_text(r),"Root cause: bad deploy.")

class TestLiveData(unittest.TestCase):
    def test_pipeline_anomaly_dlq(self):
        import live_data
        recs=[{"source":"open-meteo","city":"Test","temperature_c":20.0} for _ in range(10)]
        live_data.process(recs)
        found=live_data.process([{"source":"open-meteo","city":"Test","temperature_c":60.0},
                                 {"source":"usgs","place":"X","magnitude":6.1},
                                 {"source":"bad"}])
        self.assertGreaterEqual(len(found),2)
        st=live_data.state(); self.assertGreaterEqual(st["dlq"],1); self.assertGreater(st["consumed"],0)
    def test_canary_experiment(self):
        inc=main.trigger("canary"); self.assertIn(inc["status"],("promoted","rolled-back"))
