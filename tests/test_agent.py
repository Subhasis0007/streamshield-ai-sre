import os, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import main

class TestAgent(unittest.TestCase):
    def test_latency_diagnose_remediate(self):
        main.trigger("latency")
        d = main.diagnose()
        self.assertIn("cache", d["diagnosis"].lower())
        r = main.remediate()
        self.assertEqual(r["status"], "resolved")
        self.assertIsNotNone(r["mttr_s"])
    def test_unsigned_blocked(self):
        inc = main.trigger("unsigned")
        self.assertEqual(inc["status"], "blocked")
    def test_bad_deploy_rollback(self):
        main.trigger("bad_deploy")
        self.assertIn("Rollback", main.diagnose()["recommended_remediation"])
        main.remediate()

if __name__ == "__main__":
    unittest.main()
