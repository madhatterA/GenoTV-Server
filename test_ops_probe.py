import threading
import unittest
import io
from contextlib import contextmanager, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import ops_probe


@contextmanager
def fake_server(statuses):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "http://example.invalid/never-follow")
                self.end_headers()
                return
            status = statuses.get(path, 404)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, _format, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


class OpsProbeTests(unittest.TestCase):
    def test_health_and_expected_success_failure_routes_with_admin_disabled(self):
        with fake_server({"/healthz": 200, "/ready": 200, "/downstream": 503, "/metrics": 404}) as base:
            results = ops_probe.probe(
                base,
                routes=(("/ready", 200), ("/downstream", 503)),
                admin_state="disabled",
            )
        self.assertTrue(all(result.ok for result in results), results)
        self.assertEqual([result.actual for result in results[-4:]], [404, 404, 404, 404])

    def test_database_health_can_be_expected_unavailable(self):
        with fake_server({"/healthz": 503, "/metrics": 404}) as base:
            results = ops_probe.probe(base, health_status=503)
        self.assertTrue(all(result.ok for result in results), results)

    def test_unexpected_route_failure_is_reported(self):
        with fake_server({"/healthz": 200, "/route": 503, "/metrics": 404}) as base:
            results = ops_probe.probe(base, routes=(("/route", 200),))
        route = next(result for result in results if result.path == "/route")
        self.assertFalse(route.ok)
        self.assertEqual(route.actual, 503)

    def test_enabled_admin_checks_challenge_and_rejects_anonymous_session(self):
        with fake_server({
            "/healthz": 200,
            "/admin": 200,
            "/admin/api/captcha": 200,
            "/admin/api/session": 401,
            "/metrics": 404,
        }) as base:
            results = ops_probe.probe(base, admin_state="enabled")
        self.assertTrue(all(result.ok for result in results), results)

    def test_probe_rejects_non_loopback_and_external_route_targets(self):
        with self.assertRaisesRegex(ValueError, "loopback"):
            ops_probe.probe("http://example.invalid:8080")
        with self.assertRaisesRegex(ValueError, "local absolute path"):
            ops_probe.probe("http://127.0.0.1:8080", routes=(("//example.invalid/x", 200),))

    def test_redirect_is_observed_without_following_external_location(self):
        with fake_server({"/healthz": 200, "/metrics": 404}) as base:
            results = ops_probe.probe(base, routes=(("/redirect", 302),))
        self.assertTrue(all(result.ok for result in results), results)

    def test_command_reports_success_and_failure_route_responses(self):
        with fake_server({"/healthz": 200, "/ok": 200, "/bad": 503, "/metrics": 404}) as base:
            output = io.StringIO()
            with redirect_stdout(output):
                success = ops_probe.main(["--base-url", base, "--route", "/ok=200"])
                failure = ops_probe.main(["--base-url", base, "--route", "/bad=200"])
        self.assertEqual(success, 0)
        self.assertEqual(failure, 1)
        self.assertIn("PASS GET /ok: expected 200, got 200", output.getvalue())
        self.assertIn("FAIL GET /bad: expected 200, got 503", output.getvalue())

    def test_drift_health_and_14day_hot_hit_rate_thresholds_and_alert_dry_run(self):
        class FakeCursor:
            def __init__(self, row, cols):
                self._row = row
                self.description = [(c,) for c in cols]

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, _sql, _params=None):
                pass

            def fetchone(self):
                return self._row

        class FakeConn:
            def __init__(self, responses):
                self._responses = list(responses)

            def cursor(self):
                row, cols = self._responses.pop(0)
                return FakeCursor(row, cols)

        clean_cols = (*ops_probe.DRIFT_ZERO_COLUMNS, "hot_unsynced_meili")
        clean_conn = FakeConn([
            (tuple([0] * len(ops_probe.DRIFT_ZERO_COLUMNS) + [12]), clean_cols),
            ((1000, 972), ("total_queries", "hot_queries")),
        ])
        drift_ok = ops_probe.check_catalog_drift_health(clean_conn, max_hot_unsynced=5000)
        rate_ok = ops_probe.check_hot_hit_rate(clean_conn, days=14, min_rate=0.95)
        self.assertTrue(drift_ok.ok)
        self.assertTrue(rate_ok.ok)
        self.assertEqual(rate_ok.hit_rate, 0.972)
        self.assertIsNone(ops_probe.build_alert_payload(drift=drift_ok, hot_rate=rate_ok))

        bad_conn = FakeConn([
            (tuple([0] * (len(ops_probe.DRIFT_ZERO_COLUMNS) - 1) + [1, 6200]), clean_cols),
            ((1000, 910), ("total_queries", "hot_queries")),
        ])
        drift_bad = ops_probe.check_catalog_drift_health(bad_conn, max_hot_unsynced=5000)
        rate_bad = ops_probe.check_hot_hit_rate(bad_conn, days=14, min_rate=0.95)
        self.assertFalse(drift_bad.ok)
        self.assertFalse(rate_bad.ok)
        alert = ops_probe.build_alert_payload(drift=drift_bad, hot_rate=rate_bad)
        self.assertIsNotNone(alert)
        self.assertEqual(alert["failure_count"], 3)
        ok, detail = ops_probe.dispatch_alert("https://alerts.genotv.net/hook", alert, dry_run=True)
        self.assertTrue(ok)
        self.assertIn("hot_unsynced_meili=6200", detail)
        self.assertIn("hot_hit_rate=0.91", detail)

    def test_external_health_probe_and_dry_run_alert_on_failure(self):
        with fake_server({"/healthz": 200, "/metrics": 404, "/ext-ok": 200, "/ext-down": 503}) as base:
            output = io.StringIO()
            with redirect_stdout(output):
                code = ops_probe.main([
                    "--base-url", base,
                    "--external-url", f"{base}/ext-ok",
                    "--external-url", f"{base}/ext-down",
                    "--alert-dry-run",
                ])
        self.assertEqual(code, 1)
        self.assertIn(f"PASS GET {base}/ext-ok: expected 200, got 200", output.getvalue())
        self.assertIn(f"FAIL GET {base}/ext-down: expected 200, got 503", output.getvalue())
        self.assertIn("ALERT SENT: dry-run alert", output.getvalue())


if __name__ == "__main__":
    unittest.main()
