import subprocess
import unittest
from pathlib import Path


class AdminUIJavaScriptTests(unittest.TestCase):
    def test_embedded_dashboard_js_unit_suite(self):
        workdir = Path(__file__).resolve().parent
        proc = subprocess.run(
            ["node", "--test", "admin_ui_test.mjs"],
            cwd=workdir,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(
            proc.returncode,
            0,
            msg=f"node --test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )


if __name__ == "__main__":
    unittest.main()
