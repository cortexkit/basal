"""Planted tests for the tracked local-path guard."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "check-local-paths.py"


class LocalPathChecks(unittest.TestCase):
    def check_source(self, source, name="capture.txt"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "--quiet", str(root)], check=True)
            planted = root / name
            planted.parent.mkdir(parents=True, exist_ok=True)
            planted.write_text(source)
            subprocess.run(["git", "-C", str(root), "add", name], check=True)
            return subprocess.run(
                [sys.executable, str(SCRIPT), "--root", str(root)],
                text=True,
                capture_output=True,
                check=False,
            )

    def test_planted_macos_home_path_is_refused(self):
        source = "/" + "Users" + "/" + "alice" + "/Library"
        result = self.check_source(source)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("capture.txt:1", result.stderr)

    def test_planted_linux_home_path_is_refused(self):
        source = "/" + "home" + "/" + "alice" + "/build"
        result = self.check_source(source)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("capture.txt:1", result.stderr)

    def test_planted_windows_home_path_is_refused(self):
        source = "C:" + "\\" + "Users" + "\\" + "Alice" + "\\" + "build"
        result = self.check_source(source)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("capture.txt:1", result.stderr)

    def test_runner_home_allowed_only_in_release_path_files(self):
        runner_home = "/" + "Users" + "/" + "runner" + "/.cargo/a.rs"
        for name in ("script/release/assets.py", "script/tests/release_assets.py"):
            for source in (runner_home, "/" + "home" + "/" + "runner" + "/a.rs", "C:" + "\\" + "Users" + "\\" + "runner" + "\\a.rs"):
                with self.subTest(name=name, source=source):
                    result = self.check_source(source, name=name)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            other = self.check_source("/" + "Users" + "/" + "alice" + "/project/a.rs", name=name)
            self.assertEqual(other.returncode, 1, other.stdout + other.stderr)
        runnership = self.check_source("/" + "home" + "/" + "runnership" + "/work/a.rs", name="script/tests/release_assets.py")
        self.assertEqual(runnership.returncode, 0, runnership.stdout + runnership.stderr)
        admin = "C:" + "\\" + "Users" + "\\" + "runneradmin" + "\\a.rs"
        admin_test = self.check_source(admin, name="script/tests/release_assets.py")
        self.assertEqual(admin_test.returncode, 0, admin_test.stdout + admin_test.stderr)
        admin_code = self.check_source(admin, name="script/release/assets.py")
        self.assertEqual(admin_code.returncode, 1, admin_code.stdout + admin_code.stderr)
        elsewhere = self.check_source(runner_home)
        self.assertEqual(elsewhere.returncode, 1, elsewhere.stdout + elsewhere.stderr)


class CheckoutLocalPathChecks(unittest.TestCase):
    """Check the real Git index in CI, not a metadata-free snapshot."""

    def test_repository_passes(self):
        result = subprocess.run(
            [sys.executable, str(SCRIPT)], text=True, capture_output=True, check=False
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
