"""Check pilot launch guards and detachment without SSH or lab services."""

import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest


SOURCE = Path(__file__).with_name("lab.sh")


def executable(path, body):
    path.write_text("#!/bin/bash\n" + body)
    path.chmod(0o755)


class PilotLaunchTest(unittest.TestCase):
    def test_invalid_arguments_fail_before_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            script = Path(directory) / "deploy/lab.sh"
            script.parent.mkdir()
            shutil.copyfile(SOURCE, script)
            for arguments in (["0"], ["2"], ["1", "3"], ["--invalid"]):
                with self.subTest(arguments=arguments):
                    result = subprocess.run(
                        ["bash", str(script), "pilot", *arguments],
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn("usage: deploy/lab.sh pilot [1|3]", result.stderr)

    def test_busy_harness_blocks_deployment(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "deploy").mkdir()
            script = root / "deploy/lab.sh"
            shutil.copyfile(SOURCE, script)
            (root / ".gitignore").write_text("deploy/hosts.env\ndeploy/test-key\ndeploy/known_hosts\n")
            (root / "deploy/test-key").touch()
            (root / "deploy/known_hosts").touch()
            (root / "deploy/hosts.env").write_text(
                f"LAB_HOST=example.invalid\nLAB_USER=test-user\nLAB_PORT=22\n"
                f"LAB_DIR={root}\nLAB_SSH_KEY=deploy/test-key\nLAB_KNOWN_HOSTS=deploy/known_hosts\n"
            )
            fake_bin = root / "fake-bin"
            fake_bin.mkdir()
            executable(fake_bin / "git", "exit 0\n")
            executable(fake_bin / "ssh", 'exec bash -c "${!#}"\n')
            executable(fake_bin / "pgrep", "exit 0\n")
            for command in ("go", "rsync"):
                executable(fake_bin / command, 'touch "$DEPLOY_MARKER"\nexit 91\n')
            marker = root / "deployment-started"
            result = subprocess.run(
                ["bash", str(script), "pilot", "1"],
                env={**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"],
                     "DEPLOY_MARKER": str(marker), "LAB_SSH_OPTS": ""},
                capture_output=True, text=True, timeout=5,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("another harness is already running", result.stderr)
            self.assertFalse(marker.exists(), "deployment touched an active campaign")
            self.assertFalse((root / "bin").exists(), "build started before the idle check")

    @unittest.skipUnless(hasattr(os, "setsid"), "requires Unix process sessions")
    def test_launcher_returns_with_the_pilot_detached(self):
        payload = SOURCE.read_text().split("<<'REMOTE'\n", 1)[1].split("\nREMOTE", 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scripts = root / "experiments/scripts"
            scripts.mkdir(parents=True)
            executable(scripts / "pilot.sh", """
printf 'pilot %s %s\\n' "$1" "$2"
printf 'stderr captured\\n' >&2
if read -r unexpected; then exit 92; fi
sleep 30
""")
            fake_bin = root / "fake-bin"
            fake_bin.mkdir()
            executable(fake_bin / "pgrep", "exit 1\n")
            setsid = fake_bin / "setsid"
            setsid.write_text(f"#!{sys.executable}\nimport os, sys\nos.setsid()\nos.execvp(sys.argv[1], sys.argv[1:])\n")
            setsid.chmod(0o755)
            pid_file = root / "experiments/out/pilot.pid"
            try:
                result = subprocess.run(
                    ["bash", "-s", "--", "test-user", "1"], input=payload,
                    cwd=root, env={**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"]},
                    capture_output=True, text=True, timeout=5,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("pilot started detached", result.stdout)
                pid = int(pid_file.read_text())
                self.assertEqual(os.getsid(pid), pid)
                log = root / "experiments/out/pilot.log"
                self.assertTrue(log.is_symlink())
                self.assertIn("pilot test-user 1", log.read_text())
                self.assertIn("stderr captured", log.read_text())
            finally:
                if pid_file.exists():
                    try:
                        os.killpg(int(pid_file.read_text()), signal.SIGTERM)
                    except ProcessLookupError:
                        pass


if __name__ == "__main__":
    unittest.main()
