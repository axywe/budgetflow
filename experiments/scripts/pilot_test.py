"""Check pilot orchestration and service restoration without touching a host."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class PilotSessionTests(unittest.TestCase):
    def run_session(self, root, failure):
        script = root / "experiments/scripts/pilot.sh"
        script.parent.mkdir(parents=True)
        shutil.copyfile(Path(__file__).with_name("pilot.sh"), script)
        fake_bin = root / "fake-bin"
        fake_bin.mkdir()

        def executable(path, body):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/bash\n" + body)
            path.chmod(0o755)

        executable(fake_bin / "flock", "exit 0\n")
        executable(fake_bin / "pgrep", "exit 1\n")
        executable(fake_bin / "sha256sum", "exit 0\n")
        executable(fake_bin / "sudo", 'shift\nexec "$@"\n')
        executable(fake_bin / "systemctl", '''
case "$1" in
    is-active) [ "$3" = apt-daily-upgrade.timer ] ;;
    start|stop) printf '%s %s\\n' "$1" "$2" >> "$SESSION_TRACE" ;;
    *) exit 90 ;;
esac
''')
        executable(fake_bin / "uname", '''
if [ -f "$KERNEL_COUNT" ] && [ "$FAILURE" = kernel ]; then exit 9; fi
touch "$KERNEL_COUNT"
printf 'test-kernel\\n'
''')
        executable(root / "bin/linux-amd64/labrun", '''
printf 'labrun %s\\n' "$*" >> "$SESSION_TRACE"
if [ "$FAILURE" = calibration ]; then exit 7; fi
''')
        executable(fake_bin / "python3", '''
printf 'analysis\\n' >> "$SESSION_TRACE"
if [ "$FAILURE" = analysis ]; then exit 8; fi
while [ "$#" -gt 0 ]; do
    if [ "$1" = --output ]; then printf '{"valid":true}\\n' > "$2"; exit 0; fi
    shift
done
exit 90
''')
        environment = {**os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"],
                       "SESSION_TRACE": str(root / "calls.txt"), "FAILURE": failure,
                       "KERNEL_COUNT": str(root / "kernel-count.txt")}
        result = subprocess.run(["/bin/bash", str(script), "test-user", "3"],
                                env=environment, capture_output=True, text=True, timeout=10)
        sessions = list((root / "experiments/out/pilot-sessions").iterdir())
        self.assertEqual(len(sessions), 1)
        return result, sessions[0], (root / "calls.txt").read_text().splitlines()

    def test_failed_calibration_or_setup_stops_and_restores_timer(self):
        for failure, status, batches in (("calibration", 7, 1), ("analysis", 8, 2), ("kernel", 1, 7)):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                result, session, calls = self.run_session(Path(directory), failure)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual(sum(c.startswith("labrun ") for c in calls), batches)
                self.assertEqual(calls[0], "stop apt-daily-upgrade.timer")
                self.assertEqual(calls[-1], "start apt-daily-upgrade.timer")
                self.assertEqual((session / "stage.txt").read_text(), "failed\n")
                self.assertEqual((session / "exit-status.txt").read_text(), f"{status}\n")

    def test_success_calibrates_then_checks_one_pair_before_resuming_three(self):
        with tempfile.TemporaryDirectory() as directory:
            result, session, calls = self.run_session(Path(directory), "none")
            self.assertEqual(result.returncode, 0, result.stderr)
            batches = [c for c in calls if c.startswith("labrun ")]
            self.assertEqual(len(batches), 7)
            self.assertIn("-mode calibrate -repetitions 3", batches[0])
            self.assertTrue(all("-repetitions 1" in call for call in batches[1:4]))
            self.assertTrue(all("-repetitions 3" in call for call in batches[4:]))
            self.assertTrue(all("-out experiments/out/pilot-sessions/" in call for call in batches))
            self.assertTrue((session / "report.json").is_file())
            self.assertEqual((session / "stage.txt").read_text(), "complete\n")
            self.assertEqual((session / "exit-status.txt").read_text(), "0\n")


if __name__ == "__main__":
    unittest.main()
