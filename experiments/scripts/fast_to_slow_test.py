"""Check transition-session cleanup without touching host services."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class FastToSlowSessionTest(unittest.TestCase):
    def test_failed_pilot_restores_upgrade_timer_even_if_kernel_probe_fails(self):
        script = Path(__file__).with_name("fast-to-slow.sh")
        for kernel_failure in (False, True):
            with self.subTest(kernel_failure=kernel_failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                destination = root / "experiments/scripts/fast-to-slow.sh"
                destination.parent.mkdir(parents=True)
                shutil.copyfile(script, destination)
                fake_bin = root / "fake-bin"
                fake_bin.mkdir()

                def executable(path, body):
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("#!/bin/bash\n" + body)
                    path.chmod(0o755)

                executable(fake_bin / "flock", "exit 0\n")
                executable(fake_bin / "pgrep", "exit 1\n")
                executable(fake_bin / "sha256sum", "printf 'fake protocol digest\\n'\n")
                executable(fake_bin / "sudo", 'shift\nexec "$@"\n')
                executable(fake_bin / "systemctl", """
case "$1" in
    is-active) [ "$3" = apt-daily-upgrade.timer ] ;;
    start|stop) printf '%s %s\\n' "$1" "$2" >> "$SESSION_TRACE" ;;
    *) exit 90 ;;
esac
""")
                executable(fake_bin / "uname", """
count=0
if [ -f "$KERNEL_COUNT" ]; then read -r count < "$KERNEL_COUNT"; fi
count=$((count + 1))
printf '%s\\n' "$count" > "$KERNEL_COUNT"
if [ "$count" -gt 1 ] && [ "$FAIL_KERNEL_AFTER" = 1 ]; then exit 9; fi
printf 'test-kernel\\n'
""")
                executable(root / "bin/linux-amd64/labrun", """
printf 'pilot failed\\n' >> "$SESSION_TRACE"
exit 7
""")
                analyzer = root / "experiments/analysis/fast_to_slow.py"
                analyzer.parent.mkdir(parents=True)
                analyzer.write_text('raise SystemExit("analysis must not follow a failed pilot")\n')
                scenario = root / "experiments/scenarios/09-fast-to-slow.json"
                scenario.parent.mkdir(parents=True)
                scenario.write_text("{}\n")
                trace = root / "calls.txt"
                environment = {
                    **os.environ, "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"],
                    "SESSION_TRACE": str(trace), "KERNEL_COUNT": str(root / "kernel-count.txt"),
                    "FAIL_KERNEL_AFTER": "1" if kernel_failure else "0",
                }
                result = subprocess.run(
                    ["/bin/bash", str(destination), "test-user", "1"],
                    env=environment, capture_output=True, text=True, timeout=10,
                )
                expected_status = 1 if kernel_failure else 7
                self.assertEqual(result.returncode, expected_status, result.stderr)
                self.assertEqual(trace.read_text().splitlines(), [
                    "stop apt-daily-upgrade.timer", "pilot failed", "start apt-daily-upgrade.timer",
                ])
                sessions = list((root / "experiments/out/fast-to-slow-sessions").iterdir())
                self.assertEqual(len(sessions), 1)
                self.assertEqual((sessions[0] / "exit-status.txt").read_text(), f"{expected_status}\n")


if __name__ == "__main__":
    unittest.main()
