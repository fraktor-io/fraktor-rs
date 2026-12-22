# SPDX-License-Identifier: Apache-2.0
"""Build the test binaries used by MBT selection and report Cargo failures."""

import concurrent.futures
import json
import os
import subprocess
import sys
import threading
from pathlib import Path

from mbt_test_sharding import strip_libtest_filters


def report_build_failure(stdout, stderr):
    limit = 20
    diagnostic_count = 0
    errors = []
    others = []
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            event = None
        if isinstance(event, dict) and event.get("reason") == "compiler-message":
            diagnostic_count += 1
            message = event.get("message")
            level = None
            if isinstance(message, dict):
                level = message.get("level", "diagnostic")
                line = message.get("rendered") or f"{level}: {message.get('message', line)}"
            group = errors if level == "error" else others
            if len(group) < limit:
                group.append(line.rstrip())
        elif "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for diagnostic in (errors + others)[:limit]:
        print(diagnostic, file=sys.stderr)
    if diagnostic_count > limit:
        print(f"... {diagnostic_count - limit} more diagnostics omitted", file=sys.stderr)
    lines = stderr.splitlines()
    for line in lines[:-50]:
        if "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for line in lines[-50:]:
        print(line, file=sys.stderr)


def test_binaries(cargo_args):
    build = subprocess.run(
        ["cargo", "test", *cargo_args, "--no-run", "--message-format=json"],
        capture_output=True,
        text=True,
        errors="replace",
    )
    if build.returncode:
        report_build_failure(build.stdout, build.stderr)
        build.check_returncode()
    binaries = []
    for line in build.stdout.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") == "compiler-artifact" and message["profile"]["test"] and message.get("executable"):
            binaries.append(message)
    return binaries


def parse_test_threads(libtest_args):
    arguments = iter(libtest_args)
    for argument in arguments:
        if argument == "--":
            break
        if argument == "--test-threads":
            value = next(arguments, None)
            if value and value.isdigit() and int(value) > 0:
                return int(value)
        elif argument.startswith("--test-threads="):
            value = argument.split("=", 1)[1]
            if value.isdigit() and int(value) > 0:
                return int(value)
    return None


def run_single_test(executable, cwd, flags, test_name):
    env = {**os.environ, "CARGO_MANIFEST_DIR": str(cwd), "FRAKTOR_MBT_TEST_NAME": test_name}
    command = [executable, *flags, "--exact", test_name]
    result = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, errors="replace")
    return test_name, result


def _report_test_result(label, result, nocapture, print_lock):
    with print_lock:
        if result.returncode == 0:
            print(f"test {label} ... ok", flush=True)
            if nocapture and result.stdout:
                sys.stdout.write(result.stdout)
            if nocapture and result.stderr:
                sys.stderr.write(result.stderr)
            return True
        print(f"test {label} ... FAILED (exit {result.returncode})", flush=True)
        if result.stdout:
            sys.stdout.write(result.stdout)
        if result.stderr:
            sys.stderr.write(result.stderr)
        return False


def run_isolated_tests(targets, libtest_args):
    """Run each selected test in its own process with FRAKTOR_MBT_TEST_NAME set (#1982)."""
    flags = strip_libtest_filters(libtest_args)
    jobs = [
        (executable, cwd, test_name)
        for executable, cwd, binary in targets
        if binary.get("listed")
        for test_name in binary["selected"]
    ]
    unlisted = [
        (executable, cwd)
        for executable, cwd, binary in targets
        if not binary.get("listed") and Path(executable).is_file()
    ]
    if not jobs and not unlisted:
        return 0
    nocapture = "--nocapture" in flags
    max_workers = parse_test_threads(libtest_args) or (os.cpu_count() or 1)
    passed, failed, failed_code = 0, 0, 0
    print_lock = threading.Lock()
    worker_count = max(1, min(max_workers, max(1, len(jobs))))
    with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as pool:
        futures = [pool.submit(run_single_test, exe, cwd, flags, name) for exe, cwd, name in jobs]
        for future in concurrent.futures.as_completed(futures):
            name, result = future.result()
            if _report_test_result(name, result, nocapture, print_lock):
                passed += 1
            else:
                failed += 1
                failed_code = failed_code or result.returncode
    for executable, cwd in unlisted:
        env = {**os.environ, "CARGO_MANIFEST_DIR": str(cwd)}
        result = subprocess.run([executable], cwd=cwd, env=env, capture_output=True, text=True, errors="replace")
        if _report_test_result(Path(executable).name, result, nocapture, print_lock):
            passed += 1
        else:
            failed += 1
            failed_code = failed_code or result.returncode
    verdict = "ok" if failed == 0 else "FAILED"
    print(f"test result: {verdict}. {passed} passed; {failed} failed", flush=True)
    return failed_code
