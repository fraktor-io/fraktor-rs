# SPDX-License-Identifier: Apache-2.0
"""Static tables and stub scripts for check_workflows_check_pr.py."""

from __future__ import annotations

IGNORED_FLAGS = {"--locked", "--quiet"}

STUBBED_SCRIPTS = (
    "scripts/local_rust_pause_guard.py",
    "scripts/select_fast_gates.py",
    "scripts/check_fast_gates.sh",
    "scripts/check_crate_dependencies_test.py",
    "scripts/check_crate_dependencies.py",
    "scripts/syn_check_at_base.sh",
    "scripts/check_cargo_deny_licenses_test.py",
    "scripts/check_cargo_deny_licenses.py",
    "scripts/check_execution_host_definers_test.py",
    "scripts/check_execution_host_definers.py",
    "scripts/check_kernel_source_tests_manifest_test.py",
    "scripts/check_kernel_source_tests_manifest.py",
    "scripts/condition_one_coverage.py",
    "tools/execution-host-link-check/check_test.py",
    "tools/execution-host-link-check/check.py",
    "tools/embedded-link-check/check_test.py",
    "tools/embedded-link-check/check.py",
    "tools/quint-shards-domain/differential.py",
)

GIT = '#!/bin/sh\n[ "$1" = grep ] && exit 1\necho 0000000000000000000000000000000000000000\n'
CARGO = """#!/bin/sh
printf '%s\\t%s\\n' "${RUSTFLAGS:-}" "$*" >> "$CHECK_PR_CARGO_LOG"
# no-test-support verify: only the default build of the verify crate has adaptor-std.
if [ "$1" = tree ]; then
  case " $* " in
    *" --no-default-features "*|*" -i "*) ;;
    *) echo fraktor-actor-adaptor-std ;;
  esac
fi
"""
SCOPE = "#!/usr/bin/env python3\nimport os\nprint(os.environ.get('CHECK_PR_SCOPE', ''))\n"
JOB_SELECTION = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "print(os.environ['CHECK_PR_ALL_JOBS'] if sys.argv[-1] == 'all' else os.environ.get('CHECK_PR_JOBS', ''))\n"
)
MBT_SELECTION = (
    "#!/usr/bin/env python3\nimport os, subprocess, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
    "if '--' in sys.argv:\n    sys.exit(subprocess.run(sys.argv[sys.argv.index('--') + 1:]).returncode)\n"
)
RECORD = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
)
RECORD_SHELL = '#!/bin/sh\necho "${0#./} $*" >> "$CHECK_PR_SCRIPT_LOG"\n'
NOT_LISTED = "#!/usr/bin/env python3\nimport sys\nsys.exit(1)\n"
TOOLS = ("qemu-arm", "arm-linux-gnueabi-gcc", "rustc")
RUSTUP = (
    "#!/bin/sh\n"
    "printf 'thumbv6m-none-eabi\\nthumbv7em-none-eabihf\\n"
    "thumbv8m.main-none-eabihf\\nwasm32-unknown-unknown\\n'\n"
)
NO_FORMAL_TARGETS = "#!/usr/bin/env python3\nprint('{\"targets\": []}')\n"
JQ = "#!/bin/sh\ncat > /dev/null\necho /bin/sh\n"
