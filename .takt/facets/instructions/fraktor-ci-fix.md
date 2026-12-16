{extends:merge-ci-fix}

## Local verification

Apply fraktor-enforcement to the verification requested above.
Read AGENTS.md and docs/guides/enforcement.md before choosing commands.
Use only light local checks for the changed paths.
Never run a full workspace Cargo build or test suite locally.
Leave heavy verification to PR CI.

In ci-fix.md, distinguish local results from pending CI checks.
