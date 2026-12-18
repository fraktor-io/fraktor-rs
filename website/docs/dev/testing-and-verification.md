# Testing and verification

English | [日本語](testing-and-verification.ja.md)

## Before opening a pull request

For documentation-only changes, run `bash scripts/check_fast_gates.sh` from the repository root. For site changes, also [build and verify both languages](development-setup.md).

For Rust changes, check formatting, run Clippy and run the tests you changed locally. Run `npx quint test <path-to-spec.qnt>` and Apalache for changed `.qnt` files. Regenerate the Lean extraction when you change Rust code covered by a Lean target.

Leave the full `scripts/check_pr.sh` run and Lean proof checks to PR CI. CI uses the diff to select changed crates, their dependents and affected Quint and Lean targets.

The fast gates call `tools/xtask` to run `check-workflows` for the selected checks. Docs CI builds the site, checks links in the generated pages, runs semantic verification, and checks public content for private identifiers.

## Rust testing rules

Follow these standards when porting Apache Pekko v2.0.0 specs or adding Rust tests:

- **Test-first porting**: Port upstream test cases before implementing behavior and confirm the initial failure.
- **Reasoned `#[ignore]`**: Every `#[ignore]` attribute must include a non-empty reason (`scripts/check_ignored_tests.py`). When an ignored test references an open bug issue, remove the `#[ignore]` in the pull request that closes that issue.
- **Time dilation**: Apply `FRAKTOR_TEST_TIME_FACTOR` (for example via `TestKitSettings::dilated`) to every real-time sleep or timeout (`scripts/check_test_time_factor.py`). If the API scales its timeout internally, pass the original duration. The guaranteed factor range is `1.0` to `3.0` (default `1.0`, local verification `2.0`, CI `3.0`). `Duration::ZERO` and virtual-clock advances are exempt.
- **`no_std` and dependency checks**: Keep `fraktor-actor` building for embedded targets with `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`. Verify Cargo dependency licenses with `python3 scripts/check_cargo_deny_licenses.py`.

## Quint, MBT, and Lean 4

Behavioral changes involving state transitions, ordering, locking, retries, reentrancy, or concurrency require formal verification in the same pull request:

1. **Quint specifications**: Update or add a specification under `crates/*/specs/*.qnt` grounded in Apache Pekko v2.0.0 semantics. Register configs as one file per entry under `quint-verify/<spec>.json`.
2. **Real-path MBT and negative controls**: Connect every executable `.qnt` specification 1:1 to a Rust MBT replay registered under `mbt-replays/<id>.json` and `ledger/mbt-targets/<id>.json`. Include a negative control reproducing the pre-fix or mutated behavior and assert the exact first diverging action and state difference.
3. **Lean 4 proofs**: Extract pure decision logic into `*-domain` crates and prove theorems under `tools/lean/` using Quint invariants and actions as the behavioral master. Register each target in `tools/lean/targets/<Name>.json`, run builds via `tools/lean/scripts/build.sh`, never leave `sorry` or `admit`, and avoid `omega` in favor of `scalar_tac` or `agrind`.

## Nightly fuzzing

The Fuzz workflow runs the `cargo-fuzz` targets in `fuzz/` nightly and on demand. A crash uploads the failing input. Follow the [fuzzing guide](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md) to minimize it and add a regression test.

## Bug shift-left analysis

Every pull request that closes a `bug` issue must include a `## Shift-Left Analysis` section validated by `scripts/bug_pr_shift_left.py`. For each bug the pull request closes, use its issue number as `N` in `Stage`, `Added check` and `Reason not added`. For example, use `Stage #1282:` for issue #1282.

- Write `Stage #<N>:` naming the earliest catching stage (`Design`, `Spec`, `Quint`, `Static Analysis`, `Test Strength`, `Review`, or `CI/Ops`).
- For `Added check #<N>:`, give the check file’s path enclosed in backticks or cite a follow-up issue number. The path must appear in the PR diff. If no check applies, explain why under `Reason not added #<N>:`.
- Classify the escape cause into the four verification categories (missing spec transition, unseparated pure logic or missing Lean proof, missing real-path MBT wiring, or risks outside Quint and Lean such as locking and `unsafe` code) and land the corresponding strengthening change in the same pull request.

## Related guides

- [Contributing to fraktor-rs](contributing.md)
- [Development setup](development-setup.md)
- [Documentation policy](documentation-policy.md)
