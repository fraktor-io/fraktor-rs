# Testing and verification

English | [日本語](testing-and-verification.ja.md)

## Before opening a pull request

For documentation-only changes, run `bash scripts/check_fast_gates.sh` from the repository root. For site changes, also [build and verify both languages](development-setup.md).

For Rust or formal specification changes, see [pre-PR verification](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/enforcement.md) to decide which checks to run locally and which to leave to CI.

## Rust testing rules

Port the Pekko spec as a test and confirm it fails before you implement the behavior. See the [testing guide](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md) for how to scale real-time waits and handle failing cases.

## Quint, MBT, and Lean 4

When you change a state transition, update the Quint specification and replay its traces through the Rust implementation. Follow the [Quint and MBT guide](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md) to check that the replay detects incorrect behavior. For proofs of pure decision logic, use the [Lean 4 and Aeneas guide](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/lean-aeneas.md).

## Nightly fuzzing

The Fuzz workflow runs the `cargo-fuzz` targets in `fuzz/` nightly and on demand. A crash uploads the failing input. Follow the [fuzzing guide](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md) to minimize it and add a regression test.

## Bug shift-left analysis

For each bug your PR closes, identify the earliest stage that could have caught it. Follow the [shift-left procedure](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md) to document the check you added or explain why you did not add one.

## Related guides

- [Contributing to fraktor-rs](contributing.md)
- [Development setup](development-setup.md)
- [Documentation policy](documentation-policy.md)
