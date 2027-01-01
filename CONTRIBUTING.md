# Contributing to fraktor-rs

Thank you for your interest in fraktor-rs. This guide covers how the repository is organized, how to check a change on your machine, and what a pull request needs before it can merge.

Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report security vulnerabilities privately as [SECURITY.md](SECURITY.md) describes, never in a public issue. To report an accessibility barrier, see [ACCESSIBILITY.md](ACCESSIBILITY.md).

## Before you start

1. Search the [existing issues](https://github.com/fraktor-io/fraktor-rs/issues) for your bug or idea.
2. If you want to report a difference from Apache Pekko, check [the recorded differences](docs/pekko-differences/README.md) first. A listed difference names its tracking issue.
3. If no issue covers the work, [open one](https://github.com/fraktor-io/fraktor-rs/issues/new/choose) with the bug report or enhancement request template.
4. If the change is large, agree on a split in the issue before you write code. Each part must pass its checks and be useful on its own.

## Repository overview

Library crates sit exactly two levels below `crates/`, at `crates/<group>/<role>`. The group is a subsystem such as `actor`, `stream`, `remote`, or `persistence`. The role says what the crate may depend on.

| Role | Contents |
| --- | --- |
| `domain` | Pure value objects and decision logic, without I/O |
| `port` | Traits through which a kernel reaches its environment |
| `kernel` | The execution logic, written against the port traits |
| `adaptor-<name>` | Port implementations for one environment, such as `adaptor-std` or `adaptor-tokio` |
| `bundle` | The crate that users depend on, which connects a kernel to its adaptors |

Test support crates (`actor-testkit`, `actor-testkit-typed`, `stream-testkit`, `remote-testkit`, `persistence-testkit`) and the persistence plugin conformance suite (`persistence-tck`) are independent top-level groups (for example `crates/<group>/bundle`), not roles.

The [crate groups index in the README](README.md#crate-groups) links to each group's `crates/<group>/README.md`, and the [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) on `docs.fraktor.io` tracks per-crate status. Runnable examples are in [`examples/`](examples/README.md).

### `no_std` support

Kernels build without the standard library, so the same actor code runs on a server and on a Cortex-M microcontroller. Outside its tests, a kernel must not use `std` or `#[cfg(feature = "std")]`. Code that needs an operating system or an async runtime belongs in an adaptor.

### Apache Pekko compatibility

fraktor-rs follows [Apache Pekko v2.0.0](https://github.com/apache/pekko/tree/v2.0.0). Compatibility has three parts, and a matching public API alone is not enough:

- The public API, including its defaults.
- The internal execution model, such as mailbox ownership, dispatcher handoff, scheduling, supervision, and stopping.
- The implementation model, meaning how the upstream code divides the work.

Idiomatic Rust is welcome where it preserves all three. A faster or simpler design that changes one of them is still a difference, and the project fixes differences. If Rust or `no_std` makes the upstream behavior impossible, describe the constraint in an issue. A maintainer must approve the difference before the pull request adds it to [`docs/pekko-differences/`](docs/pekko-differences/README.md).

In the pull request description, cite the Pekko v2.0.0 files and lines that you compared your change with.

### Clean-room and dependency policy

fraktor-rs is licensed under [Apache-2.0](LICENSE-APACHE). Follow these rules so that every line can stay under that license:

- Base your work on Apache Pekko v2.0.0, the Rust standard library, and the public API documentation of dependencies.
- Do not read, translate, or copy OpenJDK sources, or any other code under GPL, LGPL, or AGPL.
- Do not read, translate, or copy code under the Business Source License (BSL). This includes Akka 2.7 and later.
- Do not translate Scala or Java code line by line, even from Pekko. Write original Rust that keeps the same behavior and the same division of work.
- Add a dependency only when the change cannot do without it. [`deny.toml`](deny.toml) lists the accepted licenses, and CI rejects the others.

The [clean-room policy](docs/guides/porting-and-design.md#9-clean-room-policy-no-gpl-family-code-or-dependencies) has the full rules and the exceptions for two crate families.

## Set up your environment

Install Rust with [rustup](https://rustup.rs/). `rust-toolchain.toml` pins the toolchain, and `rustup` installs that version on first use. The check scripts also need `jq`, Node.js 22 or later, [`uv`](https://docs.astral.sh/uv/), and [`cargo-make`](https://github.com/sagiegurari/cargo-make).

```sh
rustup target add thumbv7em-none-eabihf wasm32-unknown-unknown
npm ci
```

`check_pr.sh` stops if it needs one of these Rust targets and it is not installed. A change that affects `fraktor-edge` also needs `thumbv6m-none-eabi` and `thumbv8m.main-none-eabihf`. `npm ci` installs the pinned version of Quint among other tools.

## Check your change

While you work, run the checks for the crates you touch. Replace `<crate>` with a package name such as `fraktor-stream-kernel`.

```sh
cargo fmt --check
cargo clippy -p <crate> --all-targets -- -D warnings
cargo test -p <crate>
```

If you change a `no_std` crate, build it for an embedded target too:

```sh
cargo check -p <crate> --no-default-features --target thumbv7em-none-eabihf
```

Before you open a pull request, run the script that fits the change:

| Change | Command |
| --- | --- |
| Code or specifications | `bash scripts/check_pr.sh` |
| Documentation only | `bash scripts/check_fast_gates.sh` |

`check_pr.sh` selects light checks from your diff and ends with a list of the checks that it leaves to CI. The full workspace tests and the full Lean proof build run in CI, so you do not need to run them locally. [Pre-PR Verification](docs/guides/enforcement.md) explains the selection.

## Tests and formal verification

What a change needs depends on what it touches. A typo fix needs none of the following.

### Tests come first

When you port behavior from Pekko, port the matching upstream spec case first. Run it and confirm that it fails for the expected reason, and then implement the behavior. When you fix a bug, start with a test that reproduces it.

### Quint specifications and replay

A change to state transitions, ordering, locking, or concurrency also changes a [Quint](https://quint-lang.org/) specification (`.qnt`). Each executable specification has a matching model-based test (MBT), which replays the traces of the model against the real Rust code.

Include a negative control in the same pull request. A negative control replays a deliberately broken version and shows that the test rejects it. See [Quint and MBT](docs/guides/testing-and-verification.md#3-quint-and-mbt).

### Lean 4 proofs

Pure decision logic belongs in a `*-domain` crate. [Aeneas](https://github.com/AeneasVerif/aeneas) translates that Rust code to Lean 4, where a proof covers every input, including zero, maximum, and failure cases. See the [Lean 4 and Aeneas guide](docs/guides/lean-aeneas.md).

### Structural rules

[`tools/syn-check`](tools/syn-check/README.md) enforces rules that Clippy does not cover, such as one public type per file and the boundary between ports and adaptors. The checker has no suppression comments. If it reports your code, change the structure of the code.

If you are new to Quint or Lean, say so in the issue or the draft pull request, and ask for help with that part.

## Commits and pull requests

- Write issues, commits, and pull requests in English.
- Use [Conventional Commits](https://www.conventionalcommits.org/) in the form `type(scope): subject`, for example `fix(remote): free failure detectors outside the creation lock`.
- Keep each commit to one concern.
- Do not add AI signatures or `Co-Authored-By` trailers to commit messages.
- Open the pull request as a draft and fill in the template. A maintainer marks it ready for review after the checks pass.
- Write `Closes #N` for an issue that the pull request fully resolves, and `Part of #N` for one that it resolves in part.
- If the pull request fixes a bug, explain why no earlier check caught the bug, and add the missing check where you can. [Bug Shift-Left](docs/guides/testing-and-verification.md#4-bug-shift-left) describes this section.
- When you answer a review comment with a code change, push the fix first. Then reply with the commit hash.

## Where to find more

- [Developer guides](docs/guides/README.md) cover coding rules, porting, testing, and the GitHub workflow.
- [AGENTS.md](AGENTS.md) lists every rule beside the command that checks it.
- [Differences from Apache Pekko](docs/pekko-differences/README.md) records where behavior still differs from v2.0.0.
