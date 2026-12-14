# #1021 / #964: Choosing the Execution Host for `no_std` Kernel Unit Tests

English | [日本語](./issue-1021-kernel-test-host.ja.md)

Status: Proceeding with T1' (owner decision; prerequisite for #931 S10). T1 in the options table below was superseded by T1' after the `links` resolution experiment (appendix) showed a conflict in root workspace resolution.

## What Is Happening

- #1012 removed the test-only host (`kernel/tests/std_execution_host.rs`) and the `not(test)` switch (#990), following the owner ruling that production code must not contain test-only branches.
- Consequently, `cargo test -p fraktor-actor --lib --no-default-features --features test-support` links `NoopExecutionHost` from the bundle's `no_std` branch. That host neither catches panics nor reports execution context IDs.
- Kernel tests that rely on catching actor panics or detecting reentrancy via context IDs panic during reentrancy checks and stall during teardown (#1021, run 47319968458).

## Why the Current Crate Layout Cannot Fix This

- The kernel unit test binary links the `fraktor-actor` library itself (built with `cfg(test)`) along with its dependencies and dev-dependencies.
- Only the bundle's `lib.rs` defines the execution-host symbols, selecting between the `std` host and the `noop` host by feature (design §2.8). Choosing a different host only during tests would require a `cfg(test)` switch in production code, which is forbidden.
- Adding a second host as a dev-dependency introduces duplicate symbols, causing either a link error or silent symbol selection (#999).

## Options

| Option | Design | Production Code Impact | Dependency Direction | Stage |
|:--|:--|:--|:--|:--|
| T1 (superseded by T1') | Once S10 splits the kernel into `fraktor-actor-kernel`, the kernel crate defines no host symbols. Kernel unit tests link symbols from a dev-dependency crate (`tools/kernel-test-host`, `publish = false`, non-production) that depends only on `port` and implements the host with `std::panic::catch_unwind` and per-thread context IDs. | None | `kernel` → (dev) `kernel-test-host` → `port`. However, if `kernel-test-host` sets `links`, root workspace resolution collides with the bundle (`f0abd2388`). Dropping `links` loses duplicate-host rejection (`d50705282`). | Rejected |
| T2 | Same as T1, except the test host crate uses `StdExecutionHost` from `adaptor-std`. | None | Brings `adaptor-std` into the kernel's dev dependency graph, violating dependency direction checks (`normal`, `dev`, `build`). | Rejected |
| T1' (recommended) | A separate workspace `tools/kernel-source-tests` compiles the kernel crate source as its own library via `[lib] path` and adds the `links`-bearing test host as a dev-dependency. The root kernel crate does not know about the test host. | None | The test host stays out of root workspace resolution. The separate workspace resolves only `port` and the test host (`77d4e8bb8`). | S10 |
| T3 | Keep the current layout and gate tests that depend on panic catching or context IDs out under `no_std` via test-side `cfg`. | None (test code only) | Unchanged | Available immediately, but leaves untested gaps and fails #964's requirement that kernel tests run without `std`. |

## Original T1 Shape (Superseded by T1'; See "Revised Recommendation" Below)

- `tools/kernel-test-host`: depends only on `fraktor-actor-port` and defines symbols via `define_execution_host!(KernelTestHost)`. `KernelTestHost` implements `catch` with `std::panic::catch_unwind`, `resume` with `resume_unwind`, and `context_id` with per-thread sequential IDs (matching `adaptor-std`'s `StdExecutionHost` using only `port`).
- Add `kernel-test-host` under `[dev-dependencies]` of `fraktor-actor-kernel`, never under normal dependencies.
- Bundle (`fraktor-actor`) tests continue to use the bundle's host (`adaptor-std` under `std`, `noop` under `no_std`). The bundle does not know about `kernel-test-host`.
- `links`: give `kernel-test-host` the same `links = "fraktor_actor_execution_host"` as the bundle so Cargo rejects any graph containing both (matching prototype B in #999).
- #964 job: `cargo test -p fraktor-actor-kernel --lib --no-default-features --features test-support`. Because the kernel crate has no `std` feature, only the test binary uses `std` while kernel code compiles as `no_std`.

## Verification Plan (At S10, Within Approved Commands)

- Confirm the test host never enters the kernel's normal dependency graph (`cargo tree -e normal -p fraktor-actor-kernel`).
- Add the kernel crate to `scripts/check_crate_dependencies.py`, allowing only `port` and (dev) `kernel-test-host`.
- Confirm tests that failed in #1021 (including the two `death_watch_delivery_order` tests) pass under the kernel crate's `no_std` test run.
- Confirm via a negative control that Cargo rejects graphs containing both the bundle and `kernel-test-host` because of `links`.

## Work Possible Before S10

- Create `tools/kernel-test-host` ahead of S10 and verify it builds against `port` alone (`cargo check --manifest-path tools/kernel-test-host/Cargo.toml`). Until the kernel crate exists, no test binary links it.
- Introduce the #964 CI job in S10 once the kernel crate exists. Running the current `fraktor-actor` lib tests without `std` cannot turn green without T3.

## Appendix: `links` Resolution Control Experiment (Owner-Confirmed, Resolution Only)

On a throwaway branch `probe/1021-links-resolve`, a stand-in kernel crate `crates/fraktor-actor-kernel-probe` was added and checked with `cargo metadata --format-version 1` and `cargo tree -e normal,dev` (resolution only, no build).

| Revision | Test Host Placement | Root Workspace Resolution | Result |
|:--|:--|:--|:--|
| `a988b7241`, `184ca4d6c` | Dev-dependency of stand-in kernel; test host declares its own `[workspace]` (with or without `links`). | Fails | `multiple workspace roots found in the same workspace`. A path dependency inside the root workspace cannot declare its own workspace. |
| `f0abd2388` | Same as above; no separate workspace, `links` enabled. | Fails | `Attempting to resolve a dependency with more than one crate with links=fraktor_actor_execution_host`. The dev-dependency test host and the workspace-member bundle share `links` during unified workspace resolution. |
| `d50705282` | Same as above; no separate workspace, no `links`. | Passes | Stand-in kernel dev graph contains only `port` and the test host, but duplicate-host rejection via `links` is lost. |
| `77d4e8bb8` | Separate workspace `tools/kernel-source-tests` compiles kernel source via `[lib] path` and depends on the `links`-bearing test host as a dev-dependency. Root members do not reference the test host. | Passes | Both root workspace resolution and separate workspace resolution pass (the separate workspace contains only `port` and the test host; without the bundle, `links` does not collide). |

### Revised Recommendation (T1')

- Isolate test-side dependency resolution. `tools/kernel-source-tests` (its own workspace, `publish = false`) compiles the S10 kernel crate source (`crates/fraktor-actor-kernel/src/lib.rs`) as its own library via `[lib] path`, mirrors the kernel crate's dependencies and features, and adds `tools/kernel-test-host` (with `links`) as a dev-dependency.
- Run kernel unit tests via `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support` (#964 job), testing the exact same kernel source.
- The root workspace's kernel crate does not reference the test host (not even as a dev-dependency), so the test host never enters root workspace resolution.
- Because the test host keeps `links`, Cargo still rejects any graph that mixes it with a production host.
- Caveat: `[dependencies]` and `[features]` in `tools/kernel-source-tests` must stay in sync with `crates/fraktor-actor-kernel/Cargo.toml`. Enforce parity in CI with a small manifest comparison script.
- `tools/kernel-test-host` declares no `[workspace]` of its own (it resolves as a path dependency of `tools/kernel-source-tests`). Standalone `cargo check --manifest-path tools/kernel-test-host/Cargo.toml` no longer applies; check it through `tools/kernel-source-tests`.
