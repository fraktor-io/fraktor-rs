# Rust Coding Rules

English | [日本語](coding-rules.ja.md)

Follow these coding rules when planning, porting, writing, modifying, or reviewing Rust code and tests in `fraktor-rs`.

The first half summarizes rules mechanically enforced by `tools/syn-check` and CI gates. Follow them while writing code rather than fixing them after a gate fails. The authoritative definitions live in `tools/syn-check/README.md` and the rule-to-gate table in [AGENTS.md](../../AGENTS.md). The second half covers design, naming, and verification rules checked in review and tests.

## File and Type Layout

- **`type-per-file`**: Place at most one `pub` `struct`, `enum`, or `trait` per file. Type aliases, unions, and restricted visibility items (such as `pub(crate)`) do not count. Same-named types switched by `#[cfg(...)]` count as one. Test files (`tests/`, `*_test.rs`) are exempt.
- **`mod-file`**: Do not create `mod.rs`. Represent module hierarchies with `foo.rs` and a `foo/` directory.
- **`module-wiring`**: Only the direct parent of a leaf module (a module with no child modules) may re-export using `pub use child::Type;`. Do not write re-exports through `self`, `super`, or `crate`, do not rename with `as`, and do not re-export without going through a child module. Do not re-export items from other crates, `core`, `std`, or grandchild modules. Declare leaf modules with private `mod foo;`. Do not wire modules with `#[path]` or `include!` except `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;`. There are no exceptions by name, path, or crate (including `prelude` modules; #1045). Do not add unrelated re-exports for convenience. Code and tests inside the workspace must import types from their defining crate path (for example `fraktor_actor_kernel::kernel::...`, `fraktor_actor_port::...`).
- **`module-examples`**: Do not place examples under `crates/<crate>/examples/` (provisional; runnable examples live in the top-level `examples/` crate).

## Statement and Test Placement

- **`use-placement`**: Place all `use` statements and bodyless `mod` declarations at the top of the file or module. Do not put `use` inside functions or blocks. Test, benchmark, and example files (`tests/`, `benches/`, `examples/`, `tests.rs`, `*_test.rs`, `*_tests.rs`) are exempt, except `tests/ui/`. In all other files, items and modules marked `#[cfg(test)]` are also checked.
- **`tests-location`**: Put unit tests for ordinary `src/foo.rs` files in a sibling `src/foo_test.rs` file wired with `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` (or `#[cfg(all(test, <predicate>))] #[path = "<module>_test.rs"] mod tests;` for platform/feature-gated sibling tests). Named `#[cfg(test)] mod <name>_test;` declarations apply only to crate roots (`src/lib.rs`, `src/main.rs`), `mod.rs`, or `src/foo/` directory layouts (in `src/foo.rs`, `mod foo_test;` resolves to `src/foo/foo_test.rs`, not the sibling file). Because these are `mod` declarations, put them in the top `use`/`mod` block rather than at the bottom of the file (putting them at the bottom violates `use-placement`). Do not put `mod tests { }`, `#[cfg(test)]` items, or `#[test]` functions in production source files. Do not put `#![cfg(test)]` in test files. Place ported integration specs under the target crate's `tests/` directory.
- **No test-only code in production** (owner ruling, 2026-12-04): Do not add code to production crates (`kernel`, `port`, `adaptor`, `testkit`) that only activates under tests or bypasses production behavior during tests. This applies to `#[cfg(test)]` as well as composite `cfg` attributes whose value depends on `test` (`all(test, ...)`, `any(test, ...)`, `not(test)`) and crate-level `#![cfg(...)]` in production files. The only owner-approved `#[cfg(...)]` forms allowed in production files are: (1) a sibling test hook `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` or platform/feature-gated `#[cfg(all(test, <predicate>))] #[path = "<module>_test.rs"] mod tests;`, (2) named `#[cfg(test)] mod <name>_test;` declarations in crate roots (`src/lib.rs`, `src/main.rs`), `mod.rs`, or `src/foo/` directory layouts, and (3) a single, unrenamed `#[cfg(test)] extern crate std;` item at the crate root (`src/lib.rs` or `src/main.rs`) of a `no_std` crate with only a test-only `cfg` attribute and no other code. Build test doubles and observation hooks inside test files or behind production `port` traits. Never attempt to bypass checks with suppression comments or alternate `cfg` spellings (#958).

## Port & Adaptor Boundaries

- **Crate layout** (#931; design in `docs/design/issue-931-crate-split.md`): The actor stack is split into `fraktor-actor-port` (`no_std`), `fraktor-actor-domain` (`no_std`, zero dependencies), `fraktor-actor-kernel` (`no_std`, depends on `port` and `kernel-domain`), `fraktor-actor-adaptor-std` and `fraktor-actor-adaptor-tokio` (both depend on `port`), and the composition bundle `fraktor-actor`.
- **Port & Adaptor rule**: The `kernel` must not know about `adaptor` (do not reference `crate::adaptor` or `fraktor_actor::adaptor`, including in doc links; enforced by `xtask src-hygiene`). Adaptors depend only on `port`, never know or drive `kernel`. Execution, waiting, shutdown progression, completion, and deadline decisions belong to `kernel`; `kernel` borrows only wait primitives and wall-clock time from `port`. Inbound adaptors also enter through `port`.
- **`port-adaptor-boundary`**: Public structs in `adaptor` (`src/adaptor.rs`, `src/adaptor/**`, adaptor crates) must not hold concrete kernel API types (types ending in `Api`) as fields, nor wrap a kernel type in an `inner` field of a same-named struct. Define traits in `port` (or `kernel`) and depend on those traits from `adaptor`.
- **`cfg-std-forbid`**: Non-test `kernel` code (`src/kernel.rs` and `src/kernel/**`) must not use `#[cfg(feature = "std")]`, `use std::...`, or `use alloc::sync::{Arc, Weak}`. Use `core`, `alloc`, and `crate::kernel::sync::{Arc, Weak}`, or move `std`-dependent code to an adaptor. Keep `kernel` and `port` `no_std` and compiling for `thumbv7em-none-eabihf`. Tests may use `std`.

## Production Code Hygiene (`xtask src-hygiene`)

- In non-test production code under workspace crate `src/` directories, do not write `let _ =`, review-progress phrases (`re-review`, `design of #`, `item <N>`, or their Japanese equivalents), bare `#[allow(dead_code)]` / `#[allow(unused_imports)]`, or `#[cfg_attr(..., allow(dead_code|unused_imports))]`. Use `#[expect(..., reason = "...")]` for temporary unused items.
- Do not discard a `Result` with a trailing `.ok();`, in tests either (`clippy::unused_result_ok`). Handle the error, or use `expect(...)` where the call must succeed. To ignore an error on purpose, write `drop(result)`. `dropping_copy_types` rejects that for a `Result` that is `Copy`; write `match result { Ok(_) | Err(_) => {} }` there.
- Record review history in design docs or pull requests, not in source code comments.

## Naming and Documentation

- **`ambiguous-suffix`**: Do not name types, functions, variables, parameters, fields, modules, or files with the suffixes `Manager`, `Util`, `Facade`, `Service`, `Runtime`, or `Engine`. Test files are exempt.
- **`rustdoc`**: Write doc comments (`///` and `//!`) in English. Do not mark doc code fences with `ignore`.

## Design Principles (Checked in Review)

- **Rich domain model**: Design domain types (`struct` / `enum`) as objects that hold both data and behavior, matching Scala/Java classes. Avoid anemic models where structs are passive data bags manipulated by external free functions. Specifically:
  1. Put construction invariants in the type's `impl` (`new`, `parse`, `from_*`) instead of ad-hoc caller-side checks.
  2. Put decision and transformation logic that reads only a type's own data in that type's `impl`, not in external free functions.
  Pure data-transfer shapes (such as parsed configuration records or FFI boundary structs) may be exempted with justification, but kernel domain types must follow this rule.
- **Domain primitives**: Do not pass raw primitives (strings or numbers) for domain concepts; wrap them in dedicated domain primitive types that validate invariants at construction time. Exceptions are narrow and limited to truly simple attributes with no range, length, format, or cross-attribute constraints. Ordinary performance is not a valid reason to leave a domain value as a raw primitive. Dedicated types keep domain knowledge in the domain layer, centralize invariant enforcement, and prevent mixing distinct concepts that share the same primitive representation.

## Product Surface Naming (Checked in Review)

- Do not use upstream project names on product surfaces (types, modules, files, public APIs, configuration keys, or tooling names). Upstream test data strings, ledger node IDs, and doc comments citing upstream correspondence are exempt.

## Testing, Formal Verification, and Licensing

- Do not embed synthetic secrets (passwords, tokens, keys, credentialed URLs, Basic auth headers, high-entropy base64 strings) as literals in tests. Assemble them at test runtime from low-entropy parts.
- When moving tests across files or crates, verify both the source `#[test]` list and the executed test list to ensure zero tests were silently dropped by `cfg` flags (`scripts/compare_test_runs.py`).
- Before fixing or porting behavior involving state transitions, ordering, retries, locks, reentrancy, or concurrency, specify the model and invariants in Quint (`crates/*/specs/*.qnt`) or extend an existing `.qnt` spec so it reaches the failing path. Keep `.qnt` specs and Rust MBT replays 1:1.
- Passing Quint alone is not sufficient evidence. Prove that each invariant yields a counterexample on a mutated model, every action fires at least once, state/action-to-production-function mappings are documented, and model bounds/exclusions are stated.
- Register MBT targets, MBT replays, and Quint configs one entry per file (`ledger/mbt-targets/<id>.json`, `mbt-replays/<id>.json`, `quint-verify/<name>.json`). Do not reintroduce monolithic registry files (#1417; enforced by `scripts/mbt_registry.py check`).
- Negative controls (mutants reproducing pre-fix behavior) must assert the first diverging action and the state difference for each mutant, not merely `is_err()` (#980). Verify that the replay fails against the pre-fix implementation.
- Add an `Apache-2.0` SPDX header to every new `crates/**/*.rs` file (`python3 tools/license-headers/license_headers.py --apply --kind pekko --source <upstream-path> <path>` for a port, and `--kind original-apache <path>` with a row in `docs/design/original-apache.tsv` for original code). Do not use license expressions containing `MIT`. When in doubt whether the code comes from Pekko, attribute it to Pekko and name the upstream file in the body: `check_changed_origins.py` rejects a new Lightbend notice without such evidence (`unproven-notice`, #4168). Verify with `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`.
- **Clean-room and GPL/OpenJDK prohibition**: Do not copy GPL, LGPL, or AGPL code (including OpenJDK under GPLv2 + Classpath Exception), and do not translate Java code line-by-line preserving line order, variable names, or branch structure. Implementers must not read JDK or GPL-family implementation sources. Rely only on Apache Pekko v2.0.0 public behavior and specs, the Rust standard library, and public API documentation of dependencies, plus the references that an exception in section 9 of the porting guide permits for the crates it names. Reviewers must flag as "origin-check candidates" any JDK class/method/field names absent from Pekko v2.0.0, `@author` lines, Oracle/Sun Microsystems copyright lines, GPL/Classpath Exception text, or comments pointing to JDK `.java` source files/URLs. Do not add dependencies licensed exclusively under GPL/LGPL/AGPL (without an approved `OR` alternative). See [porting-and-design.md](porting-and-design.md#9-clean-room-policy-no-gpl-family-code-or-dependencies) and `deny.toml` (`Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0`, `MPL-2.0`).
- Do not regenerate generated inventories in ordinary PRs (#1416): do not append rows to `docs/design/issue-206-file-origin.tsv` (`check_changed_origins.py` fails), and leave `docs/baseline/v2.0.0-spec-port-gaps.md` to scheduled refresh PRs (`spec_port_gaps_guard.py` fails). Inspect unlisted entries with `report_ledger_1to1.py list-undocumented`.
- Restrict recursive deletion commands to absolute paths inside `T=$(mktemp -d)` under `set -euo pipefail` (`rm -rf "${T:?}/..."`). Run at most 4 heavy checks concurrently.

## Suppression Comments

`tools/syn-check` has no suppression mechanism (#1044). Any comment starting with `syn-check:` is itself a `suppression` violation and suppresses nothing. Fix the code structure instead, or report the rule, location, and reason if a rule cannot be met.
