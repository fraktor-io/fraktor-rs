# Contributing to fraktor-rs

English | [日本語](contributing.ja.md)

## Before you start

Match your work to an existing GitHub issue or open a new one before writing code. Use the exact headings and section order from the repository templates:

- Bug reports: `.github/ISSUE_TEMPLATE/bug_report.md`
- Features, tests, design, and documentation: `.github/ISSUE_TEMPLATE/enhancement_request.md`

Fill empty sections with `(none)`. The templates supply `bug` or `enhancement`. Add other labels such as `test`, `ci`, `architecture` or `documentation` as appropriate. Bugs also require a severity label, and every issue needs a milestone. If you lack triage access, ask a maintainer to assign any missing labels and the milestone.

Keep pull requests small and vertically sliced. If a task spans more than 8 story points, roughly 30 files, or roughly 1,500 changed lines, split it into independent issues that each land as a green pull request without compatibility shims.

## Clean-room and licensing policy

`fraktor-rs` is a clean-room Rust port of Apache Pekko v2.0.0. Follow these rules on every contribution:

- Rely only on Apache Pekko v2.0.0 public behavior and specifications, the Rust standard library, and public API documentation of dependencies.
- Never read, copy, depend on, or translate code from OpenJDK or any GPL, LGPL, or AGPL source.
- Add only Cargo dependencies that satisfy the six approved SPDX licenses in `deny.toml`: `Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0`, and `MPL-2.0`. Dependencies licensed exclusively under GPL, LGPL, or AGPL are forbidden and rejected by `python3 scripts/check_cargo_deny_licenses.py`.
- Add an `Apache-2.0` SPDX header to every new file under `crates/**/*.rs`. Never write license expressions containing `MIT` in `fraktor-rs` source headers, and never delete existing upstream attribution headers.

## Architecture and coding standards

Enforce strict boundaries between crate layers:

- `*-domain` crates (`fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-remote-kernel-domain`, `fraktor-stream-kernel-domain`, `fraktor-persistence-domain`) stay `no_std` and hold pure domain logic. `fraktor-actor-kernel-domain` has zero crate dependencies.
- `port` crates define runtime abstractions and stay `no_std`.
- `kernel` crates depend on `port` and `kernel-domain`, stay `no_std`, and never reference `adaptor` crates or `std` in non-test code. Use `crate::kernel::sync::{Arc, Weak}` instead of `alloc::sync::{Arc, Weak}`.
- `adaptor` crates depend on `port` and provide `std`, Tokio, or compression integrations. Never add `parking_lot`.

`tools/syn-check` enforces structural rules mechanically without any suppression comments:

- `type-per-file`: Define at most one public `struct`, `enum`, or `trait` per source file.
- `mod-file`: Never create `mod.rs`. Use `foo.rs` with a `foo/` directory.
- `package-cohesion` limits a directory to 20 leaf modules and five leaves with the same filename prefix. Reduce the corresponding entry in `tools/syn-check/cohesion.lock` when an existing excess shrinks. Never add or raise a limit.
- `module-wiring`: Re-export only from a direct parent module to a leaf child (`mod x; pub use x::X;`). Import workspace types from their defining crate path.
- `use-placement`: Place all `use` statements and bodyless `mod` declarations at the top of the file or module.
- `tests-location`: Place unit tests in a sibling `<module>_test.rs` wired via `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;`. Never add test-only logic, features, or public APIs to production crates.
- `port-adaptor-boundary` and `cfg-std-forbid`: Keep `kernel` free of `std` and keep `adaptor` decoupled from concrete kernel API types.
- `ambiguous-suffix`: Avoid type, module, or file names ending in `Manager`, `Util`, `Facade`, `Service`, `Runtime`, or `Engine`.
- `rustdoc`: Write all `///` and `//!` doc comments in English and never mark doc code fences with `ignore`.
- `tell-self-sender`: Do not pass the recipient as the sender in `tell` or `send_message`. This rule exempts dead-letter recipients and files for tests, benchmarks and examples.
- `lock-callback`: Never drop external objects or invoke callbacks while holding a lock. The checker misses trait-object callbacks and most implicit drops. Manually review calls such as `self.handler.on_event()` and operations such as `clear()` that drop values under the lock.

## Commits and pull requests

Write every commit message, pull request title, description, comment, and review reply in English.

- Format commits with Conventional Commits (`type(scope): subject`, such as `feat(actor): ...` or `docs(website): ...`).
- Do not include AI signatures or `Co-Authored-By` trailers.
- Use `Closes #<N>` in the pull request body when the change completes the issue. Use `Part of #<N>` for partial work.
- Open a Draft PR. Draft Ready (`draft-ready.yml`) checks whether drafts can advance to review. Merge Line skips drafts and PRs with conflicts, unresolved threads, failed or pending required checks, or the `merge-hold` label.
- Run local gates before pushing. See [Testing and verification](testing-and-verification.md) for the required commands.

## Handling code reviews

Follow the fixed order for every review finding: fix the code, verify locally, push the commit, then reply and resolve the thread.

- When a thread required a code or documentation change, start your reply with a fix keyword (`Fixed`, `Resolved`, `Addressed`, `Updated`, `Implemented`, or `Applied`) and cite the pushed commit SHA in the first sentence.
- When no change is needed or the item is deferred to a follow-up issue, start with an explanation keyword (`Acknowledged`, `Confirmed`, `Verified`, `Explained`, `Kept as-is`, `No change`, `Out of scope`, or `Deferred`) and cite the tracking issue if deferred.
- Run `python3 scripts/check_thread_fix_commits.py --repo fraktor-io/fraktor-rs --pr <N>` to check commit references in fix replies on resolved threads. The script skips explanation replies. Check the reply format manually, including the tracking issue number in each `Deferred` reply.

## Related guides

- [Development setup](development-setup.md)
- [Testing and verification](testing-and-verification.md)
- [Documentation policy](documentation-policy.md)
