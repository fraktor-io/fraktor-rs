# internal-pub-fn (#214)

Forbids `pub fn` (including `pub async fn`, `pub const fn`, and `pub unsafe fn`) items defined inside internal or non-facade production modules that have zero production (non-test) callers across the workspace.

## Why

Repeated PR reviews (such as PR #184 `group_router_impl.rs:77` and stream TCP `pub fn snapshot`) caught `pub fn` helpers exposed inside `src/internal/**` or non-re-exported internal modules with zero production callers, existing solely for tests. Because modules like `crates/actor-typed/kernel/src/internal` are `pub mod internal`, `rustc`'s `dead_code` lint does not flag unused `pub fn` helpers reachable from external test crates.

## What Is Reported

- Free `pub fn` items and inherent `impl` `pub fn` methods (not trait impl methods) inside:
  - `src/internal.rs`, `src/internal/**`, or an inline `mod internal { ... }`, or
  - any non-binary library module whose `(file, ident_line)` is not publicly exported from `src/lib.rs` (checked via `pub_api::collect_crate_locations`).
- When zero production (non-test) callers exist across the defining crate and all non-testkit crates in the enclosing Cargo workspace.
- Calls inside `#[cfg(test)]` items, `*_test.rs` / `*_tests.rs` / `tests.rs` / `tests/**`, `benches/**`, `examples/**`, `*-testkit` / `*-testkit-*` crates, and self-recursive calls inside the candidate function's own body do not count as production callers.

Fix: remove the test-only `pub fn` and test via the production boundary or a crate-internal `#[cfg(test)]` / `*_test.rs` module (or narrow visibility to `pub(crate)` if genuinely needed only inside the crate).

## What Is Allowed

- `pub fn` items called by production code in the same crate or another non-testkit workspace crate (including inside macro invocations).
- `pub(crate) fn`, `pub(super) fn`, and private `fn` items.
- Publicly re-exported facade APIs (for example `mod foo; pub use foo::Foo;` in `src/lib.rs`).
- Trait implementation methods (`impl Trait for Type`).
- Items gated by `#[cfg(test)]` and files under tests, benches, or examples.

## Lean 4 Classification

Per `docs/guides/lean-aeneas.md` §1, `internal-pub-fn` is classified as **Lean exempt (AST traversal and cross-file call-site scanning outside `tools/syn-check/judge`)**: `tools/lean/tooling/syn-check` (`SynCheck`) proves the data-driven `lock-callback` judge engine (`tools/syn-check/judge`), whereas `internal-pub-fn` performs syntactic AST walking and workspace file discovery in `tools/syn-check/src/rules/internal_pub_fn.rs` and `tools/syn-check/src/rules/internal_pub_fn/caller_index.rs`. Correctness is verified by fail-first negative and positive control tests in `tools/syn-check/tests/internal_pub_fn.rs`.
