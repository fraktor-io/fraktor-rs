# exception-type-name (#3038, no legacy lint)

The rule rejects each `struct`, `enum`, and `type` alias whose name ends in `Exception`, and suggests `<Stem>Error`.
Rust error types in this repository end in `Error`. See [Porting and Design](../../../docs/guides/porting-and-design.md#6-module-structure-naming-boundaries-and-structural-rules).

It checks files with a `src` directory below `crates/`, whatever the visibility of the type. It skips test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, and `tests/`) and items under a literal `#[cfg(test)]`.

## Output

Each definition is a violation, so the run ends with exit status 1. No lock or baseline allows one.

## What it does not flag

- Traits, variants, functions, modules, and file names.
- Associated types in a trait or an `impl`.
- Types that a macro generates. syn does not expand macros.

## Verification

The rule passes the bytes of the unraw name to [`judge`](../exception-type-name-domain/src/lib.rs), which returns the length of the stem when the name must change. The [Lean target](../../lean/targets/ExceptionTypeName.json) extracts this function. The [proofs](../../lean/tooling/ExceptionTypeName/Proofs.lean) compare it with [the definition of a forbidden name](../../lean/tooling/ExceptionTypeName/Spec.lean) for every byte slice, and show that the suggested name is never rejected.

The verdict keeps no state, so it has no Quint model. [The CLI tests](../tests/exception_type_name.rs) cover the paths, the kinds of items, `#[cfg(test)]`, and the output.
