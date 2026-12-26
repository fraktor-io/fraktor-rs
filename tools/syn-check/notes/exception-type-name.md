# exception-type-name (#3038, no legacy lint)

The rule warns on each `struct`, `enum`, and `type` alias whose name ends in `Exception`, and suggests `<Stem>Error`.
Rust error types in this repository end in `Error`. See [Porting and Design](../../../docs/guides/porting-and-design.md#6-module-structure-naming-boundaries-and-structural-rules).

It checks files with a `src` directory below `crates/`, whatever the visibility of the type. It skips test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, and `tests/`) and items under a literal `#[cfg(test)]`.

## Output

The findings are warnings, so they never change the exit status. The normal report lists them like every other warning. Each run also prints the debt on stderr, as a count followed by one line per type:

```text
warning[exception-type-name]: <path>:<line>: `FooException` (struct) has a Scala-style name; rename to FooError (#3038)
```

With `GITHUB_ACTIONS=true`, stderr also gets a `::warning` annotation for the count and for each type. The count comes first because GitHub shows only the first ten warning annotations of a step.

## What it does not flag

- Traits, variants, functions, modules, and file names.
- Associated types in a trait or an `impl`.
- Types that a macro generates. syn does not expand macros.

## Promotion to an error

When the count reaches 0, delete `warn_only` from `src/rules/exception_type_name.rs`. The findings then become violations. Delete `Report::exception_name_debt` and its call in `src/main.rs` in the same change.
