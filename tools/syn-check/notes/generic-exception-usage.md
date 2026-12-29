# generic-exception-usage (#3040, no legacy lint)

The rule finds each use of the generic `IllegalArgumentException` and `IllegalStateException` in production code. Each use is a violation.
A failure inside the contract is a typed domain error. See [Porting and Design, section 3.3](../../../docs/guides/porting-and-design.md#33-mapping-exceptions-to-types-result-or-panic).

It checks files with a `src` directory below `crates/`. It skips test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, and `tests/`) and items under a literal `#[cfg(test)]`.

## What it flags

- String literals that start with `IllegalArgumentException` or `IllegalStateException`, such as `ExtensionError::new("IllegalArgumentException", ...)` and `StreamError::from_message("IllegalStateException: ...")`.
- Constructors: `IllegalStateException::new(...)`, any other associated function such as `IllegalStateException::terminating()`, a path passed as a function such as `map_err(IllegalStateException::new)`, and `IllegalStateException { ... }`. A qualified path counts in the same way.
- Constructors of `IllegalStateError`, the Rust name of the second type in `fraktor-actor-kernel` (#3038), outside `crates/stream/`. The stream crates have an `IllegalStateError` of their own, the typed error of the IO stages.
- The same string literals and `<Name>::<function>` in the body of a macro, such as `panic!` and `format!`. The rule reads the tokens and does not expand the macro.

## Exemption

The string literals of `crates/actor-testkit/bundle/src/event_filter/cause_hierarchy.rs` are exempt. That file is the table of the upstream exception classes that `EventFilter` matches, so its strings are data. A constructor in that file still counts. The exemption is `STRING_TAG_EXEMPT` in [the rule](../src/rules/generic_exception_usage.rs).

## What it does not flag

- Types in signatures, fields, generic arguments, and imports, and the definition of `IllegalStateError`.
- Doc comments and other attributes.
- `Self(...)` in the `impl` of the type, and a type that an import renames. The rule resolves no names (#1982).
- `IllegalStateException { ... }` in the body of a macro, where the tokens do not show whether it is a pattern.

## Output

Each site is a violation, so the run ends with exit status 1. No lock or baseline allows a site.

## Verification

The rule keeps no state and makes no decision besides the match, so it has no Quint model and no Lean target. [The CLI tests](../tests/generic_exception_usage.rs) cover the sites, the exemption, and the exit status.
