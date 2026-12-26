# generic-exception-usage (#3040, no legacy lint)

The rule finds each use of the generic `IllegalArgumentException` and `IllegalStateException` in production code, and a lock caps the number of sites of each file.
A failure inside the contract is a typed domain error. See [Porting and Design, section 3.3](../../../docs/guides/porting-and-design.md#33-mapping-exceptions-to-types-result-or-panic).

It checks files with a `src` directory below `crates/`. It skips test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, and `tests/`) and items under a literal `#[cfg(test)]`.

## What it flags

- String literals that start with `IllegalArgumentException` or `IllegalStateException`, such as `ExtensionError::new("IllegalArgumentException", ...)` and `StreamError::from_message("IllegalStateException: ...")`.
- Constructors: `IllegalStateException::new(...)`, any other associated function such as `IllegalStateException::terminating()`, a path passed as a function such as `map_err(IllegalStateException::new)`, and `IllegalStateException { ... }`. A qualified path counts in the same way.
- The same string literals and `<Name>::<function>` in the body of a macro, such as `panic!` and `format!`. The rule reads the tokens and does not expand the macro.

## Exemption

The string literals of `crates/actor/testkit/src/event_filter/cause_hierarchy.rs` are exempt. That file is the table of the upstream exception classes that `EventFilter` matches, so its strings are data. A constructor in that file still counts. The exemption is `STRING_TAG_EXEMPT` in [the rule](../src/rules/generic_exception_usage.rs), and the count line of every run names the file.

## What it does not flag

- Types in signatures, fields, generic arguments, and imports, and the definitions of the two types.
- Doc comments and other attributes.
- `Self { ... }` in the `impl` of the two types, and a type that an import renames. The rule resolves no names (#1982).
- `IllegalStateException { ... }` in the body of a macro, where the tokens do not show whether it is a pattern.

## Output

Each site is a warning, and the normal report lists it like every other warning. Each run also prints the debt on stderr, as a count followed by one line per site, also when every file matches the lock:

```text
warning[generic-exception-usage]: <count> sites under crates/ still use a generic IllegalArgumentException or IllegalStateException (#3040); ...
warning[generic-exception-usage]: <path>:<line>: `IllegalStateException::new` creates a generic exception; return a domain error (#3040)
```

With `GITHUB_ACTIONS=true`, stderr also gets a `::warning` annotation for the count and for each site. The counts of all warn-first rules come before the first site because GitHub shows only the first ten warning annotations of a step.

## The lock

[`generic-exception.lock`](../generic-exception.lock) has one row `<path> <count>` per file, sorted by path. These are errors with exit status 1:

| State | Correction |
|---|---|
| A file has sites and no row | Return domain errors |
| A file has more sites than its row | Return domain errors |
| A file has fewer sites than its row | Lower the row in the same change |
| A file has no site, or no longer exists, and has a row | Delete the row in the same change |
| The total of the lock is above the total of the lock that the checker was built with | Return domain errors |

CI also runs the checker of the base commit on the change (`scripts/syn_check_at_base.sh`), so the last row stops a change that adds a site together with a row for it. The rule compares the total and not each row. A file with sites can therefore move or be split, as `package-cohesion` asks for, when its count moves to the new rows. Review judges a new row.

A malformed lock stops the run with exit status 2. A checkout without the lock has no rows, so every site is an error there. A run on part of the checkout does not judge the rows of the files that it did not read.

## Verification

[`judge` and `lock_grew`](../generic-exception-domain/src/lib.rs) decide the verdicts. The [Lean target](../../lean/targets/GenericException.json) extracts both, and the [proofs](../../lean/tooling/GenericException/Proofs.lean) compare them with [the table above](../../lean/tooling/GenericException/Spec.lean) for every count and cap.

The verdicts keep no state, so they have no Quint model. [The CLI tests](../tests/generic_exception_usage.rs) cover the sites, the exemption, the lock, and the output.

## Removal

When the lock has no rows left, each run prints `warning[empty-generic-exception-lock]`. Then do all of this in one change:

1. Delete `generic-exception.lock`, `src/generic_exception_lock.rs`, `generic-exception-domain`, and the Lean target.
2. Delete `warn_only` from `src/rules/generic_exception_usage.rs`. The findings then become violations.
3. Delete the two entries of this rule from `DEBT` in `src/report.rs`.
