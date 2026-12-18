# function-complexity (#1144, no legacy lint)

English | [日本語](function-complexity.ja.md)

The rule caps the cyclomatic and the cognitive complexity of every production function at 15 each (`CYCLOMATIC_LIMIT`, `COGNITIVE_LIMIT` in `complexity-domain`). The scores come from the same calculator as `syn-check metrics` (`src/metrics/complexity.rs`), so a function the rule reports has the same scores in the metrics report.

## What it measures

- Free functions, inherent and trait impl methods, and trait default methods.
- `const` and `static` initializers, and associated `const` initializers in impls and traits, that hold a branch. They are scored like a function body named after the item (`_` for `const _`, `Type::NAME` for an associated const), so a function, an impl, or a closure written inside them counts.
- A function, impl, or module written inside a function body counts toward the enclosing function. So do types and patterns inside the body: closure parameter and return types, the signature of a nested function, `match` arm patterns, and `for` loop patterns.
- Constant expressions outside bodies: array lengths, enum discriminants, and const generic arguments and defaults, wherever they appear in a signature, a field, a type alias, an impl header, or an associated type.
  - Those in a function signature count toward the function.
  - Those in the type of a `const` or `static` count toward its initializer.
  - Those in a struct, enum, union, type alias, trait, impl, or `extern` block are scored under the item's name, or the self type's name for an impl.
  - A function, impl, or closure written inside such an expression therefore counts. It is entered one nesting level deeper than a plain item, so its cognitive score is higher than the same function written as an item. The gate errs on the strict side.
- Only `prod` scope, as `syn-check metrics` defines it. Files named `tests.rs`, `*_test.rs`, or `*_tests.rs`, files under a `tests`, `examples`, or `benches` directory, `#[cfg(test)]` files, modules, and impls, and `#[test]` functions are not measured.
- The scope is decided on the repository-relative path, so a checkout below a directory named `tests` is still measured.
- A function is named as the metrics report names it: `name` for a free function and `Type::name` for a method. Functions that share a name in one file, such as `from` in two `From` impls, count as the highest score among them, and a finding points at the definition with that score.

## complexity.lock

Functions that were already over a limit when the rule landed are capped in `tools/syn-check/complexity.lock`, one row per function and metric:

```text
<file> <function> <cyclomatic|cognitive> <cap> [#<issue>]
```

The optional fifth field names the issue that burns the row down and is quoted in messages. Blank lines are invalid rows.

An optional first line `measurement <N>`, with N of at least 1, names the version of the measuring code the rows were written with. A lock without it is version 1, and `measurement 1` reads the same. A malformed header, or a header on any other line, is an error with exit status 2. When the scanned lock names a newer version than the checker's own lock, the checker cannot compute the new scores. It judges the code with its own measurement against its own rows (`judge_raised`):
- A score over the limit with no base row, a shared locked name, and growth above the base row still fail.
- A loose or stale base row passes, because the scanned lock was rewritten under the newer measurement.

The scanned rows are not consulted, so a raised row admits nothing the older measurement can see. The candidate's own checker still requires every row to equal its score. A version lower than the checker's own is a violation. The ratchet is the one total function `judge` of `complexity-domain`:

| Verdict | Meaning | Fix |
|---|---|---|
| `Overflow` | An unlocked function scores above the limit. | Split the function. |
| `NewRow` | The candidate lock has a row the base lock does not. | Delete the row and split the function. |
| `RaisedRow` | A row is above the base row. | Restore the base cap and split the function. |
| `Stale` | A locked function is back within the limit, or gone. | Delete the row. |
| `SharedRow` | A locked function over its limit has a second production definition with its name in its file. | Rename the new function, or bring the locked function within the limit and delete its rows. |
| `Growth` | A locked function scores above its row. | Split the function. |
| `Tighten` | A locked function scores below its row. | Lower the row to the score. |

`SharedRow` stops a new function from hiding under an existing row, including a swap in which the original is hollowed out and a same-named function takes over its scores. The message lists the line of every definition.

`NewRow` and `RaisedRow` are reported by the base checker only. CI's `syn checker at the base` step builds the checker of the base commit, which embeds that commit's `complexity.lock`, and runs it on the candidate checkout. The candidate's own checker reports the other verdicts. `--complexity-baseline <path>` judges an external source tree against an independent lock, and is refused with exit status 2 inside a checkout that has `tools/syn-check/complexity.lock`. A checkout that has `tools/syn-check` but no `complexity.lock` fails with exit status 2. A checkout must be unique: if the scanned checkout has its own `tools/syn-check` and lies inside another directory that holds `tools/syn-check`, the scan fails with exit status 2, because a nested lock could repeat rows of the real lock under a mirrored path. This also refuses a git worktree or clone kept inside the main checkout; keep such copies outside it. A crate that merely contains a `crates` directory is judged in the outer checkout.

## Verification

- `tools/lean/Complexity.lean` proves the following on the Aeneas extraction of `judge`:
  - New and raised rows always fail.
  - `Clean` means one of two things: an unlocked score within the limit, or an exact row no larger than the base row on a name with a single definition.
  - A `Clean` row never adds debt.
- `specs/complexity.qnt` models a base and a candidate checkout. It has one locked function, a second definition with its name, and one unlocked function.
- `tests/complexity.rs` replays the model's traces through the real binary in both roles. Its negative controls cover six defects: accepting new rows, raised rows, growth, stale rows, or shared rows, and scoping on the absolute path.

## Moving a locked function

A row names the file and the function, so it cannot follow a moved or renamed function. The base checker rejects the row at the new path as `NewRow`, and the function at the new path is an `Overflow` without it. To move or rename a file or function that holds a row:

1. Bring the function to 15 or below on both metrics.
2. Delete its rows.
3. Move it, in the same change or a later one.

## Known limits

- The calculator has no type information and does not expand macros. Code inside a macro call or a `macro_rules!` expansion is not scored, including code added inside a locked function.
- Production code in a file whose path the scope rule reads as test code is not scored. This covers a `*_test.rs` file, or a file under a `tests`, `examples`, or `benches` directory, wired by a plain `mod` without `#[cfg(test)]`. Making such files reachable only through `#[cfg(test)]` belongs to `tests-location`.
- `let … else` is not counted as a branch.
- Syntax that `syn` returns as unparsed tokens is not scored. The known case is a `safe fn` or `safe static` in an `unsafe extern` block.
- An impl whose self type is not a path, such as an array, is reported under the self type's tokens with spaces removed. Such a name cannot be written in a lock row, so the finding cannot be locked.
- A row is a budget attached to a name. If the locked function is renamed away and brought within the limit, a new function may take the name at no more than the row's caps.

## When it landed

`main` had 118 functions over a limit (60 cyclomatic rows up to 50, 98 cognitive rows up to 100), all captured in the initial lock. The tree had zero violations, and no locked function had a second definition.
