# drop-isolated-local (#4148, no legacy lint)

A function that owns a user value may run something that panics: an assertion, the `Display` of an error, the `PartialEq` of a key. The unwind then drops the value. When its `Drop` panics as well, the process ends with `SIGABRT`, and no catcher around the function helps. Apache Pekko leaves such values to the garbage collector, which fails nobody.

[`drop-isolated-field`](drop-isolated-field.md) asks for a guard in fields, and [`testkit-assertion-drop`](testkit-assertion-drop.md) in the functions of a test kit. This rule sets three conventions for every function. All are about what is written, not about what is alive: the rule keeps no scopes, moves, branches or types (#1982). [`drop-isolated-unwind`](drop-isolated-unwind.md) asks for the same guard in front of a `Clone` and a rethrow.

## Scope

The same files as `drop-isolated-field`: `crates/<group>/<role>/src/**` without test files, `domain` and `port`. The second and the third convention hold only below `crates/stream/kernel/src/kernel/operators/`.

## What is a finding

| Convention | Function | Required |
|---|---|---|
| Guard first | It has a parameter that owns a user value, and an operation of the next table in its body | The first use of the parameter in the source is inside the argument of `UserValue::new`, `DropOneByOne` or `ActorError::into_parts` |
| Compare in a catcher | It, or the block around it, has a type parameter bounded by `PartialEq` or `Eq` | Each `==` and `!=` is written inside the arguments of `catch_unwind`, `ignore_unwind`, `run_user_code`, `catching`, `catch_panic` or `TaskReportPanic::of` |
| Call a comparing function in a catcher | It calls, by its plain name, a function of the same file that has a finding of the row above | The call is written inside the arguments of such a catcher |

| Operation | Counts for |
|---|---|
| `assert!`, `assert_eq!`, `assert_ne!`, `panic!` | Each such parameter, also in a closure and in the input of another macro |
| `.text()`, `.to_string()`, `format!`, `format_args!`, `write!`, `writeln!` | The parameter whose name is the receiver, a direct argument, or a captured name such as `"{error}"` |
| `.text()` of any other name whose first use is no guard either | A parameter whose type is or holds `ActorError`. A pattern gives the error in `Result<ActorError, _>` another name |

- **A user value** is what `drop-isolated-field` takes for payload, or an `impl` of `Fn`, `FnMut`, `FnOnce`, `Future`, or of an iterator over payload. A reference, a guard, an `impl` that is `Copy` as well, and a type parameter bounded by `Copy`, `Into`, `TryInto` or `AsRef` are none.
- **The first use** comes from the same flat scan as in `testkit-assertion-drop` (`src/rules/body_uses.rs`). A parameter that is never used has no guard.

There is one finding for each parameter, which names the first operation, one for each comparison, and one for each call.

## How to fix it

```rust
fn from_functions(key: Box<KeyFn<T, K>>, max_weight: u64, cost: Box<CostFn<T>>) -> Self {
  let (key, cost) = (UserValue::new(Arc::from(key)), UserValue::new(Arc::from(cost)));
  assert!(max_weight > 0, "maxWeight must be greater than 0");
  Self { key, max_weight, cost }
}
```

- Give each value its own guard. One guard around a tuple still drops the values in one go.
- Hand an `ActorError` to `ActorError::into_parts`, which guards it while it makes the text.
- Write the comparison itself in the catcher: `StreamError::catching(|| key != current)?`.

## The ratchet

The rule shares `tools/syn-check/drop-isolation.lock` with the other drop isolation rules. A row is `drop-isolated-local <path> <count> #<issue>`. The [verdicts and the rules for rows](drop-isolated-field.md#the-ratchet-drop-isolationlock) are the same: the count is exact, it only shrinks, and no row is added. Every row names the burn-down issue #4157.

The rule lands together with its first rows. The checker of the base does not know the rule and skips them. From then on the base judges them as well.

## What it does not see

- A local variable, such as `let elem = cx.grab::<T>(IN)?;`, and the value in `self`.
- A value that leaves its guard and then meets a panic, and the parts that `into_parts` returns.
- A panic of other code: a function of the user that is called, `.unwrap()`, `.expect(..)`, `unreachable!`, an index, a `Clone`, a `Hash`, a log macro, and whatever a called function does.
- A payload name that is missing from the table or hidden behind an alias.
- A caller in another file, and a caller of the caller. The third convention compares names in one file and goes one step.
- A comparison in another directory, in the pattern syntax of a macro such as `matches!`, or through a method such as `contains`. Outside the operators, 86 of the comparisons next to such a type parameter were reported, and many compare counters or identifiers. `drop_repeated` in `flow_with_context.rs` and the key lookups of `map_async_partitioned_stage.rs` do compare user values, and only review covers them.

It also finds functions that are harmless:

- One that gives the value away before the assertion, and one whose closure only this workspace passes in.
- A comparison of plain values in an operator with a comparable type parameter.
- A comparison in a helper whose caller has the catcher. `starts_new_group` of `groupedAdjacentByWeighted` has this form since the fix of #4148. It is correct, and its row stays until the comparison moves into the catcher. The call in `on_push` is a second finding as soon as it loses its catcher, so the row does not hide that (#4178).

Following the convention is correct and cheap there as well, and there is no suppression comment (#1044).

`tests/drop_isolated_local.rs` holds minimal copies of the four sites of #4148 before and after their fixes.
