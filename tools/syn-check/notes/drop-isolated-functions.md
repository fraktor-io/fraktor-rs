# drop-isolated-functions (#4178, no legacy lint)

Rust drops the fields of a struct and the captures of a closure in one go. A function of the user owns what it captured, and the `Drop` of that may panic. When two such values lie side by side and both drops panic, the second panic meets the unwind of the first one, and the process ends with `SIGABRT`. No catcher around the owner helps. Apache Pekko leaves such values to the garbage collector, which fails nobody.

[`drop-isolated-field`](drop-isolated-field.md) asks for a guard around a collection, and for a guard on each field of the types in its `GUARDED` table. This rule asks for one wherever a function of the user has a neighbour. It is about what is written in one item or in one function: it follows no values and resolves no names (#1982). The only other files it reads are those of a fixed table.

## Scope

The same files as `drop-isolated-field`: `crates/<group>/<role>/src/**` without test files, `domain` and `port`.

## What is a finding

| Place | Values that are compared | Finding |
|---|---|---|
| The fields of a `struct` or of one `enum` variant | Each field whose written type owns a user value outside `UserValue` and `DropOneByOne` | Each of them, when there are two or more and one is a function |
| One field whose type is a tuple or an array, also nested, or inside a type such as `Option` or `Box` (#4207) | Each element that is a user value outside a guard. The element of an array counts twice, and once when the length is the literal `1` | The field, once, when there are two or more such values and one is a function |
| The body of a `move` closure or an `async move` block | Each parameter of the function around it that owns a user value, is named in there, and did not go into a guard at its first use, outside of any `move` closure and `async move` block | Each of them, when there are two or more and one is a function |
| The parameters of an `async fn` | Each parameter that owns a user value. Its future takes all of them before the body runs, so a guard in the body does not count | Each of them, when there are two or more and one is a function |

**A function** is one of these, also inside `Box`, `Arc`, `Option` and the like:

- `dyn Fn`, `dyn FnMut` or `dyn FnOnce`, or a parameter written as `impl` of one
- a type parameter that the `struct`, the `enum`, or any `impl` in the same file bounds by `Fn`, `FnMut` or `FnOnce`. A bound of a function counts for its own parameters only. A type parameter that is `Copy` as well, or an `impl Fn() + Copy`, has no `Drop` and does not count
- a `type` alias of such a type in the same file
- a name in `HOLDERS` of `src/rules/drop_isolated_functions.rs`: `CompletionMatcher`, `FailureMatcher`, `SinkDelivery` and `StageTarget`. The table gives the file of each. The name counts while that file has a field with an unguarded function, or an alias of that name for one. It also counts when the file is gone

**A guard inside a `move` closure or an `async move` block** ends no finding. The closure owns the raw values until somebody calls it, and the future until somebody polls it. When nobody does, they drop in one go. A guard around the closure or the future does not help either.

A guard counts for the value that it gets. `UserValue::new(f.clone())`, `UserValue::new(Look::at(&f))`, `UserValue::new(f())` and `UserValue::new(format!("{f:?}"))` do not guard `f`. A method leaves its receiver where it is when it is named `clone`, `cloned`, `iter`, `iter_mut` or `text`, or starts with `as_`, `is_` or `to_`. Any other method, such as `into_inner` or `without_routing_head`, counts as one that takes the receiver.

**A user value** is a function, or what `drop-isolated-field` takes for payload. A reference, `fn(..)`, `ActorRef`, `Weak` and `PhantomData` hold none.

| Written | Verdict |
|---|---|
| `{ on_next: Arc<dyn Fn(T)>, on_error: Arc<dyn Fn(u64)> }` | Two findings |
| `{ matcher: CompletionMatcher, reply: Message }` | Two findings |
| `{ on_next: UserValue<Arc<dyn Fn(T)>>, on_error: Arc<dyn Fn(u64)> }` | Clean: the one that is left drops alone |
| `{ on_next: Arc<dyn Fn(T)>, limit: usize }` | Clean |
| `{ first: T, second: T }` | Clean: no function |
| `{ pair: (F, T) }` with `F: Fn()`, `{ both: [Arc<dyn Fn()>; 2] }`, `{ deep: ((F, usize), T) }` | One finding for the field |
| `{ pair: (UserValue<F>, UserValue<T>) }`, `{ both: [UserValue<F>; 2] }`, `{ pair: (F, UserValue<T>) }` | Clean |
| `{ either: Result<F, T> }`, `{ pair: (T, T) }`, `{ one: [F; 1] }` | Clean: one value at a time, or no function |
| `fn run<F: Fn(), M>(f: Box<F>, m: M) { spawn(move \|\| send(f, m)) }` | Two findings |
| `move \|\| { let f = UserValue::new(f); let g = UserValue::new(g); .. }` | Two findings |
| `let f = UserValue::new(f); let g = UserValue::new(g); move \|\| ..` | Clean |

## How to fix it

```rust
pub struct ActorRefSource<T> {
  completion_matcher: UserValue<CompletionMatcher>,
  failure_matcher: UserValue<FailureMatcher>,
  // ..
}

let (tell, on_complete) = (UserValue::new(tell), UserValue::new(on_complete));
let on_failure = UserValue::new(on_failure);
Self::from_delivery(target, move |signal| /* uses the three */)
```

- Make an `async fn` a plain `fn` that returns `impl Future`, makes the guards, and ends with an `async move` block. A parameter whose written type is a guard, such as `f: UserValue<F>`, is clean as well.
- Give each value its own guard. One guard around a tuple or an array, as in `UserValue<(F, T)>`, ends the finding, but still drops the values in one go.
- For a type of `HOLDERS`, a guard at the field, as in `UserValue<CompletionMatcher>`, and a guard inside the type, as in `matcher: UserValue<MatchFn>`, both end the finding. The guard inside ends it for every owner. It has to be in the type of the field: a guard that only a closure captures, as in `let f = UserValue::new(f); Box::new(move |x| f(x))`, does not show in any type.
- When a file in `HOLDERS` moves, add the new path in a change to `tools/syn-check`, or convert the fields that name the type.

## The ratchet

The rule shares `tools/syn-check/drop-isolation.lock` with the other drop isolation rules, under the same [verdicts and rules for rows](drop-isolated-field.md#the-ratchet-drop-isolationlock). Every row names #4157.

The rule has a name of its own, and is no part of `drop-isolated-field`, because of that ratchet. The checker of the base commit rejects each new row of a rule that it knows, and skips those of a rule that it does not know.

## What it does not see

- A type of another file that holds a function and is missing from `HOLDERS`, such as an alias that is imported.
- A local variable that a closure or an `async` block takes, and the captures of one without `move`.
- A parameter that only a format string in the closure names, such as `"{value}"`.
- Two values without a function between them. Review covers them outside the `GUARDED` types.
- A tuple or an array in a parameter that a closure, a block or an `async fn` takes. It counts as one value there, as does an alias of a tuple and a slice such as `Box<[F]>`.
- Values that one guard holds together, as in `UserValue<(F, T)>` (see [How to fix it](#how-to-fix-it)).

It also finds harmless code: a function that only this workspace passes in, and a function of the same file whose type parameter has the same name as one with a bound. A guard is correct and cheap there as well, and there is no suppression comment (#1044).

`tests/drop_isolated_functions.rs` holds minimal copies of the stages of #4178 before and after a fix.
