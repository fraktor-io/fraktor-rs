# drop-isolated-functions (#4178, no legacy lint)

Rust drops the fields of a struct and the captures of a closure in one go. A function of the user owns what it captured, and the `Drop` of that may panic. When two such values lie side by side and both drops panic, the second panic meets the unwind of the first one, and the process ends with `SIGABRT`. No catcher around the owner helps. Apache Pekko leaves such values to the garbage collector, which fails nobody.

[`drop-isolated-field`](drop-isolated-field.md) asks for a guard around a collection, and for a guard on each field of the types in its `GUARDED` table. This rule asks for one wherever a function of the user has a neighbour. It is about what is written in one item or in one function: it follows no values and resolves no names (#1982). The only other files it reads are those of a fixed table.

## Scope

The same files as `drop-isolated-field`: `crates/<group>/<role>/src/**` without test files, `domain` and `port`.

## What is a finding

| Place | Values that are compared | Finding |
|---|---|---|
| The fields of a `struct` or of one `enum` variant | Each field whose written type owns a user value outside `UserValue` and `DropOneByOne` | Each of them, when there are two or more and one is a function |
| The body of a `move` closure or an `async move` block | Each parameter of the function around it that owns a user value, is named in there, and did not go into a guard at its first use, outside of any `move` closure and `async move` block | Each of them, when there are two or more and one is a function |
| The parameters of an `async fn` | Each parameter that owns a user value, and a `self` by value. Its future takes all of them before the body runs, so a guard in the body does not count, and a closure in the body is no other finding | Each of them, when there are two or more and one is a function |
| The argument of one guard, also in the body of an `async fn`, outside of any `move` closure and `async move` block | Each parameter that owns a user value and goes into the guard as it is, without a guard of its own in front, and each one that `into_inner()` takes out of its guard there | Each of them, when there are two or more and one is a function |

**A function** is one of these, also inside `Box`, `Arc`, `Option` and the like:

- `dyn Fn`, `dyn FnMut` or `dyn FnOnce`, or a parameter written as `impl` of one
- a type parameter that the `struct`, the `enum`, or any `impl` in the same file bounds by `Fn`, `FnMut` or `FnOnce`. A bound of a function counts for its own parameters only. A type parameter that is `Copy` as well, or an `impl Fn() + Copy`, has no `Drop` and does not count
- a `type` alias of such a type in the same file
- a name in `HOLDERS` of `src/rules/drop_isolated_functions.rs`: `CompletionMatcher`, `FailureMatcher`, `SinkDelivery` and `StageTarget`. The table gives the file of each. The name counts while that file has a field with an unguarded function, or an alias of that name for one. It also counts when the file is gone

**A tuple and an array** drop their parts in one go as well, so each part counts by itself: `pair: (F, T)` has two user values, and `both: [F; 2]` has two functions. An array counts as two unless its length is written as `0` or `1`. The same holds inside another type, such as `Option<(F, T)>`. A field or a parameter with such a type is one finding, whatever number of values it has.

**`self`** counts in an `async fn` when it is taken by value, also as `Box<Self>` or `Pin<Box<Self>>`. The rule does not know what the type holds, so any such `self` is a user value. It is a function when the type behind `impl` holds one, as in `impl<F: Fn()> Stage<F>`.

**One guard is there for one value.** `UserValue::new((f, g))` drops both functions in one go. The rule reads what the guard gets as it is: a name, a part of a tuple, an array, `vec![..]`, `Box::new(..)` and its relatives, a constructor such as `Some(..)`, or the receiver of a method whose name starts with `into_`. `DropOneByOne` drops each element of an array and of `vec![..]` by itself, so these do not count together. A parameter that went into a guard first, or whose written type is a guard, such as `f: UserValue<F>`, may go into another one, unless `into_inner()` takes it out again. A guard in a type is judged in the same way: `UserValue<(F, T)>` is a finding, and `(UserValue<F>, UserValue<T>)` is not.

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
| `{ pair: (F, T) }` or `{ pair: UserValue<(F, T)> }` with `F: Fn()` | One finding |
| `{ pair: (UserValue<F>, UserValue<T>) }` | Clean |
| `async fn owner<F: FnOnce()>(self, f: F)` | Two findings |
| `async fn owner<F: FnOnce()>(&self, f: F)` | Clean |
| `let both = UserValue::new((f, g));` | Two findings |
| `let both = (UserValue::new(f), UserValue::new(g));` | Clean |
| `UserValue::new((f.into_inner(), g.into_inner()))` with `f: UserValue<F>` and `g: UserValue<G>` | Two findings |
| `UserValue::new((f, g))` with the same parameters | Clean |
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

- Make an `async fn` a plain `fn` that returns `impl Future`, makes the guards, and ends with an `async move` block. A parameter whose written type is a guard, such as `f: UserValue<F>`, is clean as well. Guard `self` under another name, as in `let owner = UserValue::new(self);`.
- Give each value its own guard. One guard around a tuple still drops the values in one go, so take a tuple apart first, as in `let (f, value) = pair;`.
- For a type of `HOLDERS`, a guard at the field, as in `UserValue<CompletionMatcher>`, and a guard inside the type, as in `matcher: UserValue<MatchFn>`, both end the finding. The guard inside ends it for every owner. It has to be in the type of the field: a guard that only a closure captures, as in `let f = UserValue::new(f); Box::new(move |x| f(x))`, does not show in any type.
- When a file in `HOLDERS` moves, add the new path in a change to `tools/syn-check`, or convert the fields that name the type.

## The ratchet

The rule shares `tools/syn-check/drop-isolation.lock` with the other drop isolation rules, under the same [verdicts and rules for rows](drop-isolated-field.md#the-ratchet-drop-isolationlock). Every row names #4157.

The rule has a name of its own, and is no part of `drop-isolated-field`, because of that ratchet. The checker of the base commit rejects each new row of a rule that it knows, and skips those of a rule that it does not know.

## What it does not see

- A type of another file that holds a function and is missing from `HOLDERS`, such as an alias that is imported.
- A local variable that a closure or an `async` block takes, and the captures of one without `move`.
- A parameter that only a format string in the closure names, such as `"{value}"`.
- Two values without a function between them, also in one tuple or one guard. Review covers them outside the `GUARDED` types.
- A `self` that a `move` closure or an `async move` block takes.
- One guard around several values inside a `move` closure or an `async move` block.
- A `move` closure that lies next to another value in one guard, as in `UserValue::new((move || f(), g))`, and a guard around the result of a function that takes several values, as in `UserValue::new(Both::of(f, g))`.

It also finds harmless code: a function that only this workspace passes in, a function of the same file whose type parameter has the same name as one with a bound, and a `self` whose type holds no user value. A guard is correct and cheap there as well, and there is no suppression comment (#1044).

`tests/drop_isolated_functions.rs` holds minimal copies of the stages of #4178 before and after a fix, and the tuples, the receivers and the shared guards of #4207.
