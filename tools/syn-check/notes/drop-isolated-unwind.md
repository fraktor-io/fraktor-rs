# drop-isolated-unwind (#4178, no legacy lint)

A function takes a closure or a value of the user, and something panics before it is called or handed on: the `Clone` of a message, or a caught failure that is thrown again. The unwind drops what the function still holds. When that `Drop` panics as well, the process ends with `SIGABRT`. Apache Pekko leaves such values to the garbage collector, which fails nobody.

[`drop-isolated-local`](drop-isolated-local.md) asks for a guard in front of an assertion and of a text. This rule asks for the same guard in front of three more operations. It uses the same flat scan for the first use of a name (`src/rules/body_uses.rs`) and keeps no moves, branches or types, and no scopes except for the name that a `let` gives to a [handle](#what-is-a-finding) (#1982).

## Scope

The same files as `drop-isolated-field`: `crates/<group>/<role>/src/**` without test files, `domain` and `port`.

## What is a finding

A parameter that owns a user value is a finding when the body has an operation of this table, and the first use of the parameter in the source is not inside the argument of `UserValue::new`, `DropOneByOne` or `ActorError::into_parts`, or that guard comes behind the operation. What owns a user value is the same as in `drop-isolated-local`.

| Operation | Why it can start or continue an unwind |
|---|---|
| `.clone()` or `.cloned()` of a parameter whose written type is a type parameter, or a reference to one | It runs the `Clone` of the user |
| `.clone()` of a parameter whose written type is a container of a type parameter, or a reference to one (#4207). A container is a tuple, an array, or a type of `CONTAINERS` in `src/rules/drop_isolated_unwind.rs`, such as `Option`, `Result`, `Box`, `Vec`, `HashMap`, `SmallVec`, `DropOneByOne` and `UserValue` | It runs the `Clone` of each value in it |
| `.cloned()` of a parameter such as `Option<&T>` or `Result<&T, E>` | It runs the `Clone` of what the reference points to |
| `.copy(..)` with an argument, as in `MessageCast::copy` | It runs the `Clone` of a message behind a registered cast |
| `resume_unwind(..)`, `resume_panic(..)` | It throws a caught panic again |
| `.catch_send(..)`, `.refuse_late_on_unwind(..)` | It may drop the closure it gets without a call, or throw its panic again |
| `assert!`, `assert_eq!`, `assert_ne!`, `panic!`, only for a parameter whose first use is inside a guard that gets another value, as in `DropOneByOne(Some(body(self)))`, or that comes behind the assertion | `drop-isolated-local` takes each first use inside a guard for a guard in front of everything, and its rows cannot grow |

A guard counts for the value that it gets. `UserValue::new(f.clone())`, `UserValue::new(Look::at(&f))`, `UserValue::new(f())` and `UserValue::new(format!("{f:?}"))` do not guard `f`. A method leaves its receiver where it is when it is named `clone`, `cloned`, `iter`, `iter_mut` or `text`, or starts with `as_`, `is_` or `to_`. Any other method, such as `into_inner` or `without_routing_head`, counts as one that takes the receiver.

A guard that a `move` closure makes does not exist until somebody calls the closure, and the closure holds the raw value until then. Such a guard counts only for an operation in the same closure, also in a closure inside it. It does not count for one in another closure, which may run first. A guard around the whole closure counts. The same holds for an `async move` block and its first poll.

| Written | Verdict |
|---|---|
| `let task = move \|\| { let f = UserValue::new(f); .. }; value.clone();` | One finding |
| `let f = UserValue::new(f); let task = move \|\| ..; value.clone();` | Clean |
| `let task = UserValue::new(move \|\| f()); value.clone();` | Clean |
| `let held = UserValue::new((move \|\| { value.clone(); f })());` | One finding |
| `value.clone(); let f = UserValue::new(f);` | One finding |
| `spawn(move \|\| { let f = UserValue::new(f); .. resume_unwind(failure) })` | Clean |
| `let task = move \|\| { let f = UserValue::new(f); .. }; let trigger = move \|\| value.clone();` | One finding |
| `let copy = UserValue::new(value.clone());` with an owned `value` | One finding |

A guard counts for an operation when its call ends in front of the end of the operation. So `catch_send(.., UserValue::new(f))` is clean, and `UserValue::new(Both::of(f, value.clone()))` is not. What a `move` closure or an `async move` block does, runs behind the guard when the guard gets it as it is, or as a part of a tuple, of `Box::new(..)`, `Arc::new(..)` or `Rc::new(..)`, or of a constructor such as `Some(..)`. Any other one in the argument, as in `UserValue::new((move || { value.clone(); f })())` or `UserValue::new(build(move || ..))`, may run before the guard is there, so the guard does not count for it.

The `Clone` of a handle only counts, so `Arc<T>`, `Rc<T>`, `Weak<T>`, `PhantomData<T>`, `ActorRef<T>`, `&[T]` and a container of them are no container of `T`. The same holds for a container of a `Message`, of a number, or of a type parameter that is a plain value. Of any other generic type, such as `Flow<T>`, the text does not tell, so it does not count.

A `let` that puts a container into `Arc::new`, `Arc::from`, `Rc::new` or `Rc::from` under the name of the parameter makes that name a handle until the end of the block. This is about the text of one `let`, and follows no value.

| Written | Verdict for `f: impl FnOnce()` next to it |
|---|---|
| `value: &Option<T>` with `value.clone()` | One finding |
| `value: Option<&T>` with `value.cloned()` | One finding |
| `value: Option<&T>` with `value.clone()` | Clean: it copies the reference |
| `value: &Arc<T>` or `value: &Option<Arc<T>>` with `value.clone()` | Clean |
| `values: Vec<T>` with `let values = Arc::new(values); values.clone();` | Clean |
| `value: T` with `let value = Arc::new(value); value.clone();` | One finding for a `T` without a guard. `drop-isolation.lock` has rows with such findings, and the checker of the base commit still asks for them |

## The form of a `let` that opens a guard

A `let` that opens the guard of a parameter is a guard itself (#4224). This is a convention about the text of one statement. The rule follows no value through a block, a branch or an arm, and the other statements do not count, so a wrapper in the next statement does not help and a body without any operation is no excuse (#1982). It covers a parameter that owns a user value, and one whose written type is a guard of one, such as `message: UserValue<Message>`.

Two forms are a finding on the line of the `let`, unless its expression is a call of `UserValue::new` or `DropOneByOne`:

- the variable has the name of the guard, and `<name>.into_inner` is written anywhere in the expression;
- the expression is `<name>.into_inner()` and nothing else.

| Written | Verdict |
|---|---|
| `let message = message.into_inner();` | One finding |
| `let raw = message.into_inner();` | One finding |
| `let message = message.into_inner(); let message = UserValue::new(message);` | One finding |
| `let message = UserValue::new(message.into_inner().without_routing_head());` | Clean |
| `mailbox.catch_send(.., \|\| queue(message.into_inner()));` | Clean |
| `let is_taken = self.take(message.into_inner());` | Clean |

What the text cannot show is left to tests that run. `crates/actor/bundle/tests/unsent_message_drop_mbt_test.rs` sends messages whose drop panics through the real `RoutedEndpoint::send_started`, and ends with `SIGABRT` when the message has no guard there.

## One finding for each parameter

For the operations of the table there is one finding for each parameter, which names an operation without a guard. The order in the source counts, not what runs: an operation in a closure counts where the closure is written, also when it is called behind the guard. A parameter that is itself the argument of the rethrow, as in `resume_unwind(payload)`, does not count for that operation.

## How to fix it

```rust
pub(crate) fn read<U: 'static, R>(&self, f: impl FnOnce(&U) -> R) -> Option<R> {
  let f = UserValue::new(f);
  let boxed = UserValue::new(shared.cast.copy(&shared.message)?);
  let boxed: &dyn Any = &*boxed;
  boxed.downcast_ref::<U>().map(f.into_inner())
}
```

Give each value its own guard at the top of the body, also a closure that is not called yet, and take it out with `into_inner()` behind what can panic.

## The ratchet

The rule shares `tools/syn-check/drop-isolation.lock` with the other drop isolation rules, under the same [verdicts and rules for rows](drop-isolated-field.md#the-ratchet-drop-isolationlock). Every row names #4157. It has a name of its own for the reason in [`drop-isolated-functions`](drop-isolated-functions.md#the-ratchet).

## What it does not see

- A `Clone` of anything else, such as a field, a local variable, an element of a collection, a `T::Item`, or a generic type that is missing from `CONTAINERS`. Most calls of `.clone()` copy a handle such as `Arc`, `ActorRef` or `Message`, and the text does not tell which one runs code of the user. Counting each of them reported almost 400 more.
- A closure or an `async` block without `move` that makes the only guard, as in `run(|| UserValue::new(f))`. The scan reads its body as a part of the function.
- A catcher that does not throw again, such as `catch_unwind` or `StreamError::catching`. A value that its closure owns can still meet a panic of that closure.
- A local variable, the value in `self`, and a value that leaves its guard in another form than the two above, such as `take()`, a field of the guard, or a `let` with a pattern. `lend_out` and `take` in `carried/message.rs` and `into_value` in `lent_message.rs` take no such parameter, so only review covers them.
- A `Clone` that reads the same message again while it is lent, as in `message_cast.rs`. That ends in a wait and not in a second panic.

It also finds harmless code: a function that gives the value away before the operation, and a closure that only this workspace passes in. A guard is correct and cheap there as well, and there is no suppression comment (#1044).

`tests/drop_isolated_unwind.rs` holds minimal copies of the functions of #4178 before and after a fix.
