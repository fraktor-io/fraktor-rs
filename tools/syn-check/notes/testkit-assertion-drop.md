# testkit-assertion-drop (#4009, no legacy lint)

A failing assertion of a test kit panics while the kit still holds values of the user: the message it took from a queue, the value the test expects, the elements it has collected. When the `Drop` of one of them panics during that unwind, the process ends with `SIGABRT`. The test run stops, and the message of the assertion is lost. Outside an unwind it takes two panicking drops to get there. Here one is enough. Apache Pekko leaves such values to the garbage collector, which fails nobody.

`DropOneByOne` and `UserValue` keep the panic of a drop inside. [`drop-isolated-field`](drop-isolated-field.md) asks for them in fields. This rule asks for them in the functions of a test kit.

## Scope

`crates/*-testkit/*/src/**`, `crates/*-testkit-typed/*/src/**` and `crates/*-tck/*/src/**`, without test files.

## What is a finding

| Check | Function | Required |
|---|---|---|
| Takers | A method that is not `pub` (private, `pub(crate)`, `pub(super)`), takes `self`, and returns `Option<P>` or `Vec<P>` of payload | Return `DropOneByOne<..>` |
| Expectations | A function named `expect_*`, `receive_*` or `request_next*` with a panicking token in its body and a parameter whose type is a type parameter, or `impl IntoIterator` over one | The first use of the parameter is inside the argument of `UserValue::new` or `DropOneByOne` |
| Collectors | A `pub` function named `expect_*`, `receive*` or `fish_*` that returns `Vec<P>` of payload, with a panicking token in its body | `DropOneByOne` occurs in the body |

- **Payload** is what `drop-isolated-field` takes for it: a type parameter of the function or of its `impl` block, `dyn Any`, `dyn Fn*`, `dyn Future`, and the names in `PAYLOADS`. A value inside `UserValue` or `DropOneByOne`, behind a reference, or named only by an `ActorRef`, `Weak` or `PhantomData` does not count.
- **Panicking tokens** are `panic!`, `assert!`, `assert_eq!`, `assert_ne!`, `unreachable!`, `.expect(` and `.unwrap(`. They also count in a closure and in the input of another macro.
- **A use** of a parameter is its plain name in an expression, in the input of a macro, or in a format string such as `"got {expected:?}"`. A parameter that is never used is a finding, because it drops at the end of the function.
- A wrapper that only passes the value on has no panicking token, so it is clean. The function it calls guards the value.

There is one finding for each function in the first and the third check, and one for each parameter in the second.

## How to fix it

```rust
fn receive_one(&self, max: Duration) -> DropOneByOne<Option<M>>;

pub fn expect_message(&self, max: Duration, expected: M) -> M {
  let expected = UserValue::new(expected);
  let mut received = self.receive_one(max);
  if let Some(message) = received.take_if(|message| *message == *expected) {
    return message; // The caller owns it now.
  }
  panic!("expected {:?}, found {:?}", *expected, *received)
}
```

- Collect into `DropOneByOne(Vec::new())`, and hand the vector to the caller with `into_inner()`.
- Turn `impl IntoIterator<Item = T>` into `DropOneByOne(Vec::from_iter(expected))` before the first assertion.
- No public signature changes. A public method returns the plain value, and its caller owns the drop.

## Trait methods

An `impl Trait for ..` block and a trait definition are left out of the first and the third check, because their methods have no visibility of their own. The trait also decides what a method returns, and it is often in another crate: `take_behavior_on_failure` of `StubbedActorContext` is a method of `ActorContext`. The second check covers them, because its fix is inside the body.

## The ratchet

The rule shares `tools/syn-check/drop-isolation.lock` with `drop-isolated-field`. A row is `testkit-assertion-drop <path> <count> #<issue>`. The [verdicts and the rules for rows](drop-isolated-field.md#the-ratchet-drop-isolationlock) are the same: the count is exact, it only shrinks, and no row is added.

The rule landed together with its first rows. The checker of the base did not know the rule and skipped them. From then on the base judges them as well.

## What it does not see

- Which values are alive at a panic. That would be dataflow (#1982). An assertion before `UserValue::new(expected)`, or a value that leaves its guard and then meets a panic, passes.
- A value that a function takes from a guard of another function, such as the plain result of its own public `receive_*`.
- An iterator whose values another function checks, as in `for expected in all { self.expect_next(expected); }`. The body has no panicking token, but the iterator still holds the other values when `expect_next` panics.
- A by-value parameter of another type, such as `Vec<T>`, `Option<T>` or `impl Iterator<Item = T>`, and a payload name that is missing from the table or hidden behind an alias.
- A `Result`, a tuple or another type around the `Option` or `Vec` that a method returns, and a single value it returns, such as `T`.
- A free function that takes values, and a function with another name.
- What a called function or a macro definition does.

The names are fixed and nothing is resolved, so the rule can also find a function that guards its values elsewhere. Naming the guard in the body is correct and cheap, and there is no suppression comment (#1044). Look for another unguarded value there before you call a finding harmless. Two functions that looked so were not:

- `TestProbe::fish_for_message_pf` guarded the messages, but not the values that the function of the test owns.
- `TestActorRef::receive_with` guarded the message, but not the error that the actor failed with.

Child-process tests in the kits show that a guard works. This rule only keeps the common shapes from coming back. `tests/testkit_assertion_drop.rs` holds minimal copies of #3993, #4002, #4003 and #4011 before and after their fixes.
