# #701: MDC value type

English | [日本語](./issue-701-mdc-value.ja.md)

> Status: The owner approved Option A (replace `Mdc` with `BTreeMap<String, MdcValue>`) on 2026-12-04. Throwaway prototypes comparing Option A and Option B live on unpushed branches `proto/issue-701-a` and `proto/issue-701-b`.

[Issue #701](https://github.com/fraktor-io/fraktor-rs/issues/701)

## Upstream

- `type MDC = Map[String, Any]` (`actor/src/main/scala/org/apache/pekko/event/Logging.scala:1176`). Values can have any type.
- Ticket 3671 in `LoggerSpec` (`actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:241-281`) asserts `w.mdc("requestId") == 1` and `w.mdc("currentMsgLength") == 22` as integers.
- On the consumer side, `Slf4jLogger.withMdc` (`slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:135-140`) converts each value with `String.valueOf(v)` before passing it on.

## Current fraktor

`Mdc` is an alias for `BTreeMap<String, String>` (`crates/actor/bundle/src/kernel/actor/Logging.rs:21`), restricting values to strings. Four public APIs pass this type:

1. `LogEvent::mdc(&self) -> &Mdc`
2. `Warning::with_cause(cause, log_source, log_class, message, mdc: Mdc)`
3. `LogPublisher::set_mdc(&mut self, mdc: Option<&Mdc>)`
4. `empty_mdc() -> Mdc`

## Option A: `MdcValue`

Define `Mdc = BTreeMap<String, MdcValue>`. The four public signatures keep their surface spelling, while the underlying `Mdc` alias changes.

```rust
pub struct MdcValue {
  value: Arc<dyn Any + Send + Sync>,   // crate::kernel::sync::Arc
  eq: fn(&(dyn Any + Send + Sync), &(dyn Any + Send + Sync)) -> bool,
  fmt: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
}

impl MdcValue {
  pub fn new<T: Any + PartialEq + fmt::Debug + Send + Sync>(value: T) -> Self;
  pub fn opaque<T: Any + Send + Sync>(value: T) -> Self;
  pub fn downcast_ref<T: Any>(&self) -> Option<&T>;
  pub fn is<T: Any>(&self) -> bool;
}
// Clone, PartialEq, Debug
// From<&str>, From<String> (both stored as String), From<i32>, From<i64>, From<u32>, From<u64>, From<usize>, From<bool>, From<f64>
```

### (1) Type bounds that keep `no_std` sharing and cloning contracts

- Current contracts have three requirements:
  - Events implement `Clone` (`Warning`, `Error`, `Info`, and `Debug` derive `Clone`).
  - Events are `Send + Sync` so subscribers on other threads can receive them.
  - `LogPublisher::set_mdc` clones the passed map. Mutating the original map later does not affect already published events.
- `MdcValue` stores the value in `Arc<dyn Any + Send + Sync>`. `Clone` clones the reference without cloning the inner value. Because the value is immutable, mutating a cloned map does not change values in other maps. Key insertion and removal happen per map, so the cloning contract stays intact.
- Use the bound `T: Any + Send + Sync` (`Any` implies `'static`). Follow the kernel rule by using `crate::kernel::sync::Arc` and constructing it via `Arc::from(Box::new(v) as Box<dyn Any + Send + Sync>)`. Only `alloc` is required, so `no_std` and `thumbv7em` continue to work.
- Capture type-specific function pointers for equality and `Debug` at construction time, because `dyn Any` supports neither comparison nor formatting. Function pointers are `Send + Sync`, so no extra bounds are needed.

### (2) Handling types without equality or `Debug`

- Prototyping revealed asymmetric equality: `new(1_i32) == opaque(1_i32)` returned `true`, while the reverse returned `false`. The left-hand operand alone selected the comparison strategy. The final implementation stores the comparison mode (value vs. identity) on each value and returns `false` whenever modes differ. When modes match, `new` compares using `PartialEq` for the same concrete type, and `opaque` compares allocation identity. Symmetry and transitivity always hold for `opaque`, and hold for `new` whenever the inner type's `PartialEq` satisfies them. Regression tests live in `tests/mdc_value_test.rs`.
- `MdcValue::new` requires `T: PartialEq + Debug`. Two values are equal when they have the same type and equal inner values. Formatting delegates to `T`'s `Debug`.
- `MdcValue::opaque` supports types without `PartialEq` or `Debug`. This matches upstream `Any` values whose class does not override `equals` or `toString`. Equality uses pointer identity (`Arc::ptr_eq`), matching Java's default `Object.equals`. Formatting prints `core::any::type_name::<T>()`, matching Java's default `Object.toString` printing the class name.
- Values of different types are never equal. Scala `==` evaluates `1 == 1L` as `true`, whereas Rust treats `i32` and `i64` as distinct types. Record this as an intentional design choice and do not normalize numeric types.
- Defer adding a constructor that captures `Display` (such as `MdcValue::display`) for consumers that need string conversion like SLF4J's `String.valueOf`. No such consumer exists yet; track it in a separate issue if needed. Since #3996 `MdcValue` itself implements `Display` with the text that every logger writes: a string is its text, an absent string is `null`, and any other value is its `Debug`.

### (3) Migration diff for existing string call sites

Nothing under `src` reads `Mdc` values as strings. Only tests need updates.

| Location | Current | Option A |
|:---|:---|:---|
| `tests/log_publisher_format_test.rs:104` | `Mdc::from([("messageLength".to_owned(), "3".to_owned())])` | `Mdc::from([("messageLength".to_owned(), MdcValue::from(3_i32))])` (upstream `ActorWithMDC.java` stores length as an integer) |
| `length_mdc` in `tests/logging_adapter_test.rs:242-243` | Stores value as `String` | Stores value as `MdcValue::from(length)` (integer); caller assertions change from `"8"` to `8` |
| `ActorWithMdc::mdc` in `tests/logger_spec.rs` | `self.req_id.to_string()`, `cmim.len().to_string()` | `MdcValue::from(self.req_id)`, `MdcValue::from(cmim.len() as i32)` |
| `tests/diagnostic_actor_logging_test.rs` | `self.delivery.to_string()` and string matching | `MdcValue::from(self.delivery)` and `downcast_ref::<u32>()` |
| `Logging.rs` | `pub type Mdc = BTreeMap<String, String>` | `pub type Mdc = BTreeMap<String, MdcValue>`, with `MdcValue` in `Logging/mdc_value.rs` (one type per file) |

`empty_mdc`, `LogEvent::mdc`, `Warning::with_cause`, and `LogPublisher::set_mdc` pass the new `Mdc` through with no body changes. Attach the `scripts/pub_api_diff.py` diff to the implementation PR after the decision.

## Test criteria

Write RED tests first after the decision.

1. Upstream values `1` and `22` arrive as integers. Assert `mdc["requestId"].downcast_ref::<i32>() == Some(&1)` and `mdc["currentMsgLength"].downcast_ref::<i32>() == Some(&22)` in Ticket 3671. Once passing, count Ticket 3671 as ported and remove it from `tests_not_counted`.
2. Distinguish string `"1"` from integer `1` by type. Assert `MdcValue::from("1") != MdcValue::from(1_i32)` and `MdcValue::from("1").downcast_ref::<i32>() == None`.
3. Support user-defined types. Store a custom type implementing `PartialEq + Debug` with `new` and extract it with `downcast_ref`. Store a type without those traits with `opaque`, verifying that clones of the same value are equal while separately constructed values are not.

Verify two negative controls: mutating `From<i32>` to store a string must fail criteria 1 and 2, and mutating `opaque` equality to always return `true` must fail criterion 3.

## Option B and Option C

- **Option B.** Closed enum (string, integer, float, boolean). Satisfies criteria 1 and 2, but fails criterion 3 (user-defined types).
- **Option C.** Do not fix and close as an environment difference. Satisfies none of criteria 1 through 3.
