# #432 Subscribe to LogEvent once to receive all log levels

English | [日本語](./issue-432-logevent-subscription.ja.md)

The fraktor-rs design baseline is main commit `0eee37bec12d220454ab077a2b077204d85b09e9`, and the Apache Pekko upstream reference is v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Subscription and delivery observations were pinned at test commit `3e9e14bb8537f766980ccab588993262842a51b7`.

## What the pinned upstream reference observes

A single probe subscribes to `LogEvent.class` once on the system event stream. Values emitted by the logger arrive with their original level, message body, MDC, and specified cause intact. Three of the four cases use subscription, each with different inputs. [Pinned upstream LoggingAdapterTest.java](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/java/org/apache/pekko/event/LoggingAdapterTest.java) | [GitHub #432](https://github.com/fraktor-io/fraktor-rs/issues/432)

| Upstream / Rust case | Current Rust subscription | Observations preserved in follow-up tests |
|---|---|---|
| mustFormatMessage / `must_format_message` | Subscribes to 4 concrete types | Order: Error, Error with cause, Warning, Info, Debug. Format expansion, empty MDC, and cause identity (`Arc::ptr_eq` in Rust) |
| mustCallMdcForEveryLog / `must_call_mdc_for_every_log` | Subscribes to 4 concrete types | Order: Error, Warning, Info, Debug, Debug. MDC `messageLength` values are 8, 9, 9, empty, 29 in order (strings in Rust) |
| mustSupportMdcNull / `must_support_mdc_null` | Subscribes to Info only | Input "Null MDC" produces Info with the same body and empty MDC |
| mustBeAbleToCreateLogEventsWithOldConstructor / `must_be_able_to_create_log_events_with_old_constructor` | No subscription | Control case for the legacy constructor |

The port target is `crates/fraktor-actor/tests/logging_adapter_test.rs`. Because the first three cases pass with per-type subscriptions alone, they cannot detect missing parent-to-child delivery. At the baseline, `EventClass::of::<dyn LogEvent>()` fails to compile with E0277. In baseline `ledger/nodes.yaml`, `LoggingAdapterTest` has status `unported`, triage `pending`, and total/ported/passing counts of 4/1/1. `cases.excluded` is empty; the three cases above are listed under `rust.tests_not_counted` as `deferred`, and the one counted case is the legacy constructor. `docs/pekko-differences.md` lists #432 as a temporary difference.

## Register four parent-child edges in the existing dispatch table

`Error`, `Warning`, `Info`, and `Debug` implement the public trait `LogEvent` in `kernel::actor::Logging`. `EventClass::of<T: 'static>()` uses the type's `TypeId` as the key and its type name for display, which carries an implicit `Sized` bound. `EventStream::declare_subclass<Child, Parent>()` also requires both types to be `Sized` and passes the key pair to `declare_subclass(child, parent)` on the bus. At construction time, `ActorSystem` registers `DeadLetter`, `SuppressedDeadLetter`, `Dropped`, and `UnhandledMessage` under `AllDeadLetters`. No matching declarations exist for the four log types.

`LogPublisher::new` holds a weak reference to the stream bus. `log` attaches MDC to a level-specific concrete value, `error` constructs an `Error` with a cause, and both pass the value to the same bus. `LogMarkerAdapter` also passes concrete values to `EventStream::publish`. `EventStreamBus::publish_through` then selects channels from the concrete type (or payload type when re-sending an existing `Message`) and delivers a `Message` to each recipient. Default logger level changes subscribe to and unsubscribe from each level's concrete channel.

The proposed change fits in two files.

1. In `kernel/event/event_class.rs`, relax the public signature to `EventClass::of<T: ?Sized + 'static>()`. Both `TypeId` and `type_name` work under this bound. Subscribers reuse the existing public trait and call `stream.subscribe(Some(probe.ref_handle()), EventClass::of::<dyn LogEvent>())` once.
2. In `kernel/event/event_stream.rs`, allow `?Sized` on `Parent` only in public `declare_subclass`, keeping the bound on `Child`. In `EventStream::new`, call `declare_subclass::<Error, dyn LogEvent>()` and the corresponding declarations for `Warning`, `Info`, and `Debug` once each before returning the stream. Both system-owned and directly constructed streams go through this entry point, and clones share the registered table. The `DeadLetter` registration site and the standalone `EventStreamBus` construction contract remain unchanged.

The parent key is unified on `dyn LogEvent + 'static`. Boxed types or trait objects with extra auto traits can produce different keys. The parent key represents a subscription channel; probes still extract received values as concrete types. The only public API change is relaxing a type-parameter bound, which preserves emitted values, existing `Sized` call sites, and `no_std` dependencies. Callers adding custom event types declare their parent explicitly on that stream. Automatic trait-implementation discovery, new parent marker types, dispatch enums, and re-publishing to parent types are not needed.

#382 matches supertypes of the inner cause inside `Error`, while #432 classifies the outer event's `TypeId`. The only shared design principle is explicit parent-child registration. Cause classification does not belong in `BusState`, which holds subscribers, so #432 does not depend on finalizing, implementing, or closing #382. [GitHub #382](https://github.com/fraktor-io/fraktor-rs/issues/382)

## Follow-up RED tests and acceptance criteria

In the three existing cases, replace only the subscription calls with the single call above. Do not register parent-child edges in the tests, because that would hide a missing registration at system startup; leave registration to the system. The initial RED at the baseline SHA is E0277 on `of::<dyn LogEvent>()`. After relaxing only the trait bound, the next RED is that the parent probe does not receive the first `Error`. The legacy constructor case remains an independent passing control.

Candidate new test `log_event_subscription_routes_only_matching_concrete_events` uses a single stream on a system with debug notifications disabled: probe A subscribes to the parent only, B to `Error` only, C to both parent and `Error`, and D to `any`. C's parent subscription returns `true`; subscribing again to the same parent and to the inherited `Error` both return `false`. Complete initialization before publishing, then publish `Error("E")`, `Warning("W")`, `Info("I")`, and `Debug("D")` in that order through the logger, followed by one custom concrete value `Other(7)` directly on the stream. Call `run_until_idle` after each publish to finish delivery.

| Probe | Concrete values drained (exact order and count) |
|---|---|
| A, C (each) | `Error(E)`, `Warning(W)`, `Info(I)`, `Debug(D)` |
| B | `Error(E)` |
| D | The 4 events above plus `Other(7)` |

Verify `expect_no_message` on each queue immediately after the expected sequence. D serves as a control proving that unrelated events were actually published. Observe unsubscriptions next, separating publish and drain steps.

- Unsubscribing A from `Error` returns `true`. A subsequent `Error` does not reach A, while `Warning` still arrives. Unsubscribing A from the parent stops the remaining log levels, and repeating that unsubscription returns `false`. Probe B's `Error` subscription stays active.
- Unsubscribing C from the parent also removes it from the four inherited channels. Parent and child registrations for the same recipient are not independent reference counts. After unsubscribing D from all channels, neither logs nor `Other` arrive.
- Existing controls cover subscribe-all, `AllDeadLetters` and its four children, custom multi-parent and transitive hierarchies, restoration via alternate paths, unsubscription on actor stop, and default logger level changes. Do not add an edge between the log parent and the dead-letter parent.

Suggested commands for the follow-up implementer (assuming the new case lives in `logging_adapter_test`):

```sh
cargo test -p fraktor-actor --test logging_adapter_test must_format_message -- --exact
cargo test -p fraktor-actor --test logging_adapter_test
cargo test -p fraktor-actor --test event_stream_spec
cargo test -p fraktor-actor --test dead_letter_supression_spec
cargo check -p fraktor-actor --no-default-features
```

Independent review should check parent key identity, the direction of the four edges, initial registration on every `EventStream`, delivery count per publish, and preservation of cause and MDC. Check subscribe/unsubscribe return values and alternate-path restoration against current `BusState` rules. Implementation scope is small (two type bounds and four built-in edges). Verification is broader, covering upstream parity for the three existing cases plus overlap and unsubscription controls. Because the only state change is the initial classification table populated at stream construction, transition rules for subscribe, unsubscribe, and watch do not change, and `event_stream_unsubscriber.qnt` needs no update. Capturing RED output, running post-implementation control tests, independent review, and re-evaluating excluded counts are follow-up work.
