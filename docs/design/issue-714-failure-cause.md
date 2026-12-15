# Design: #714 Cause values passed to deciders and restart hooks

English | [日本語](./issue-714-failure-cause.ja.md)

Design for [Issue #714](https://github.com/fraktor-io/fraktor-rs/issues/714). Defines how Rust represents the `Throwable` passed to Pekko v2.0.0's `Decider` and the `reason` passed to `Actor.preRestart(reason, message)` and `Actor.postRestart(reason)`. Updated from the earlier prototype design (`proto/issue-714-a`) to match current `main`.

Pinned revisions:

- fraktor-rs: `main` `89827d88e` (after the crate split; supervision lives in `crates/fraktor-actor-kernel` and includes `FailureKind::NonException` from #1150).
- Pekko: `v2.0.0` (`9fbd2283b1cf701c90a1223bf621942c191db61f`).

Summary first. Add a public `FailureCause` type in `kernel::supervision` as a 1:1 counterpart to upstream (owner decision, 2026-12-05). Change `Decider` to `Fn(&ActorRef, &FailureCause) -> Directive`, add `reason: &FailureCause` to `Actor::post_restart`, and change `Actor::pre_restart`'s `reason` to `&FailureCause`. Because all crates are `0.x` with `publish = false`, update the existing public signatures directly and migrate all call sites in one pass with a script. Split delivery into two PRs: PR 1 adds `FailureCause` and updates `Decider`; PR 2 updates `post_restart` and `pre_restart`.

## 1. Upstream

| Upstream API | Definition (v2.0.0) | Value received |
|:---|:---|:---|
| `type Decider = PartialFunction[Throwable, Directive]` | `actor/FaultHandling.scala:251` | `Throwable` thrown by the child; `sender()` is the failed child |
| `SupervisorStrategy.handleFailure` | same `:365-389` | `decider.applyOrElse(cause, escalateDefault)` |
| `ActorCell.handleFailure` | `dungeon/FaultHandling.scala:305-316` | On `Escalate`, runs `throw f.cause`; the parent above receives the same value |
| `handleInvokeFailure` | same `:215-233` | Sends `Failed(self, t, uid)` to parent; a value thrown by a decider becomes that parent's own failure |
| `faultRecreate`, `finishRecreate` | same `:91-118`, `:278-302` | `preRestart(cause, message)`, `postRestart(cause)`, and `restart(cause)` for surviving children; failure in `finishRecreate` becomes `PostRestartException(self, e, cause)` |
| `Actor.preRestart(reason: Throwable, message: Option[Any])` | `Actor.scala:627` | Cause of restart and the message being handled when it failed |
| `Actor.postRestart(reason: Throwable)` | `Actor.scala:645` | Cause of restart; defaults to calling `preStart()` |
| `ActorInitializationException(actor, message, cause)` | `Actor.scala:198-213` | Wrapper for initialization failures |
| `PostRestartException(actor, cause, originalCause)` | `Actor.scala:247-252` | Failure during restart; carries the original cause |
| `ActorKilledException`, `DeathPactException(dead)` | `Actor.scala:177`, `:282` | `Kill` and unhandled `Terminated` |

Upstream tests that rely on cause values underpin #202 sub-issues (#721, #724, #725) and `SupervisorHierarchySpec`: extracting the inner value from `PostRestartException(_, f: Failure, _)` (`SupervisorHierarchySpec` L219-245), sending `reason.getMessage` from `postRestart(reason)` (`SupervisorSpec` L65-67), and comparing `getCause` inside a decider (`SupervisorSpec` L518-546).

## 2. Current fraktor (`main` `89827d88e`)

- `Decider` is `dyn Fn(&ActorRef, FailureKind) -> Directive + Send + Sync` (`supervisor_strategy.rs`). No value is passed.
- `Actor::pre_restart(context, reason: &(dyn Any + Send), message)` receives a `Logging::Error` event as `reason` (`fault_recreate` and `failure_reason` in `executor_value.rs`).
- `Actor::post_restart(context)` takes no cause.
- Internal `Failure` (`dispatch/system_message.rs`) holds kind, cause name, message text, value (`Option<ErrorCause>`), initialization failure origin, and restart failure original cause (`restart_cause`). `Recreate` carries `RestartCause` and keeps the cause chain in `CauseMessage`. All of these are `pub(crate)`.
- `ErrorCause` (`pub(crate)`) shares `&str` and `String` via `Arc<dyn Any + Send + Sync>`, and stores other values in a single slot borrowed by readers. Concurrent reads while borrowed return `CauseReadBusy` (#401).

Call site counts (counted with `grep`; all live inside this workspace):

| API | Count | Locations |
|:---|---:|:---|
| `with_decider(` | 161 | 12 kernel `src` files, 27 actor `tests` files, 3 testkit `tests` files |
| `fn post_restart(` | 95 | 12 kernel `src` files, 25 actor `tests` files, 4 testkit files |
| `fn pre_restart(` | 81 | 12 kernel `src` files, 23 actor `tests` files, 1 testkit file |

Only one `pre_restart` implementation reads `reason` (`actor_system_spec.rs`), and its downcast to `&str` currently fails because it receives a log event.

## 3. Value type: `FailureCause`

Place in `crates/fraktor-actor-kernel/src/kernel/supervision/failure_cause.rs` and export as `kernel::supervision::FailureCause`.

```rust
#[derive(Clone)]
pub struct FailureCause { chain: Arc<Vec<CauseLink>>, at: usize }

impl FailureCause {
  pub fn kind(&self) -> FailureKind;                       // defaultDecider classification
  pub fn message(&self) -> &str;                           // Throwable.getMessage
  pub fn is<T: Any>(&self) -> bool;                        // case _: T
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy>;
  pub fn cause(&self) -> Option<&FailureCause>;            // wrapper getCause
  pub fn original_cause(&self) -> Option<FailureCause>;    // PostRestartException.originalCause
  pub fn actor_path(&self) -> Option<&ActorPath>;          // wrapper getActor
}
```

Keep constructors (`thrown`, `from_chain`, `CauseLink`) `pub(crate)`. Upstream also keeps `ActorInitializationException` and `PostRestartException` constructors `private[pekko]`; users only throw their own values.

Design rationale:

1. **Map upstream wrappers to kind plus accessors instead of a type hierarchy.** In Scala, `case _: ActorInitializationException` also matches its subclass `PostRestartException`. Rust has no subtyping. Fraktor already exposes `FailureKind` for this classification and uses it in the default decider. Introducing separate public wrapper types would duplicate that classification. `kind()` returns `FailureKind` including `NonException`.
2. **Reuse `ErrorCause` as the value container.** Panic payloads are `Box<dyn Any + Send>` without `Sync`, so they cannot go into `Arc<dyn Any + Send + Sync>`. Match `with_ref` to `Logging::Error::with_cause_ref` so the codebase has one way to read panic values.
3. **Preserve value identity.** Upstream passes the same `Throwable` across escalation and `Recreate`. Because `ErrorCause` wraps an `Arc`, clones of `Failure`, values received by upper parents on escalate, and values carried by `Recreate` all point to the same payload.
4. **Give `Kill` a payload too.** `DeathPact` failures already carry `DeathPactException`. Because `Kill` has no payload, attach `ActorKilledException` when building `FailureCause` so `is::<ActorKilledException>()` matches upstream `case _: ActorKilledException`. Published log events stay unchanged.
5. **When reading the value can be busy.** Matching upstream `handleFailure`, the executor invokes the decider before publishing the failure (`choose_decision` runs before `log_supervision_failure` in `handle_failed`). When the decider reads the value, nobody else holds a borrow. Restart hooks run after publishing, so if an event sink on another thread is borrowing the same value at that instant, `with_ref` can return `CauseReadBusy`. Upstream `Throwable` is always readable, so this is a Rust-specific difference for sharing non-`Sync` payloads. It cannot collide on the current single-threaded executor.
6. **Store the cause chain flat.** `PostRestartException.originalCause` nests, growing by one link each time a decider restarts a `PostRestart` failure. A recursive wrapper type would recurse on construction and drop proportional to chain depth. `FailureCause` stores the chain as `Vec<CauseLink>` inside one `Arc` and tracks its position with an index. `original_cause()` returns a value pointing to the next index in the same chain (which is why it returns a value rather than a reference). Both construction and drop are iterative and use constant stack space.
7. **Nested wrappers point to their own actor.** Populate `actor_path` on `RestartCause` wrappers (the failing actor for initialization failures, and the actor whose restart failed for restart failures) for restart failures as well. When a parent escalates a child's restart failure and the parent's own restart also fails, the inner wrapper's `actor_path()` and message still refer to the child.

Do not implement `PartialEq` on `FailureCause`. Upstream `Throwable` equality defaults to identity; callers compare inner values through `with_ref`.

`no_std`: `FailureCause` uses only `crate::kernel::sync::Arc`, `alloc::string::String`, and `ErrorCause`, all already used in `no_std` kernel code.

## 4. API changes

| API | Change | Migration |
|:---|:---|:---|
| `Decider`, `with_decider`, `default_decider` | Change second parameter to `&FailureCause` | Bodies branching on kind read `cause.kind()`; forward directly to `default_decider` |
| `Actor::post_restart` | Add `reason: &FailureCause` (PR 2) | Add one parameter; default still calls `pre_start` |
| `Actor::pre_restart` | Change `reason` to `&FailureCause` (PR 2) | Update type; implementations reading `reason` use `message()` or `with_ref` |

Perform the migration with a script (document the steps in the PR body). For deciders with a named second parameter, rewrite value uses of the parameter in the body to `cause.kind()`, keeping pass-through calls to `default_decider` intact. Helper functions that took `FailureKind` now take `&FailureCause`.

Tests outside the kernel cannot construct `FailureCause` (constructors are `pub(crate)`). Move the five direct `default_decider` kind checks from `r1` in `death_pact_spec.rs` into kernel unit tests in `supervisor_strategy_test.rs`.

## 5. Executor changes

- `choose_decision` takes `&Failure`, constructs `FailureCause` once, and passes it to `decide_catching`.
- Add `failure_cause` (from `Failure`) and `restart_cause_value` (from a `RestartCause` chain) in `executor_value.rs`. Keep wrapper messages identical to the currently published text (`initialization_cause_message` and `post_restart_cause_message`).
- Do not change supervision decision ordering, system message ordering, or published events.
- In PR 2, build `FailureCause` from `RestartCause` and pass it to `pre_restart` and `post_restart`.

## 6. MBT

Wrote a new spec `crates/fraktor-actor/specs/failure_cause.qnt` solely from upstream. It models three actors (grandparent `g`, parent `p` with a child-preserving `preRestart`, and child `c`) and represents each cause as `(kind, value_id, wrapped_original_cause_id)`.

- Invariants: every cause seen by a restart hook was decided by some decider (`hooksSeeDecidedCauses`), and a `PostRestart` failure wraps the cause of the restart that `c` went through (`postRestartWrapsADecidedCause`).
- Broken variants: `KindOnly` (decider reads kind only, matching current `main`), `PostRestartWithoutCause` (`postRestart` receives no cause, matching current `main`), and `DropsOriginal` (`PostRestart` failure loses its original cause).

Placed Rust replay in `crates/fraktor-actor-kernel/src/kernel/executor/stage4a/failure_cause_mbt_test.rs` and registered it in `mbt-replays.json`. PR 1 compares causes received by deciders (`pDecider` and `gDecider`) and rejects `KindOnly` and `DropsOriginal`. PR 2 adds comparisons for causes received by hooks (`cPre`, `cPost`, `pPre`, `pPost`) and `PostRestartWithoutCause`.

## 7. Remaining differences from upstream

- Upstream `Decider` is a partial function where unmatched values default to `Escalate` (`applyOrElse(cause, escalateDefault)`). Rust closures are total, so callers write the fallback branch explicitly.
- Upstream's default decider escalates non-`Exception` `Throwable`s. Rust panics do not distinguish `Exception` from `Error`, so fraktor treats caught panics as `MessageHandling` and reserves `NonException` for executor assertion failures (#1150). This design does not change that.
