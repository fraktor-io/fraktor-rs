# Responsibility boundary of `fraktor-actor-domain` (DDD domain layer) and full kernel inventory (#2163 phase 1)

English | [日本語](./kernel-domain-ddd-boundary.ja.md)

`fraktor-actor-domain` is not a dumping ground for extracted decision logic solely for Lean verification. It is the DDD domain layer, and the domain objects placed there are also verified in Lean (owner directive, 2026-12-09). This document defines three things:

1. The criteria for deciding which types belong in `fraktor-actor-domain` and which types stay in `fraktor-actor-kernel`.
2. A full inventory classifying every file under `crates/actor/kernel/src/` against those criteria.
3. The phased migration order (Waves) split into small PRs, together with the Lean 4 proofs to build in each Wave.

> **Superseded in part by #3844.** The placement rules for every crate group are now in [Domain object placement](../guides/porting-and-design.md#6-module-structure-naming-boundaries-and-structural-rules). Where this document differs, that section applies. In particular:
>
> - Domain crates may use `alloc`, and may use `alloc::sync::Arc` to share immutable structure. Interior mutability and `Weak` remain prohibited.
> - A public value object moves whole, and its kernel duplicate goes in the same PR. Core extraction (Section 2.7) is no longer used.
> - The Waves of #3844 replace the Waves in Section 5.
> - Sections 3, 4, and 8 are a snapshot of `470039464`. In Section 8, "Needs owner decision B" and "Domain does not use alloc today" are settled: such a type is a migration candidate of #3844. `Arc` alone no longer keeps an immutable type in the kernel.

This phase does not move production code. All `file:line` references in the inventory come from `main` at `470039464`.

## 1. Owner directives used as premises

| Directive | How this document applies it |
|---|---|
| `kernel-domain` is the DDD domain layer, and its domain objects are also used for Lean verification | Primary placement criterion in Section 2 |
| Move value objects (VOs) as domain primitives first, and move entities too if any exist | Section 5 Waves start with VOs and place the entity (`SystemLifecycle`) in W4 |
| Creating a domain service requires prior owner approval | Rule in Section 2.4. Candidates are listed in Section 6 and excluded from Waves |
| Every moved domain file must include Lean 4 proofs (#2164) | Rule in Section 2.5. Each Wave lists proposed theorems |

## 2. Placement criteria

### 2.1 What belongs in `kernel-domain`

Place a type and its methods in `kernel-domain` when all of the following conditions hold:

- The type represents an actor-model domain concept and is either a value object (VO) or a pure entity.
  - A VO has no identity and is compared by value. Its constructor enforces invariants so invalid values cannot be created (domain primitive).
  - A pure entity holds state-transition rules on its own methods. It mutates state through `&mut self` without locks or atomics. Its owner (`kernel`) handles concurrency control.
- The type has at least one invariant or decision (branching, state transition, priority rule, or numeric bound) that can be stated as a Lean 4 theorem.
- The type is `no_std` with zero crate dependencies (`KERNEL_DOMAIN: set()` in `scripts/check_crate_dependencies.py`). It uses only `core` and `alloc` (#3844).
- The type contains no interior mutability (`Cell`, `RefCell`, `spin::Once`, locks, atomics), no `Weak`, no trait objects, no closures, no `Future` or `Waker`, and no `TypeId`. It may hold `alloc::sync::Arc` only to share immutable structure (#3844).
- Dependencies point strictly one way, from `fraktor-actor-kernel` to `fraktor-actor-domain`. Domain code never names kernel types.

### 2.2 What stays in `kernel`

- Runtime execution mechanisms: mailbox execution, dispatchers, schedulers, timers, and execution hosts.
- Interior mutability, locks, atomics, and concurrency control. Types holding `LockCell`, `SpinSync*`, `spin::Once`, or `critical_section::Mutex`.
- Port integration. Trait definitions (extension points and ports), and types holding trait objects or closures.
- Types that reference any of the above. Messages and envelopes holding `ActorRef`, `AnyMessage`, or `SystemMessage` stay here even if they look like values ("runtime-dependent" in Section 4).
- Kernel-side adaptors. Types that only wrap and convert domain types as public kernel types (for example `receive_timeout_setting.rs`).

### 2.3 Classification order

In the inventory, each file was checked from top to bottom and assigned the first matching category:

1. Files containing only `mod` and `use` declarations go to wiring (keep in kernel).
2. Files under `test_support/` go to test support (keep in kernel).
3. Files containing anything forbidden in Section 2.1 (interior mutability, atomics, shared ownership, `Future`, trait objects, closures, or trait definitions) go to runtime mechanism (keep in kernel). `Error::source` returning `dyn Error` and `&dyn fmt::Display` arguments are not counted.
4. Files referencing a type from step 3 through `use`, `crate::`, or `super::` paths (propagated transitively) go to runtime-dependent (keep in kernel).
5. Remaining files were classified manually in this order: kernel-side adaptors wrapping domain types, types using `TypeId` or RNG sources, control messages and markers, VOs without decisions, generic utilities outside the actor model, error values without decisions, VO candidates depending on `alloc` or `port`, and migration targets.

### 2.4 Domain services require prior approval

A domain service is a pure function that belongs to no VO or entity, or an operation spanning multiple domain objects placed as a standalone type or free function.

- Do not place a domain service in `kernel-domain` without prior owner approval. Candidates found in the inventory are excluded from Waves and listed with rationale in Section 6.
- First check whether a decision can become a method on the VO or entity it belongs to (rich domain model). If it fits as a method, it is not a domain service.
- Associated functions that take multiple domain objects and compute a result value (`*Decision::decide` such as `PermitAcquireDecision::decide`, and `SingleChild::pick_from`) can also be read as domain services. #3844 approves them as pure decision functions (Section 6.2).

### 2.5 Lean 4 proofs are mandatory (#2164)

- Every file moved to `kernel-domain` must include Lean 4 proofs in the same PR. Proofs must not use `sorry`.
- Proofs must target the Lean code extracted from domain Rust via Charon and Aeneas (`extract.crate_dir = crates/actor/domain` in `tools/lean/targets/<Name>.json`). Proofs against a hand-written model alone are insufficient.
- Do not move types that have no decision logic just to write vacuous theorems (Section 2.7).
- Add one `Lean #<issue>: <theorem-name>` line per added theorem in the commit message (Section 2 of `lean-lines-howto.md`).

### 2.6 Cross-crate re-exports are forbidden

- `kernel`, tests, and `tools` crates must reference domain types at their defining path (`fraktor_actor_domain::<module>::<Type>`). `kernel` must not re-export domain types with `pub use` (see the `module-wiring` rule in `CLAUDE.md`).
- Inside `kernel-domain`, wiring is restricted to a direct parent exposing a leaf module via `mod x; pub use x::X;`. Do not flatten domain modules; mirror the kernel's boundary hierarchy (`actor_ref`, `supervision`, `dispatch`, `executor`, and similar modules).

### 2.7 Two migration patterns

Since #3844, every type moves whole, whether it is public or not. The migrations before #3844 used two patterns:

| Pattern | When to use | Approach | Precedent |
|---|---|---|---|
| Whole move | `pub(crate)` or `pub(super)` types | Move the type and its tests to `kernel-domain` and update kernel callers to the defining path | `PoolDrainDecision`, `FatalDeliveryState` |
| Core extraction | Public `pub` types used by callers | Place the core with decisions and invariants in `kernel-domain`. Keep the public type in `kernel`, convert to the core, and delegate | `receive_timeout_setting.rs`, `restart_limit.rs` |

Core extraction leaves two parallel types of the same shape. Do not use it for a new migration. #3844 moves the public type whole, lets callers import it from the domain crate, and deletes the kernel duplicate and its conversion methods in the same PR. It leaves no re-export.

For the `Address` phase, following the owner ruling, values and decisions move to `kernel-domain`, while URI parsing and formatting stay in `kernel`. Approved public value objects are defined in `fraktor_actor_domain::actor`, and `typed` and `typed` testkit reference them directly.

Do not move VOs without decision logic (plain enums or wrappers) by themselves. Move them in the same Wave that extracts the decision using them.

## 3. Current `kernel-domain` files and Lean targets

| Domain file | Types | Lean target | Proof kind |
|---|---|---|---|
| `actor_system/payload_verdict.rs`, `actor_system/termination_state.rs` | `PayloadVerdict`, `TerminationState` | TerminationOutcome | Extracted |
| `actor_system/runtime_choice.rs` | `RuntimeChoice` | RuntimeChoice | Extracted |
| `actor_system/scheduler_thread_decision.rs`, `actor_system/scheduler_thread_input.rs` | `SchedulerThreadDecision`, `SchedulerThreadInput` | SchedulerThreadDecision | Extracted |
| `actor_system/system_drop_decision.rs`, `actor_system/system_drop_input.rs`, `actor_system/system_runner.rs` | `SystemDropDecision`, `SystemDropInput`, `SystemRunner` | SystemDropDecision | Extracted |
| `dispatch/mailbox/cell_place.rs` | `CellPlace` | CellPlace | Extracted |
| `dispatch/mailbox/system_stash_level.rs` | `SystemStashLevel` | SystemStashLevel | Extracted |
| `event/log_event_kind.rs`, `event/logged_cause.rs`, `event/throwable_decision.rs` | `LogEventKind`, `LoggedCause`, `ThrowableDecision` | Slf4jMessage | Extracted |
| `event/logger_init_reply.rs`, `event/logger_init_verdict.rs` | `LoggerInitReply`, `LoggerInitVerdict` | LoggerInit | Hand-written model (`rust_paths` empty) |
| `executor/calling_thread_lock_decision.rs` | `CallingThreadLockDecision` | CallingThreadLock | Extracted |
| `executor/calling_thread_queue_visits.rs` | `CallingThreadQueueVisits` | CallingThreadQueueVisits | Extracted |
| `executor/default_dispatcher_decision.rs` | `DefaultDispatcherDecision` | DefaultDispatcherChoice | Extracted |
| `executor/fatal_delivery_state.rs` | `FatalDeliveryState` | FatalDelivery | Extracted |
| `executor/fork_join_decision.rs` | `is_served_before` | ForkJoinQueueChoice | Extracted |
| `executor/lookout_round.rs` | `LookoutRound` | LookoutRound | Extracted |
| `executor/permit_acquire_decision.rs` | `PermitAcquireDecision` | PermitAcquire | Hand-written model (`rust_paths` empty) |
| `executor/pool_drain_decision.rs`, `pool_drain_input.rs` | `PoolDrainDecision`, `PoolDrainInput` | PoolDrain | Extracted |
| `executor/queue_rescue.rs`, `queue_leave_decision.rs` | `QueueRescue`, `QueueLeaveDecision` | QueueRescue | Extracted |
| `executor/runs_before_yield.rs` | `RunsBeforeYield` | RunsBeforeYield | Extracted |
| `executor/worker_count_decision.rs`, `worker_count_input.rs` | `WorkerCountDecision`, `WorkerCountInput` | WorkerCount | Extracted |
| `extension/scheduler_choice.rs` | `SchedulerChoice` | ExtensionSchedulerChoice | Extracted |
| `receive_timeout/*` | `ReceiveTimeoutSetting`, `ReceiveTimeoutState`, `ReceiveTimeoutTask` | ReceiveTimeout | Extracted |
| `routing/resizer_bounds.rs` | `ResizerBounds` | ResizerBounds | Hand-written model (`rust_paths` empty) |
| `routing/router_declaration.rs` | `RouterDeclaration` | RouterDeclaration | Extracted |
| `supervision/hook_outcome_resolution.rs` | `HookOutcomeResolution` | HookOutcomeResolution | Extracted |
| `supervision/restart_history.rs`, `retry_limit.rs` | `RestartHistory`, `RetryLimit` | RestartHistory | Extracted (whole crate) |

Every file in `kernel-domain` has a Lean target. However, LoggerInit, PermitAcquire, and ResizerBounds prove properties over hand-written models rather than Lean extracted from domain Rust. Because that does not satisfy Section 2.5, migrating them to extracted proofs is tracked as remaining work under #2164 (separate from the Waves in this document).

Four targets inside `kernel` already have extracted proofs: FraktorBits (`collections/frequency_sketch/bits.rs`), ChildSelection (4 files in `actor/actor_ref/`), RoundUp (`actor/scheduler/round_up.rs`), and TokenBucket (`timing/token_bucket/token_bucket_value.rs`). BoundedPushWait proves kernel's `push_timeout.rs` and `push_wait_decision.rs` against a hand-written model. FraktorBits is classified as a generic utility (Decision C); the others appear as candidates in Sections 5 and 6.

## 4. Inventory method and summary

`crates/actor/kernel/src/` contains 718 `.rs` files. Of those, 211 are test files (`*_test.rs` and files under `tests/`), which follow the same verdict as their subject file (if the subject moves, its tests move with it). The remaining 507 files are listed one per row in Section 8.

Classification followed the order in Section 2.3: steps 1 through 4 were run mechanically by script, and step 5 was decided manually. For each file, the script extracted the first type-definition line, checked for forbidden constructs, collected kernel types referenced via `use`, `crate::`, and `super::`, and propagated runtime dependencies to a fixed point. References inside comments were ignored. When a type name appeared in multiple files (17 names such as `Message`, `Payload`, and `Guardian`), the module name in the `use` path disambiguated the defining file. All 25 runtime-dependent rows referencing files with overlapping names were read manually to confirm the dependency was real.

| Category | File count | Verdict |
|---|---:|---|
| Runtime mechanism | 205 | Keep in kernel |
| Runtime-dependent | 84 | Keep in kernel |
| Wiring | 61 | Keep in kernel (update wiring in the Wave that moves children) |
| Generic utility | 50 | Needs owner decision C |
| VO candidate (alloc) | 27 | Needs owner decision B |
| Error value | 20 | Keep in kernel |
| VO (no decision) | 13 | Keep in kernel (move together in the Wave that extracts the decision) |
| Control message / marker | 14 | Keep in kernel |
| Test support | 9 | Keep in kernel |
| Kernel-side adaptor | 3 | Keep in kernel |
| VO (migration target) | 11 | Migration target W1, W3, W4, W5, #3844 |
| Entity (migration target) | 1 | Migration target W4 |
| VO (pending 6.2) | 3 | Needs owner decision 6.2 (W2) |
| Domain service candidate | 3 | Needs owner decision 6.2 (W1b, W2), E |
| VO / Entity (pending Decision D) | 2 | Needs owner decision D (W6) |
| VO candidate (port) | 1 | Needs owner decision D |
| Total | 507 | |

Some "Runtime mechanism" files may still hide pure decisions that can be factored out of locks. Because this inventory classifies whole files, it does not exhaustively list every embedded decision. The ones identified here are `restart_on_exception` at `supervisor_strategy.rs:61` and `default_directive` at `:69`, which move in W3 as methods on `FailureKind`.

## 5. Phased migration Waves

Each Wave is a single PR. No Wave changes the public kernel API. Common steps for every Wave:

- Add an Apache-2.0 header to every new domain file. Record upstream attribution in the header without adding rows to `docs/design/issue-206-file-origin.tsv`.
  - `tools/license-headers/check_changed_origins.py:134-143` fails with `manifest-row-added` if a row is added for a path absent from base. Do not add rows for new domain paths, and do not rewrite existing rows to domain paths (rewriting also counts as adding a path absent from base).
  - The same script verifies that files detected by git as renames (`-M`) preserve the upstream attribution from the base header, and that new files carry the third-party notices required by their classification. For whole moves, carry over the original header notices unchanged.
  - For core extractions where the original kernel file remains, keep its existing manifest row untouched.
  - For core extractions, the new domain file is an added file rather than a git rename. Copy every copyright and attribution notice from the source kernel file's header verbatim into the extracted domain file's header (`docs/design/issue-206-license-policy.md:104-106`, Apache-2.0 Section 4(c)). For example, when extracting from `push_timeout.rs` in W1, copy the ASF notice, `This file is part of the Apache Pekko project, which was derived from Akka.`, `Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>`, and `This file has been modified from the Apache Pekko original.` in their original order. If the source file carries third-party copyright notices (listed in the manifest's third-party notice column), copy those verbatim as well.
- Move tests (`*_test.rs`) into `kernel-domain` alongside the type. Update kernel call sites to import from the defining path.
- Point `rust_paths` and `extract` (`crate_dir`, `start_from`, `cargo_args`) for the target in `tools/lean/targets/<Name>.json` at `kernel-domain`, and regenerate Charon and Aeneas outputs. Wrap local Lean runs with `heavy-queue run --kind lean`.
- The RestartHistory target has no `start_from` and extracts the entire `kernel-domain` crate (`rust_paths: crates/actor/domain/*`). Adding any file to `kernel-domain` changes generated files such as `tools/lean/product/RestartHistory/Types.lean` and `Funs.lean`. Merge Waves strictly one at a time rather than opening them in parallel.
- Because behavior does not change, existing `.qnt` specs and MBT tests should pass after updating Rust paths. If any fail, fix them in the same Wave.

In the table below, "Files naming type" counts files matched by `grep -rlw` for the moved type names at `470039464`. Matches in crates outside `kernel` refer to the public kernel type and are not edited during core extraction.

| Wave | Targets | Pattern | Lean target | Files naming type (kernel / tools / other crates) | Prerequisites |
|---|---|---|---|---|---|
| W1 | `PushTimeout` | Core extraction | Add extraction to BoundedPushWait | 17 / 1 / 12 | None |
| W3 | `Directive`, `FailureKind`, `RestartWindow`, and default decisions | Core extraction | New DefaultDecider; add to RestartHistory | 31 / 1 / 48 | None |
| W4 | `SystemLifecycle`, `EndStage`, `UserGuardianSenderGeneration` | Whole move | New SystemLifecycle | 12 / 0 / (name collisions only) | None |
| W5 | `CapacityLimit`, `Throughput`, `ThroughputDeadline`, `Scope` | Core extraction | New DispatchSettings, Deploy | 28 / 10 / 20 | None |
| W1b | `PushWaitDecision` | Whole move | Switch BoundedPushWait to extraction | 5 / 1 / 0 | Approval in 6.2 |
| W2 | `ActorUid`, `UidSelector`, `ParentCell`, `SingleChild` | Whole move | ChildSelection (repoint extraction to domain) | 10 / 3 / 0 | Approval in 6.2 |
| W6 | `TokenBucket` | Core extraction | TokenBucket (repoint extraction to domain) | 5 / 8 / 2 | Decision D |

Eleven files across W1, W3, W4, and W5 (10 VOs and 1 entity) can start without further owner approval.

### W1: Push timeout (`PushTimeout`)

- Place the core of `PushTimeout` (`actor/dispatch_settings/push_timeout.rs:34`) in `fraktor_actor_domain::dispatch::push_timeout`. `from_signed_nanos`, `resolve`, and `is_immediate` are methods on `PushTimeout` itself, so they are not domain services.
- BoundedPushWait currently proves a hand-written model (`rust_paths` empty). In W1, add Lean extracted from `kernel-domain` and reprove the 6 `PushTimeout` theorems (`negative_nanos_is_infinite`, `zero_nanos_is_immediate`, `positive_nanos_is_finite`, `bounded_capacity_id_always_immediate`, `explicit_setting_wins`, `unset_falls_back_to_default`) against the generated functions. Keep the 7 `decide` theorems on the model until W1b.
- Extraction compatibility has not been verified yet. `PushTimeout::Finite` holds `core::time::Duration`, whose Aeneas representation exists in RoundUp's `CoreTime.lean`. Verify extraction succeeds first when starting W1.
- W1 is scheduled first for two reasons: the model theorems already exist, and the file was just added in #1512 (`470039464`), so conflicts with concurrent work are unlikely.

### W3: Default supervision decisions

- Place the cores of `Directive` (`actor/supervision/directive.rs:32`), `FailureKind` (`failure_kind.rs:27`), and `RestartWindow` (`restart_window.rs:30`) in `fraktor_actor_domain::supervision`.
- Move `default_directive` (`supervisor_strategy.rs:69`) to `FailureKind::default_directive`, and move the `FailureKind`-to-`Directive` part of `restart_on_exception` (`:61`) to `FailureKind::exception_directive`. Keep reading `FailureCause` in `kernel`. Both are methods on `FailureKind`, so they are not domain services.
- `Directive` has no decision logic itself, but moves together as the return value of `FailureKind`'s methods (Section 2.7). Do not write standalone theorems for `Directive`.
- `RestartWindow::duration` (truncation to milliseconds and capping at `i32::MAX` milliseconds) builds the window passed to domain's `RestartHistory::request_permission`, so add its theorems to the RestartHistory target.
- Proposed theorems: `default_directive_message_handling_restarts`, `default_directive_stops_lifecycle_failures`, `default_directive_non_exception_escalates`, `exception_directive_restarts_every_exception`, `window_truncated_to_millis`, `window_capped_at_i32_max_millis`, `unbounded_has_no_window`.

### W4: System lifecycle (entity)

- `SystemLifecycle` (`executor/guardian/system_lifecycle.rs:74`) is a pure entity holding `&mut self` state transitions for guardian notification and stop, termination reservation and ordering, and fatal delivery handling. It sits as a field of executor state (`ExecutorState::lifecycle` in `executor_value.rs`), holds no locks itself, and already uses domain's `FatalDeliveryState`.
- Move `EndStage` (`executor/end_stage.rs:39`, advancing stages along `TerminationOrder`) and `UserGuardianSenderGeneration` (`user_guardian_sender_generation.rs:19`, `matches`) together with it. All three are `pub(super)`, so move them whole.
- Proposed theorems match the inspected bodies (`end_stage.rs:58-82`, `system_lifecycle.rs:123-308`):
  - `end_stage_reaches_finish`: Under either order, at most 6 calls to `next` from `first` reach `Finish`, and the next call returns `None`.
  - `user_first_runs_hooks_before_system_branch`: Under `UserFirst`, `Hooks` precedes `SystemBranch(AfterHooks)`.
  - `system_first_never_runs_hooks`: Under `SystemFirst`, `Hooks` is never visited.
  - `mark_told_returns_previous`: `mark_told` returns the previous flag and returns `true` on the second call.
  - `begin_stopping_user_guardian_once`, `begin_stopping_system_guardian_once_and_marks_down`, `take_deferred_completion_once`, `claim_boundary_close_once`, `clear_reservation_clears_end_request`.
  - `advanced_generation_does_not_match`: For any generation below `u64::MAX`, `advance` produces a generation that no longer matches the original.
- Do not move `executor/timing/clock_generation.rs` or `scatter_gather_timeout_key.rs`; neither contains decision logic.

### W5: Dispatch and deploy configuration VOs

- Place the cores of `CapacityLimit` (`from_count`, `bound`, `allows`), `Throughput` (`new` clamping 0 to 1), and `ThroughputDeadline` (`new` rejecting below 1 ms, saturating `from`) in `fraktor_actor_domain::dispatch`, and the core of `Scope::with_fallback` in `fraktor_actor_domain::deploy`.
- Proposed theorems: `from_count_zero_is_unlimited`, `bound_of_from_count_positive`, `allows_iff_below_bound`, `unlimited_allows_all`, `new_zero_is_one`, `messages_is_positive`, `new_rejects_below_one_milli`, `new_accepts_from_one_milli`, `from_saturates`, `with_fallback_local_keeps`, `no_scope_given_defers`.
- Do not move `MailboxDefinition` (constructor only, no decisions) or `MessagePriority` (plain `i32` wrapper).

### W1b and W2: After approval in 6.2

- W1b moves `PushWaitDecision` whole and switches the 7 `decide` theorems in BoundedPushWait to extracted proofs. Because `decide` compares `Duration::as_nanos` (`u128`), verify extraction works when starting W1b.
- W2 moves the 4 files in `actor/actor_ref/` whole into `fraktor_actor_domain::actor_ref` and repoints ChildSelection extraction to `kernel-domain`. Because ChildSelection extracts all 4 files as one target for its 14 theorems, do not move 3 files ahead while leaving `SingleChild` behind.

### W6: Token bucket (after Decision D)

- `TokenBucket` is an entity tracking remaining tokens and the last timestamp. Today it takes `fraktor-actor-port`'s `Clock` trait as a type parameter, so it cannot move to `kernel-domain`.
- Once Decision D approves taking time as a `now: i64` parameter, place the core in `fraktor_actor_domain::timing::token_bucket` and prove the existing TokenBucket theorems (`offer_step`, `offer_qnt_invariants`, and similar modules) on Lean extracted from `kernel-domain`. Add `new_rejects_negative_capacity` and `new_rejects_non_positive_period` for the `new` validation branches in `token_bucket_value.rs` (rejecting negative capacity and non-positive period).

### Remaining items outside these Waves

- The 27 `alloc`-dependent VO candidates (`ActorPath`, `Address`, `UriParts`, `ChildNames`, `SchedulerSettings`, `MailboxRequirement`, `MailboxSemantics`, and others) are migration candidates of #3844, because Decision B is settled. `ActorPath`, `Address`, and `UriParts` are core actor-model VOs with lexical path validation and are top priority.
- The 50 generic utilities (`collections`, `bytes`, `text`, `io/dns`, `pretty_duration`) will be decided after Decision C.

## 6. Candidates requiring prior owner approval (domain services)

### 6.1 `actor/scheduler/round_up.rs` (free functions)

- `round_up`, `wheel_deadline_for_ticks`, and `wheel_deadline_rounded` are free functions belonging to no type and spanning two values (tick duration and delay). Under Section 2.4, they qualify as a domain service. Extracted proofs already exist under the RoundUp target.
- Two options exist:
  - Option 1 (recommended): Introduce a tick-duration VO (such as `TickDuration`) and make all three functions methods on it. This avoids creating a domain service.
  - Option 2: Place them as a domain service in `fraktor_actor_domain::scheduler`.
- Do not move the file until one option is approved.

### 6.2 Functions computing a result value from multiple inputs (`decide`, `pick_from`)

- `PushWaitDecision::decide` (`dispatch/push_wait_decision.rs:43`) takes 6 inputs (capacity, room availability, `PushTimeout`, elapsed time, whether the host can wait, and cap) to compute a decision. `SingleChild::pick_from` (`actor/actor_ref/single_child.rs`) takes 4 inputs (`ParentCell`, two `ActorUid` values, and `UidSelector`). Both are associated functions on their result type, but because they span multiple domain objects they can also be read as domain services.
- Existing `kernel-domain` types `PermitAcquireDecision`, `PoolDrainDecision`, and `CallingThreadLockDecision` follow the same pattern and are already in `kernel-domain`.
- Two options exist:
  - Option 1 (recommended): Treat them as constructors of their result value and move them as part of the VO. This matches the 3 existing types and unblocks W1b and W2 as planned.
  - Option 2: Treat them as domain services. W1b and W2 wait for individual approval, and the 3 existing types are revisited.
- Decided in #3844: Option 1. Pure decision functions move with full-domain Lean 4 proofs.

## 7. Open questions requiring owner decision

#3844 settled Decisions A and B. The rows of C, D, and E are still open; #3844 moves the DNS values of C and leaves the other generic utilities and `TokenBucket` out of its scope.

| ID | Topic | Recommendation and rationale | Handling until decided |
|---|---|---|---|
| A | How to move public types: core extraction vs. whole move with user-facing re-export | Decided in #3844: whole move, without a re-export | None |
| B | Whether `kernel-domain` may use `extern crate alloc` (`String`, `Vec`) | Decided in #3844: allowed in every `crates/*/domain` crate | None. The 27 files are migration candidates |
| C | Where generic utilities belong (50 files across `collections`, `bytes`, `text`, `io/dns`, `pretty_duration` corresponding to Pekko `util` and `io`): `kernel-domain`, a separate domain crate, or `kernel` | Keep in `kernel`. They are not actor-model domain concepts and would dilute `kernel-domain` cohesion. FraktorBits is already proved via extraction from `kernel` | Keep all 50 files in `kernel` |
| D | Whether values depending on `port` types (`Clock` and timestamps) may accept plain integers or `core::time::Duration` in `kernel-domain` | Allow it. Passing time as an argument makes decisions pure and enables extracting TokenBucket proofs from `kernel-domain` | Keep `TokenBucket`, `EventOrigin`, and similar files in `kernel` |
| E | Whether `round_up.rs` (Section 6.1) becomes VO methods or a domain service | Option 1 (VO methods) | Keep in `kernel` |

## 8. Full inventory table

Column definitions:

- File:line: Line of the first type definition, or line 1 if the file defines no types.
- Category: Classification from Section 2.3.
- Verdict: Migration target (Wave), keep in kernel, or needs owner decision (Section 6.2 or Section 7 ID).
- Target module: Module path in `kernel-domain`.
- Affected crates: Crates under `crates/` and `tools/` where the type name matches `grep -rlw` (upper bound counted at `470039464`). For `pub(crate)` and `pub(super)` types, name collisions in other crates are excluded. Core extraction does not change public kernel APIs, so other crates require no code edits.
- Lean: Target and proposed theorems.
- Reason: Rationale for keeping in kernel or the migration pattern.

### 8.1 Directly under `src/` and `kernel/` (18 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/bytes.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/dispatch.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/event.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/execution_host.rs:1` | Functions only | Runtime mechanism | Keep in kernel | — | — | — | Execution host boundary (panic catching), depends on port types |
| `crates/actor/kernel/src/kernel/executor.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/id_allocator.rs:32` | `IdAllocator` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/io.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/message.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Message`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/pattern.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/routing.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/sync.rs:45` | `Arc`, `Arc`, `Weak`, `Weak` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/tests.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/text.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/timing.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/lib.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |

### 8.2 `kernel/actor` (96 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/actor_context.rs:73` | `ActorContext` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/error/actor_creation_error.rs:39` | `ActorCreationError` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `configuration_error` |
| `crates/actor/kernel/src/kernel/actor/actor_identity.rs:28` | `ActorIdentity` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/error/actor_killed_error.rs:27` | `ActorKilledError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/actor_selection/actor_not_found.rs:33` | `ActorNotFound` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/actor_path.rs:33` | `ActorPath` | VO candidate (alloc) | Needs owner decision B | — | — | — | The child module implements the path structure and validation. |
| `crates/actor/kernel/src/kernel/actor/actor_ref.rs:57` | `ActorRef` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_selection.rs:55` | `ActorSelection` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_selection/actor_selection_impl.rs:55,133,164` | `SelectionPathElement`, `ActorSelectionMessage`, `ActorSelectionInner` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `ActorSystem`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor.rs:159` | `BeforeInstallToken`, `DeliveryToken`, `Actor` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/address.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/dead_letter/all_dead_letters.rs:28` | `AllDeadLetters` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/dead_letter/any_dead_letter.rs:32` | `AnyDeadLetter` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/behavior_stack.rs:32` | `Frame`, `Running`, `BehaviorStack`, `RunningRestore` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/error/configuration_error.rs:37` | `ConfigurationError` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `error_cause` |
| `crates/actor/kernel/src/kernel/actor/fsm/current_state.rs:25` | `CurrentState` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/routing/router_config/custom_router_config.rs:31` | `CustomRouterConfig` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/dead_letter.rs:47` | `DeadLetter` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/dead_letter/dead_letter_log_limit.rs:29` | `DeadLetterLogLimit` | VO (no decision) | Keep in kernel | — | — | — | Config enum without decision logic (counting logic lives in runtime listener). Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/dead_letter/dead_letter_settings.rs:48` | `DeadLetterSettings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `setup` |
| `crates/actor/kernel/src/kernel/actor/dead_letter/dead_letter_suppression.rs:31` | `DeadLetterSuppression` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/dead_letter/dead_letters_shared.rs:67` | `DeadLettersShared` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/death_pact_error.rs:32` | `DeathPactError` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/debug_settings.rs:29` | `DebugSettings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `setup` |
| `crates/actor/kernel/src/kernel/actor/deploy.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Deploy`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/diagnostic_actor_adapter.rs:38` | `DiagnosticActorAdapter` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/diagnostic_actor_logging.rs:40` | `DiagnosticActorLogging` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `DispatchSettings`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/dropped.rs:33` | `Dropped` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/extension.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and the `Extension` marker trait. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/routing/router_config/from_config.rs:34` | `FromConfig` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/fsm.rs:111` | `StateFunction`, `PlainTransitionHandler`, `ViewTransitionHandler`, `TransitionHandler`, `ListenerTerminated`, `Fsm` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/construction.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/fsm/logging/fsm_log_entry.rs:29` | `FsmLogEntry` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message` |
| `crates/actor/kernel/src/kernel/actor/fsm/logging/fsm_log_reader.rs:31` | `SharedEntries`, `FsmLogReader` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/actor/fsm/logging.rs:34` | `LogRecorder` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/fsm_state.rs:28` | `UnhandledFunction`, `FsmStateParts`, `UnhandledChange`, `FsmState` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/fsm_stop_reason.rs:29` | `FsmStopReason` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message` |
| `crates/actor/kernel/src/kernel/actor/fsm/fsm_timeout.rs:28` | `FsmTimeout` | VO (no decision) | Keep in kernel | — | — | — | Time enum without decision logic. Consuming logic is embedded in FSM runtime (`fsm.rs`). Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/fsm/named_timers.rs:46` | `TimerWatcher`, `NamedTimer`, `NamedTimers` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/state_timer.rs:34` | `StateTimer` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/fsm/timer_port.rs:32` | `TimerPort` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/fsm/timer_mark.rs:23` | `FsmTimerMode`, `FsmTimerMark` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/fsm/fsm_transform_helper.rs:33` | `FsmTransformHelper` | Runtime mechanism | Keep in kernel | — | — | — | Holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/make_transition.rs:39` | `TerminationHandler`, `StateEntry` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/fsm_view.rs:50` | `FsmView` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/actor/function_ref.rs:51` | `FunctionRef` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/routing/router_config/group_router_config.rs:31` | `GroupRouterConfig` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/identify.rs:27` | `Identify` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message` |
| `crates/actor/kernel/src/kernel/actor/error/illegal_state_error.rs:34` | `IllegalStateError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/timer/influence_receive_timeout_timer_msg.rs:26` | `InfluenceReceiveTimeoutTimerMsg` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `timer_msg_header` |
| `crates/actor/kernel/src/kernel/actor/error/invalid_actor_name_error.rs:32` | `InvalidActorNameError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/error/invalid_message_error.rs:31` | `InvalidMessageError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/kill.rs:26` | `Kill` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/logging.rs:24` | `Mdc` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/logging_settings.rs:33` | `LoggingSettings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `log_level`, `setup` |
| `crates/actor/kernel/src/kernel/actor/receive_timeout/not_influence_receive_timeout.rs:27` | `NotInfluenceReceiveTimeout` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/timer/not_influence_receive_timeout_timer_msg.rs:27` | `NotInfluenceReceiveTimeoutTimerMsg` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `not_influence_receive_timeout` |
| `crates/actor/kernel/src/kernel/actor/poison_pill.rs:30` | `PoisonPill` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `dead_letter_suppression` |
| `crates/actor/kernel/src/kernel/routing/router_config/pool_kind.rs:28` | `PoolKind` | VO (no decision) | Keep in kernel | — | — | — | Config-kind enum without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/props.rs:37` | `ActorFactory`, `Props`, `EmptyActor` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/provider_selection.rs:53` | `ProviderSelection` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/receive.rs:30` | `Receive` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/receive_timeout.rs:27` | `ReceiveTimeout` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/receive_timeout/receive_timeout_setting.rs:31` | `ReceiveTimeoutSetting` | Kernel-side adaptor | Keep in kernel | — | — | — | Kernel-side conversion (`to_domain`, `from_domain`) wrapping existing domain `receive_timeout::ReceiveTimeoutSetting` as public type. Decisions live in domain under ReceiveTimeout target |
| `crates/actor/kernel/src/kernel/actor/receive_timeout/receive_timeout_state.rs:29` | `ReceiveTimeoutState` | Kernel-side adaptor | Keep in kernel | — | — | — | Kernel-side adaptor for existing domain `ReceiveTimeoutState`. Decisions live in domain |
| `crates/actor/kernel/src/kernel/actor/system_guardian/register_termination_hook.rs:23` | `RegisterTerminationHook` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/actor_selection/resolve_one_error.rs:38` | `ResolveOneError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/actor_selection/resolve_one_future.rs:40` | `ResolveOneFuture` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_identity`, `actor_ref`, `actor_selection`, `ask_error`, and others |
| `crates/actor/kernel/src/kernel/routing/router_config.rs:49` | `RouterConfig` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/scheduler.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Scheduler`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/scheduler_settings.rs:40` | `SchedulerSettings` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Has `check_max_delay` decision. Candidate if Decision B passes (proposed theorem: `max_delay_rejects_over_wheel_span`) |
| `crates/actor/kernel/src/kernel/actor/setup.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Setup`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/shared_trampoline.rs:36` | `SharedTrampoline`, `SharedState`, `SharedGuard` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/actor/error/stash_overflow_error.rs:35` | `StashOverflowError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/fsm/state_timeout.rs:24` | `StateTimeout` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/status.rs:35` | `Status`, `StatusRepr` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/actor/fsm/subscribe_transition_call_back.rs:25` | `SubscribeTransitionCallBack` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/actor/supervision.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/dead_letter/suppressed_dead_letter.rs:39` | `SuppressedDeadLetter` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/terminated.rs:35` | `Terminated` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/actor/system_guardian/termination_hook.rs:24` | `TerminationHook` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/system_guardian/termination_hook_done.rs:24` | `TerminationHookDone` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/test_support.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/timer/entry.rs:24` | `TimerEntry` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/timer/mode.rs:23` | `TimerMode` | VO (no decision) | Keep in kernel | — | — | — | Time enum without decision logic. Consuming logic is embedded in runtime timer (`timer_scheduler_impl.rs`). Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/timer/msg_header.rs:25` | `TimerMsgHeader` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `timer::owner_id` |
| `crates/actor/kernel/src/kernel/actor/timer/owner_id.rs:28` | `TimerOwnerId` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc) |
| `crates/actor/kernel/src/kernel/actor/timer/timer_scheduler.rs:29` | `TimerScheduler` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/timer/scheduler_impl.rs:38` | `NotInfluenceCheck`, `TimerSchedulerImpl` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/fsm/transition.rs:25` | `Transition` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/actor/unhandled_message.rs:29` | `UnhandledMessage` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/actor/fsm/unsubscribe_transition_call_back.rs:25` | `UnsubscribeTransitionCallBack` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/actor/error/unsupported_operation_error.rs:33` | `UnsupportedOperationError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/watch_notice.rs:34` | `WatchNotice` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |

### 8.3 `kernel/actor/actor_path` (2 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/actor_path/actor_path_impl.rs:43,368` | `PathNode`, `PathCode` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Core VO with actor path validation (such as `find_invalid_path_element_char_position`). Top-priority candidate if Decision B passes (proposed theorems: `valid_element_chars_accepted`, `invalid_char_position_is_first`) |
| `crates/actor/kernel/src/kernel/actor/actor_path/element_name.rs:30` | `ElementName`, `NameStart` | VO (migration target) | Migration target (#3844, with `ActorPath`) | — | — | — | Orders a path by its last element, as the key of the maps that find a child by name. The order of `NameStart` and the name is a decision |
| `crates/actor/kernel/src/kernel/actor/actor_path/root_actor_path.rs:34` | `RootActorPath` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |

### 8.4 `kernel/actor/actor_ref` (8 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs:61` | `ActorRefKind` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_ref/actor_uid.rs:26` | `ActorUid` | VO | Needs owner decision 6.2 (W2) | `fraktor_actor_domain::actor_ref::actor_uid` | fraktor-actor-kernel, tools/lean | ChildSelection (repoint extraction to `kernel-domain`): `get_eq`, `admits_eq`, `one_incarnation` | Whole move (crate-internal). ChildSelection extracts all 4 files as one target, so waits on 6.2 together with `SingleChild` |
| `crates/actor/kernel/src/kernel/actor/actor_ref/creator_key.rs:25` | `CreatorKey` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/actor/actor_ref/endpoint.rs:31` | `SystemRoute`, `RoutedBoundary`, `GatedBoundary`, `DeadLettersEndpoint`, `Endpoint`, `WeakEndpoint` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/actor_ref/parent_cell.rs:27` | `ParentCell` | VO | Needs owner decision 6.2 (W2) | `fraktor_actor_domain::actor_ref::parent_cell` | fraktor-actor-kernel, tools/lean | ChildSelection: `from_current_eq`, `sees_children_eq`, `from_current_sees` | Whole move (crate-internal). Waits on 6.2 together with `SingleChild` |
| `crates/actor/kernel/src/kernel/actor/actor_ref/single_child.rs:27` | `SingleChild` | Domain service candidate | Needs owner decision 6.2 (W2) | `fraktor_actor_domain::actor_ref::single_child` | fraktor-actor-kernel, tools/lean | ChildSelection: `pick_eq`, `pick_any_eq`, `pick_from_eq`, `other_uid_reaches_nobody`, `terminated_reaches_nobody` | `pick_from` spanning 4 inputs (Section 6.2) |
| `crates/actor/kernel/src/kernel/actor/actor_ref/uid_selector.rs:29` | `UidSelector` | VO | Needs owner decision 6.2 (W2) | `fraktor_actor_domain::actor_ref::uid_selector` | fraktor-actor-kernel, tools/lean | ChildSelection: `from_raw_eq`, `any_eq`, `hash_zero_is_any` | Whole move (crate-internal). Waits on 6.2 together with `SingleChild` |
| `crates/actor/kernel/src/kernel/actor/actor_ref/weak_actor_ref.rs:37` | `WeakActorRef` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `endpoint` |

### 8.5 `kernel/actor/actor_system` (46 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/actor_system/actor_name_arg.rs:32` | `ActorNameArg` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/actor_system/actor_name_arg_seal.rs:24` | `ActorNameArgSeal` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/actor_system/blocking/waits.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/dispatchers.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/selection.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system.rs:126` | `ActorSystem` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/actor_system/drive_control.rs:32` | `DriveControl`, `DriveTurn`, `DrivenSystem` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), Future/Waker, holds closures |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/log_configuration.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/actor_system_terminate_reason.rs:26` | `ActorSystemTerminateReason` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `reason` |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/cluster_downing_reason.rs:26` | `ClusterDowningReason` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `reason` |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/cluster_join_unsuccessful_reason.rs:26` | `ClusterJoinUnsuccessfulReason` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `reason` |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/settings/coordinated_shutdown_config.rs:57` | `CoordinatedShutdownConfig` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `cluster_downing_reason`, `cluster_join_unsuccessful_reason` |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_error.rs:33` | `CoordinatedShutdownError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_future.rs:36` | `RunOutcome`, `Slot`, `CoordinatedShutdownFuture` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), Future/Waker, trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_id.rs:49` | `CoordinatedShutdownId` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/settings/coordinated_shutdown_settings.rs:57` | `CoordinatedShutdownSettings`, `PhaseSort` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/settings/coordinated_shutdown_settings_error.rs:31` | `CoordinatedShutdownSettingsError` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `configuration_error` |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/coordinated_shutdown_value.rs:55` | `ShutdownLog`, `CoordinatedShutdown`, `Input`, `ActivePhase`, `DrivingGuard`, `StartedTask`, `TaskPanicked`, `Verdict`, `Driver`, `Shared`, `TaskWaker` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), Future/Waker, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/reason.rs:28` | `Reason` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_phase.rs:27` | `ShutdownPhase` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_phase_config.rs:30` | `ShutdownPhaseConfig` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/shutdown_reason_override.rs:28` | `ShutdownReasonOverride` | VO (no decision) | Keep in kernel | — | — | — | Plain config record without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/task/shutdown_task.rs:32` | `TaskFuture`, `TaskFactory`, `TaskState`, `ShutdownTask` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), Future/Waker, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/task/registry.rs:36` | `TaskRegistry`, `Registered` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/task/termination_watcher.rs:39` | `Waiting`, `Waiter`, `Watched`, `TerminationWatcher` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), Future/Waker, trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/coordinated_shutdown/unknown_reason.rs:26` | `UnknownReason` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `reason` |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/fatal_error_settings.rs:32` | `FatalErrorSettings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `setup` |
| `crates/actor/kernel/src/kernel/actor/actor_system/invalid_actor_system_name_error.rs:32` | `InvalidActorSystemNameError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/actor_system/actor_system_test/logger_start_tests.rs:43` | `StartingLogger` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/platform.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/actor/actor_system/actor_system_test/pre_restart_exception_tests.rs:52` | `RecordedError`, `RecordedErrors`, `RecordingSink`, `Guardian`, `Escalating`, `Failing`, `AllForOneGuardian`, `Leaf`, `RefusingHookParent`, `FailingPreRestartSibling` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/rejected_execution_error.rs:32` | `RejectedExecutionError` | Error value | Keep in kernel | — | — | — | Error value without decision logic |
| `crates/actor/kernel/src/kernel/actor/actor_system/configuration/settings.rs:50` | `Settings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_system_setup` |
| `crates/actor/kernel/src/kernel/actor/actor_system/blocking/signal_waker.rs:31` | `SignalWaker` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/actor_system_test/stage4b_tests.rs:56` | `Log`, `RecordedEvent`, `RecordedEvents`, `Worker`, `Parent`, `LateStarter`, `WaitsForItsChild`, `Leaf`, `KeepsItsChild`, `CreatesFromPreRestart`, `FailsPostRestart`, `RecordingSink` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/system_platform.rs:32` | `SystemPlatform` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/system_uid.rs:32` | `SystemUid` | Runtime mechanism | Keep in kernel | — | — | — | `draw` reads an RNG source (external environment). The value itself is an `i64` wrapper without decision logic |
| `crates/actor/kernel/src/kernel/actor/actor_system/termination/terminate_and_run.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/actor/actor_system/termination/termination_future.rs:44` | `TerminationSlot`, `TerminationFuture` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), Future/Waker |
| `crates/actor/kernel/src/kernel/actor/actor_system/blocking/termination_wait_error.rs:36` | `TerminationWaitError` | Error value | Keep in kernel | — | — | — | Error value without decision logic |
| `crates/actor/kernel/src/kernel/actor/actor_system/blocking/deadline.rs:42` | `WaitDeadline` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/actor_system/blocking/drivers.rs:50` | `WaitDrivers` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/actor/actor_system/weak_actor_system.rs:71` | `WeakActorSystem` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |

### 8.6 `kernel/actor/address` (5 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/address/actor_path_extractor.rs:31` | `ActorPathExtractor` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/address/address_from_uri_string.rs:24` | `AddressFromUriString` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/address/address_value.rs:34` | `Address` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Core VO defining ordering over protocol, system name, host, and port. Candidate if Decision B passes (proposed theorem: `ordering_is_lexicographic`) |
| `crates/actor/kernel/src/kernel/actor/address/relative_actor_path.rs:26` | `RelativeActorPath` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/address/uri_parts.rs:28` | `UriParts`, `RelativeUriParts` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Lexical URI checks (such as `is_host` and `parse_port`). Candidate if Decision B passes (proposed theorems: `parse_port_in_range`, `is_ipv4_iff_four_octets`) |

### 8.7 `kernel/actor/deploy` (12 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/deploy/custom_router_registry.rs:28` | `RouterFactory`, `CustomRouterRegistry` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/deploy/default_resizer.rs:40` | `DefaultResizer` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `mailbox_status`, `resizer`, `routee` |
| `crates/actor/kernel/src/kernel/actor/deploy/deploy_error.rs:31` | `DeployError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/deploy.rs:83` | `Deploy` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/actor/deploy/deployed_router.rs:35` | `DeployedRouter` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/deploy/deployer.rs:60` | `Deployer` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `custom_router_registry`, `default_resizer`, `deploy`, `deployed_router`, and others |
| `crates/actor/kernel/src/kernel/actor/deploy/deployment_section.rs:37` | `DeploymentSection` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/deploy/group_kind.rs:26` | `GroupKind` | VO (no decision) | Keep in kernel | — | — | — | Config-kind enum without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/deploy/number_of_instances.rs:30` | `NumberOfInstances` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/deploy/resizer_section.rs:23` | `ResizerSection` | VO (no decision) | Keep in kernel | — | — | — | Plain config record without decision logic. Decisions already live in domain `ResizerBounds`. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/deploy/router_selection.rs:63` | `RouterSelection` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/deploy/scope.rs:24` | `Scope` | VO | Migration target W5 | `fraktor_actor_domain::deploy::scope` | fraktor-actor-kernel, fraktor-actor, tools/syn-check | New Deploy: `with_fallback_local_keeps`, `no_scope_given_defers` | Core extraction (public type) |

### 8.8 `kernel/actor/dispatch_settings` (8 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/capacity_limit.rs:28` | `CapacityLimit` | VO | Migration target W5 | `fraktor_actor_domain::dispatch::capacity_limit` | fraktor-actor-kernel, fraktor-actor | New DispatchSettings: `from_count_zero_is_unlimited`, `bound_of_from_count_positive`, `allows_iff_below_bound`, `unlimited_allows_all` | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/dispatch_resolution_error.rs:29` | `DispatchResolutionError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings.rs:98` | `DispatchSettings` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `mailbox_kind`, `setup` |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/mailbox_definition.rs:30` | `MailboxDefinition` | VO (no decision) | Keep in kernel | — | — | — | Constructor only, no decision logic. Capacity decisions live in `CapacityLimit`. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/mailbox_kind.rs:31` | `MailboxKind` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/mailbox_requirement.rs:26` | `MailboxRequirement` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Has requirement-vs-capability matching logic. Candidate together with `MailboxSemantics` if Decision B passes |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/mailbox_semantics.rs:29` | `MailboxSemantics` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Has requirement-vs-capability matching logic. Candidate together with `MailboxRequirement` if Decision B passes |
| `crates/actor/kernel/src/kernel/actor/dispatch_settings/push_timeout.rs:34` | `PushTimeout` | VO | Migration target W1 | `fraktor_actor_domain::dispatch::push_timeout` | fraktor-actor-kernel, fraktor-actor, tools/lean | Add extraction to BoundedPushWait: `negative_nanos_is_infinite`, `zero_nanos_is_immediate`, `positive_nanos_is_finite`, `bounded_capacity_id_always_immediate`, `explicit_setting_wins`, `unset_falls_back_to_default` (reprove the 6 `from_signed_nanos` / `resolve` theorems on generated functions) | Core extraction (public type) |

### 8.9 `kernel/actor/extension` (6 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/extension/extension_entry.rs:31` | `ExtensionEntry` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/extension/extension_error.rs:30` | `ExtensionError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/extension/extension_id.rs:34` | `ExtensionId` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/extension/extension_startup.rs:27` | `RegisterStep`, `ExtensionStartup` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/extension.rs:65` | `Extension` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/extension/library_extension.rs:59` | `RegisterFn`, `LibraryExtension` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_system` |

### 8.10 `kernel/actor/logging` (26 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/logging/actor_log_class.rs:25` | `ActorLogClass` | Runtime mechanism | Keep in kernel | — | — | — | Names a Rust runtime type via `TypeId` and type name |
| `crates/actor/kernel/src/kernel/actor/logging/debug.rs:37` | `Debug` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `log_event` |
| `crates/actor/kernel/src/kernel/actor/logging/std_out/default_logger.rs:38` | `DefaultLogger` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/filter/default_logging_filter.rs:27` | `LevelSource`, `DefaultLoggingFilter` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/logging/error.rs:44` | `Error` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/event_origin.rs:30` | `EventOrigin` | VO candidate (port) | Needs owner decision D | — | — | — | Depends on `fraktor-actor-port` types. Domain cannot take crate dependencies |
| `crates/actor/kernel/src/kernel/actor/logging/event_sink.rs:34` | `EventSink` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/logging/info.rs:37` | `Info` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `log_event` |
| `crates/actor/kernel/src/kernel/actor/logging/initialize_logger.rs:28` | `InitializeLogger` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `event_stream_bus` |
| `crates/actor/kernel/src/kernel/actor/logging/log_class.rs:28` | `LogClass` | VO (no decision) | Keep in kernel | — | — | — | Integer wrapper without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/actor/logging/log_event.rs:32` | `LogEvent` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/logging/log_level.rs:29` | `LogLevel` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `debug`, `error`, `info`. Ordering is pure, but `event_class` names log types via `TypeId` |
| `crates/actor/kernel/src/kernel/actor/logging/log_marker.rs:50` | `LogMarker` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/actor/logging/marker/log_marker_adapter.rs:38` | `LogMarkerAdapter` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `default_logging_filter`, `error`, `event_stream`, `info`, and others |
| `crates/actor/kernel/src/kernel/actor/logging/log_publisher.rs:64` | `LogPublisher` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/logger_initialization_error.rs:31` | `LoggerInitializationError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/logging/logger_initialized.rs:25` | `LoggerInitialized` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/logging/logger_spec.rs:33` | `LoggerSpec` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor`, `default_logger`, `props` |
| `crates/actor/kernel/src/kernel/actor/logging/loggers_setup.rs:41` | `LoggersSetup` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `logger_spec`, `setup` |
| `crates/actor/kernel/src/kernel/actor/logging/filter/logging_filter.rs:34` | `LoggingFilter` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/logging/filter/logging_filter_setup.rs:27` | `Factory`, `LoggingFilterSetup` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/logging/logging_receive.rs:48` | `LoggingReceive` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/mdc_value.rs:26` | `Value`, `Comparison`, `MdcValue` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/std_out/standard_out_logger.rs:43` | `StandardOutLogger` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/logging/std_out/std_out_logger.rs:45` | `StdOutLogger` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/logging/warning.rs:40` | `Warning` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `failure_cause`, `log_event`, `log_level` |

### 8.11 `kernel/actor/scheduler` (16 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/scheduler/already_cancelled.rs:26` | `AlreadyCancelled` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `cancellable` |
| `crates/actor/kernel/src/kernel/actor/scheduler/atomic_cancellable.rs:29` | `SlotState`, `AtomicCancellable` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/scheduler/cancellable.rs:24` | `Cancellable` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/scheduler/fn_scheduler_task.rs:25` | `FnSchedulerTask` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/scheduler/inline_task_executor.rs:26` | `InlineTaskExecutor` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:48` | `ClockCorrection`, `InstalledClock`, `ClockBase`, `SchedulerClock`, `TimerTaskLog`, `SchedulerInner`, `FixedDelayTask`, `FixedRateTask`, `LightArrayRevolverScheduler` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/scheduler/not_cancellable.rs:27` | `NotCancellable` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `cancellable` |
| `crates/actor/kernel/src/kernel/actor/scheduler/repeat_control.rs:25` | `RepeatControl` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/actor/scheduler/repeating_message_task.rs:26` | `RepeatingMessageTask` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message`, `scheduler_task` |
| `crates/actor/kernel/src/kernel/actor/scheduler/round_up.rs:1` | Functions only | Domain service candidate | Needs owner decision E | `fraktor_actor_domain::scheduler::tick_duration` (if wrapped as VO) | fraktor-actor-kernel | RoundUp (repoint extraction to `kernel-domain`): `round_up_spec`, `ceil_bounds` | Free functions belonging to no type (Section 6.1) |
| `crates/actor/kernel/src/kernel/actor/scheduler/schedule_error.rs:28` | `ScheduleError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/actor/scheduler/scheduler_task.rs:27` | `SchedulerTask` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/scheduler.rs:74` | `Scheduler` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/scheduler/task_executor.rs:25` | `TaskExecutor` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/actor/scheduler/task_holder.rs:41` | `TaskHolder` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/scheduler/wheel_state.rs:33` | `WheelState` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |

### 8.12 `kernel/actor/setup` (3 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/setup/actor_system_setup.rs:37` | `ActorSystemSetup` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/setup/bootstrap_setup.rs:41` | `BootstrapSetup` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/setup.rs:46` | `Setup` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |

### 8.13 `kernel/actor/supervision` (13 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/supervision/actor_error.rs:29` | `ErrorVTable`, `MessageError`, `PanicPayloadHolder`, `BoxedActorError`, `ActorError` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/supervision/cause_read_busy.rs:33` | `CauseReadBusy` | Runtime mechanism | Keep in kernel | — | — | — | Error marker for active borrow. Belongs to runtime borrow tracking |
| `crates/actor/kernel/src/kernel/actor/supervision/describing_catcher.rs:35` | `DescribingCatcher` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/supervision/directive.rs:32` | `Directive` | VO | Migration target W3 | `fraktor_actor_domain::supervision::directive` | fraktor-actor-kernel, fraktor-actor, fraktor-actor-typed-kernel, fraktor-testkit, tools/no-std-reentry-verify | No decision logic. Used as result value by `FailureKind` theorems (no standalone theorems) | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/actor/supervision/error_cause.rs:33` | `Payload`, `ErrorCause`, `CauseLoan` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/actor/supervision/failure_cause.rs:62` | `FailureCause`, `CauseLink` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/actor/supervision/failure_descriptions.rs:44` | `FailureDescriptions` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/supervision/failure_kind.rs:27` | `FailureKind` | VO | Migration target W3 | `fraktor_actor_domain::supervision::failure_kind` | fraktor-actor-kernel, fraktor-actor | New DefaultDecider: `default_directive_message_handling_restarts`, `default_directive_stops_lifecycle_failures`, `default_directive_non_exception_escalates`, `exception_directive_restarts_every_exception` (move decisions from `supervisor_strategy.rs:61`, `:69` onto `FailureKind` methods) | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/actor/supervision/guardian_supervisor_strategy.rs:32` | `GuardianSupervisorStrategy` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/actor/supervision/hook_outcome.rs:37` | `HookOutcome` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/actor/supervision/restart_limit.rs:33` | `RestartLimit` | Kernel-side adaptor | Keep in kernel | — | — | — | Wraps existing domain `RetryLimit` as public type. Decisions live in domain (RestartHistory) |
| `crates/actor/kernel/src/kernel/actor/supervision/restart_window.rs:30` | `RestartWindow` | VO | Migration target W3 | `fraktor_actor_domain::supervision::restart_window` | fraktor-actor-kernel, fraktor-actor, fraktor-testkit | Add to RestartHistory: `window_truncated_to_millis`, `window_capped_at_i32_max_millis`, `unbounded_has_no_window` | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/actor/supervision/supervisor_strategy.rs:45` | `Decider`, `ChildTerminated`, `SupervisorStrategy`, `Policy` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures. However, `restart_on_exception` (`:61`) and `default_directive` (`:69`) are pure decisions moving in W3 as methods on `FailureKind` |

### 8.14 `kernel/actor/test_support` (7 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/actor/test_support/actor_control.rs:27` | `ActorControl` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/actor_handle.rs:34` | `ActorHandleState`, `ActorHandle` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/dead_letter_kind.rs:32` | `DeadLetterKind` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/fsm_control.rs:43` | `FsmControl`, `FsmSyncProbe`, `SyncSetStateReply`, `SyncSetState` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/fsm_data_slot.rs:36` | `FsmDataSlot` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/fsm_handle.rs:52` | `FsmDataCloner`, `FsmSnapshot`, `FsmShared`, `FsmHandle` | Test support | Keep in kernel | — | — | — | Test harness |
| `crates/actor/kernel/src/kernel/actor/test_support/fsm_timer_kind.rs:25` | `FsmTimerKind` | Test support | Keep in kernel | — | — | — | Test harness |

### 8.15 `kernel/bytes` (13 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/bytes/byte_iterator.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `ByteIterator`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/bytes/byte_iterator/byte_iterator_input_stream.rs:29` | `ByteIteratorInputStream` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `byte_iterator` |
| `crates/actor/kernel/src/kernel/bytes/byte_iterator.rs:44` | `ByteIterator` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/bytes/byte_iterator/byte_order.rs:25` | `ByteOrder` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/bytes/byte_string.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `ByteString`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/bytes/byte_string/byte_string_builder.rs:37` | `ByteStringBuilder` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/bytes/byte_string/byte_string_builder_output_stream.rs:26` | `ByteStringBuilderOutputStream` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `byte_string_builder` |
| `crates/actor/kernel/src/kernel/bytes/byte_string/byte_string_input_stream.rs:42` | `ByteStringInputStream` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `byte_iterator` |
| `crates/actor/kernel/src/kernel/bytes/byte_string/byte_string_search.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/bytes/byte_string.rs:59` | `ByteChunk`, `Backing`, `ByteString` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/bytes/byte_string/end_of_stream_error.rs:27` | `EndOfStreamError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/bytes/byte_string/index_out_of_bounds_error.rs:29` | `IndexOutOfBoundsError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/bytes/byte_string/mark_not_supported_error.rs:28` | `MarkNotSupportedError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |

### 8.16 `kernel/collections` (42 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `BoundedBlockingQueue`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue/backing_queue.rs:28` | `BackingQueue` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue.rs:72` | `BoundedBlockingQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue/drain_target.rs:24` | `DrainTarget` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue/priority_backing_queue.rs:33` | `PriorityBackingQueue`, `Ranked` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue/bounded_blocking_queue_iterator.rs:26` | `BoundedBlockingQueueIterator` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `backing_queue`, `bounded_blocking_queue`, `tagged` |
| `crates/actor/kernel/src/kernel/collections/bounded_blocking_queue/tagged.rs:39` | `Tagged` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/collections/double_linked_list.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/double_linked_list/double_linked_list_value.rs:73` | `DoubleLinkedList`, `SlotIndex`, `Slot`, `Node`, `NodeArena` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/collections/double_linked_list/node_id.rs:30` | `NodeId` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_list.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/frequency_list/frequency_list_value.rs:71` | `FrequencyList`, `BucketId`, `BucketSlot`, `Bucket`, `Node`, `Accesses`, `Age`, `Priority`, `OverallRecency`, `Stamped`, `FrequencyBuckets` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `FrequencySketch`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/bits.rs:42` | `Bits` | Generic utility | Needs owner decision C | — | — | FraktorBits (existing, extracted from kernel) | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/counter_bits.rs:36` | `CounterBits` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/counter_matrix.rs:47` | `CounterMatrix` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/fast_frequency_sketch.rs:65` | `FastFrequencySketch` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `frequency_sketch_hasher` |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/fast_frequency_sketch_settings.rs:40` | `FastFrequencySketchSettings` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/frequency_sketch_hasher.rs:136` | `FrequencySketchHasher` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/frequency_sketch_settings.rs:40` | `FrequencySketchSettings` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch.rs:96` | `FrequencySketch` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `frequency_sketch_hasher` |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/hasher_seal.rs:42` | `HasherSeal` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/murmur3.rs:45` | `Murmur3` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/reset_size.rs:36` | `ResetSize` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/sketch_depth.rs:36` | `SketchDepth` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/sketch_width.rs:38` | `SketchWidth` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/string_hash_code.rs:46` | `StringHashCode` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `frequency_sketch_hasher`, `hasher_seal` |
| `crates/actor/kernel/src/kernel/collections/frequency_sketch/string_hasher.rs:57` | `StringHasher` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `frequency_sketch_hasher`, `hasher_seal` |
| `crates/actor/kernel/src/kernel/collections/immutable_int_map.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/immutable_int_map/immutable_int_map_value.rs:38` | `ImmutableIntMap` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/collections/index.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Index`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/index.rs:64` | `Index`, `Table`, `Comparator`, `ConcurrentMultiMap` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/collections/message_buffer.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `MessageBuffer`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/message_buffer/message_buffer_map.rs:34` | `MessageBufferMap` | Runtime mechanism | Keep in kernel | — | — | — | Holds closures |
| `crates/actor/kernel/src/kernel/collections/message_buffer.rs:39` | `MessageBuffer` | Runtime mechanism | Keep in kernel | — | — | — | Holds closures |
| `crates/actor/kernel/src/kernel/collections/recency_list.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/recency_list/recency_list_value.rs:47` | `RecencyList`, `Entry` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/collections/segmented_recency_list.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/segmented_recency_list/segmented_recency_list_value.rs:51` | `SegmentedRecencyList`, `Node`, `SegmentLimits`, `OverallRecency`, `Stamped` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/collections/wildcard_index.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `WildcardIndex`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/collections/wildcard_index/wildcard_index_error.rs:30` | `WildcardIndexError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/collections/wildcard_index.rs:62` | `WildcardIndex`, `WildcardTree` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |

### 8.17 `kernel/dispatch` (45 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/dispatch/acquire_cell.rs:23` | `AcquireCell` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/dispatch/blocking_bounded_queue.rs:42` | `RoomSignal`, `Held`, `BlockingBoundedQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/dispatch/message_queue/bounded_control_aware_queue.rs:44` | `BoundedControlAwareQueue`, `Queues` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/message_queue/bounded_priority_queue.rs:51` | `BoundedPriorityQueue`, `PrioritizedEnvelope` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/message_queue/bounded_queue.rs:35` | `BoundedQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects |
| `crates/actor/kernel/src/kernel/dispatch/calling_thread_lock.rs:28` | `CallingThreadLock` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/dispatch/calling_thread_runner.rs:26` | `CallingThreadRunner` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/cause_origin.rs:26` | `CauseOrigin` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/dispatch/classified_envelope.rs:30` | `ClassifiedEnvelope` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `envelope` |
| `crates/actor/kernel/src/kernel/dispatch/close_drain.rs:27` | `CloseDrain` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `system_message` |
| `crates/actor/kernel/src/kernel/dispatch/control_aware_queue.rs:41` | `ControlAwareQueue`, `Queues` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/control_message.rs:30` | `ControlMessage` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/dispatch/dispatch_failure_reporting.rs:60` | `DispatchFailureReporting`, `Publishing` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/dispatch/dispatcher_config.rs:29` | `DispatcherConfig` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/dispatch/dispatcher_executor_registration.rs:34` | `DispatcherExecutorRegistration` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/dispatch/dispatcher_kind.rs:24` | `DispatcherKind` | VO (no decision) | Keep in kernel | — | — | — | Kind enum without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/dispatch/dispatcher_pool.rs:41` | `ReportDone`, `ParkOnUnwind`, `Slots`, `Ticket`, `DispatcherPool` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/dispatcher_prerequisites.rs:42` | `DispatcherPrerequisites` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/dispatch/dispatchers.rs:50` | `Dispatchers` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/dispatch/pool/execution_context_executor.rs:52` | `ExecutionContextExecutor`, `Handing`, `ListedGuard` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/initialization_wrapper.rs:27` | `InitializationWrapper` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/dispatch/logger_queue.rs:38` | `LoggerQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects |
| `crates/actor/kernel/src/kernel/dispatch/mailbox.rs:47` | `CellSlot`, `Offer`, `MailboxGate`, `Mailbox`, `SystemBatchGuard`, `ProcessingGuard`, `WatchingEntry` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/mailbox/cell.rs:36` | `MailboxCell` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/dispatch/mailbox/run.rs:42` | `MailboxRun`, `RunGuard` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/dispatch/mailbox/status.rs:46` | `MailboxStatus` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/dispatch/manual_executor.rs:51` | `ManualExecutor`, `ManualQueue`, `ReadyTask`, `UserTurn` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/manual_task.rs:30` | `ManualTask` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/dispatch/message_dispatcher.rs:32` | `MessageDispatcher` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/dispatch/message_priority.rs:27` | `MessagePriority` | VO (no decision) | Keep in kernel | — | — | — | Integer wrapper delegating ordering to `i32`, without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/dispatch/message_queue.rs:55` | `MessageQueue` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/dispatch/message_queue_factory.rs:31` | `MessageQueueFactory` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/dispatch/next.rs:22` | `Next` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/dispatch/priority_queue.rs:44` | `PriorityQueue`, `Heap`, `Entry` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/dispatch/push_wait_decision.rs:31` | `PushWaitDecision` | Domain service candidate | Needs owner decision 6.2 (W1b) | `fraktor_actor_domain::dispatch::push_wait_decision` | fraktor-actor-kernel, tools/lean | BoundedPushWait (switch to extraction after approval): `zero_capacity_always_gives_up`, `room_precedes_timeout`, `immediate_never_sleeps`, `infinite_never_gives_up_when_host_can_wait`, `non_waiting_host_always_gives_up_when_full`, `finite_expired_gives_up_when_full`, `finite_sleep_clamped_by_remaining_and_cap` | `decide` spanning 6 inputs (Section 6.2) |
| `crates/actor/kernel/src/kernel/dispatch/reservation_tracker.rs:41` | `ReservationTracker` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics |
| `crates/actor/kernel/src/kernel/dispatch/run_limits.rs:33` | `RunLimits` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/dispatch/run_outcome.rs:22` | `RunOutcome` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `mailbox_run` |
| `crates/actor/kernel/src/kernel/dispatch/run_report.rs:22` | `RunReport` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `run_outcome` |
| `crates/actor/kernel/src/kernel/dispatch/system_batch.rs:26` | `SystemBatch` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `system_message` |
| `crates/actor/kernel/src/kernel/dispatch/system_message.rs:39` | `Failure`, `RestartCause`, `CauseMessage`, `ActorInitializationException`, `SystemMessage` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/dispatch/throughput.rs:26` | `Throughput` | VO | Migration target W5 | `fraktor_actor_domain::dispatch::throughput` | fraktor-actor-kernel, fraktor-actor, fraktor-testkit, tools/kernel-loom-tests | New DispatchSettings: `new_zero_is_one`, `new_positive_keeps_messages`, `messages_is_positive` | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/dispatch/throughput_deadline.rs:28` | `ThroughputDeadline` | VO | Migration target W5 | `fraktor_actor_domain::dispatch::throughput_deadline` | fraktor-actor-kernel | New DispatchSettings: `new_rejects_below_one_milli`, `new_accepts_from_one_milli`, `from_saturates` | Core extraction (public type) |
| `crates/actor/kernel/src/kernel/dispatch/unbounded_queue.rs:31` | `UnboundedQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects |
| `crates/actor/kernel/src/kernel/dispatch/unstarted_queue.rs:42` | `UnstartedQueue` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |

### 8.18 `kernel/event` (7 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/event/actor_event_bus.rs:85` | `ActorEventBus`, `DebugEvents` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/event/actor_event_bus_mappings.rs:43` | `Mappings`, `SharedMappings` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/event/dead_letter_listener.rs:65` | `DeadLetterListener` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/event/event_class.rs:36` | `EventClass` | Runtime mechanism | Keep in kernel | — | — | — | Names a Rust runtime type via `core::any::TypeId`. Cannot be translated to Lean and is not a domain value |
| `crates/actor/kernel/src/kernel/event/event_stream.rs:92` | `UnsubscriberNotice`, `EventStream`, `StreamSetup` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/event/event_stream_bus.rs:54` | `EventStreamBus`, `EventStreamBusWeak`, `InheritedBranches`, `ChannelEntry`, `BusState` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/event/lookup_event_bus.rs:23` | `Deliver`, `LookupEventBus` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/event/scanning_event_bus.rs:23` | `Matches`, `Deliver`, `ScanningEventBus` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |

### 8.19 `kernel/executor` (31 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/executor/actor_cell.rs:46` | `DeferredReply`, `CellLocalState`, `WatchKey`, `TerminatedNotice`, `DeathWatch`, `ActorCell` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects |
| `crates/actor/kernel/src/kernel/executor/cell/all_for_one_children.rs:33` | `AllForOneChildren` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `system_message` |
| `crates/actor/kernel/src/kernel/executor/cell/child_table.rs:36` | `ChildRecord`, `ChildTable` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `supervisor_strategy` |
| `crates/actor/kernel/src/kernel/executor/arrival_notice.rs:32` | `ArrivalNotice` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/executor/boundary_gate.rs:41` | `BoundaryGate` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/executor/child_names.rs:35` | `ChildNames` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today. Entity candidate holding sequential anonymous child names. Candidate if Decision B passes (proposed theorem: `next_name_strictly_increases`) |
| `crates/actor/kernel/src/kernel/executor/timing/clock_generation.rs:19` | `ClockGeneration` | VO (no decision) | Keep in kernel | — | — | — | Only increments a generation counter without comparison logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/executor/dispatcher_execution_context.rs:50` | `BoundaryExecutorState`, `ResolvedExecutor`, `LookupState`, `DispatcherExecutionContext` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/dispatcher_mailbox.rs:58` | `SelectedMailbox`, `DispatcherLookup`, `BuiltMailbox`, `DefaultExecutorFallback`, `MadePool`, `PoolPlace` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/dispatcher_task_executor.rs:44` | `DispatcherTaskExecutor` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/end_stage.rs:21` | `SystemDown`, `EndStage` | VO | Migration target W4 | `fraktor_actor_domain::executor::end_stage` | fraktor-actor-kernel | New SystemLifecycle: `end_stage_reaches_finish` (under either order, at most 6 `next` calls from `first` reach `Finish`, then `None`), `user_first_runs_hooks_before_system_branch`, `system_first_never_runs_hooks` | Whole move (crate-internal) |
| `crates/actor/kernel/src/kernel/executor/executor_id.rs:28` | `ExecutorId` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/executor/executor_value.rs`, `ActorKey` | `ActorKey`, `ActorEntry`, `WaitReason`, `ParentEntry`, `DecisionInputs`, `AllForOne`, `Decision`, `GuardianReceipt`, `FailurePayload`, `HookFailure`, `DeciderFailure`, `LocalDirective`, `TerminationFunction`, `TerminationCallback`, `SystemTerminationCallback`, `SystemTerminationCallbacks`, `StopChild`, `DeadLetterListenerActor`, `NonCellWatch`, `UnsubscriberFollowUp`, `DebugRecipients`, `DebugLane`, `UnsubscriberDeaths`, `PendingUnsubscriberDebug`, `PublicationGuard`, `CtdLockGuard`, `SyncFrameEntry`, `ExecutorState`, `ExecutorTimer`, `SharedTables`, `Executor`, `TerminationCallbackDriver`, `ForgetFailureOnUnwind`, `TerminationCallbackFailureOnUnwind`, `TerminationCallbackLoan`, `DeathReleaseGuard`, `InRunGuard`, `FrameGuard`, `SyncFrameGuard`, `CompleteOnUnwind`, `FatalOnUnwind`, `FinishOnDrop` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/failed_message.rs:30` | `FailedMessage` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/executor/function_boundary.rs:33` | `Handler`, `FunctionBoundary` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/gated_executor.rs:78` | `GatedExecutor`, `CallingThreadContextGuard`, `CallingThreadRun`, `CallingThreadWaiter`, `Retake`, `ReuseRecord`, `WaitingPermit`, `WaitingState`, `Waiter`, `Permit`, `HolderRecord` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/executor/internal_task_executor.rs:47` | `ExecuteGuard`, `InternalTaskState`, `InFlightGuard`, `DeferredCompletionGuard`, `InternalTaskExecutor` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/live_actors.rs:47` | `ChildKind`, `Registration`, `TreeNode`, `ActorTreeState`, `ActorTree` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects |
| `crates/actor/kernel/src/kernel/executor/noop_boundary.rs:29` | `NoOpBoundary` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `shard_boundary` |
| `crates/actor/kernel/src/kernel/executor/timing/receive_timeout.rs:40` | `ReceiveTimeoutIndex`, `ReceiveTimeoutIndexed` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/timing/reply_address.rs:45` | `ScatterGatherTimeout` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/executor/routing.rs:53` | `RouterHeadMode`, `PoolRoutees`, `PoolPlan`, `PreparedRoutee`, `RouterHeadActor` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/executor/scatter_gather_timeout_key.rs:19` | `ScatterGatherTimeoutKey` | VO (no decision) | Keep in kernel | — | — | — | Sequence-number wrapper without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/executor/shard_boundary.rs:35` | `ShardBoundary` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/executor/spawn.rs:63` | `SpawnOrigin` | VO (no decision) | Keep in kernel | — | — | — | Whether the actor waits for its parent's `Supervise`, read only by the runtime mechanism that creates it |
| `crates/actor/kernel/src/kernel/executor/cell/supervision_sends.rs:31` | `SupervisionSends` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `system_message` |
| `crates/actor/kernel/src/kernel/executor/timing/system_bound_deadline.rs:26` | `SystemBoundDeadline` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/executor/guardian/system_lifecycle.rs:23` | `Guardian`, `SystemGuardianPhase`, `EndProgress`, `TerminationOrder`, `SystemLifecycle` | Entity | Migration target W4 | `fraktor_actor_domain::executor::system_lifecycle` | fraktor-actor-kernel | New SystemLifecycle: `mark_told_returns_previous`, `begin_stopping_user_guardian_once`, `begin_stopping_system_guardian_once_and_marks_down`, `take_deferred_completion_once`, `claim_boundary_close_once`, `clear_reservation_clears_end_request` | Whole move (crate-internal) |
| `crates/actor/kernel/src/kernel/executor/guardian/temp_actor_registration.rs:37` | `TempActorRegistration` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/executor/guardian/user_guardian_sender_generation.rs:19` | `UserGuardianSenderGeneration` | VO | Migration target W4 | `fraktor_actor_domain::executor::user_guardian_sender_generation` | fraktor-actor-kernel | New SystemLifecycle: `advanced_generation_does_not_match` (for generations below `u64::MAX`) | Whole move (crate-internal) |
| `crates/actor/kernel/src/kernel/executor/guardian/user_guardian_watch_delivery.rs:20` | `UserGuardianWatchDelivery` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `terminated` |

### 8.20 `kernel/io` (23 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/io/dns.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/io/dns/cache_policy.rs:26` | `CachePolicy` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings.rs:45` | `DnsSettings` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings_config.rs:49` | `DnsSettingsConfig` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings_error.rs:43` | `DnsSettingsError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings_values.rs:52` | `DnsSettingsValues` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/domain_name.rs:47` | `DomainName` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/io/dns/message.rs:37` | `Message` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/io/dns/message_flags.rs:36` | `MessageFlags` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/nameservers_setting.rs:44` | `NameserversSetting` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/ndots_setting.rs:41` | `NdotsSetting` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/non_positive_ttl_error.rs:27` | `NonPositiveTtlError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/question.rs:31` | `Question` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/io/dns/record_class.rs:33` | `RecordClass` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/record_class_code.rs:32` | `RecordClassCode` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/record_type.rs:35` | `RecordType` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/record_type_code.rs:32` | `RecordTypeCode` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/resource_record.rs:41` | `ResourceRecord` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/io/dns/search_domains_setting.rs:29` | `SearchDomainsSetting` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/io/dns/ttl.rs:34` | `Ttl` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/ttl_setting.rs:28` | `TtlSetting` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/wire_format_error.rs:29` | `WireFormatError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/io/dns/wire_reader.rs:35` | `WireReader` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |

### 8.21 `kernel/message` (2 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/message/envelope.rs:31` | `Envelope` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/message.rs:53` | `Payload`, `PlainPayload`, `DisplayPayload`, `DisplayAdapter`, `Message` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |

### 8.22 `kernel/pattern` (18 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/pattern/after.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |
| `crates/actor/kernel/src/kernel/pattern/ask_error.rs:11` | `AskError` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/pattern/ask_future.rs:46` | `AskFuture` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/pattern/ask_protocol.rs:59` | `TimerJob`, `TimerCancel`, `TimerDecision`, `AskTimer`, `AskFailure`, `AskSlot`, `AskReply`, `CompletedAsk`, `AskState`, `AskDeadline`, `AskOutcome`, `PipedRecipient`, `Piped`, `AskSink`, `AskDeadlineWithSystem`, `ReplyHold`, `ArmedDeadline`, `AskSettle`, `AskHandle` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), Future/Waker, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/pattern/error_message.rs:25` | `ErrorMessage` | VO candidate (alloc) | Needs owner decision B | — | — | — | Depends on alloc (such as `String` and `Vec`). Domain does not use alloc today |
| `crates/actor/kernel/src/kernel/pattern/graceful_stop.rs:1` | Functions only | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `ask_protocol`, `message`, `poison_pill`, and others |
| `crates/actor/kernel/src/kernel/pattern/graceful_stop_future.rs:35` | `GracefulStopFuture` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `ask_error`, `ask_protocol`, `message`, and others |
| `crates/actor/kernel/src/kernel/pattern/non_positive_ask_timeout_error.rs:31` | `NonPositiveAskTimeoutError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |
| `crates/actor/kernel/src/kernel/pattern/pipe.rs:1` | Functions only | Runtime mechanism | Keep in kernel | — | — | — | Future/Waker |
| `crates/actor/kernel/src/kernel/pattern/temporary_reply/reply_outcome.rs:22` | `ReplyOutcome` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `ask_timeout_error`, `message` |
| `crates/actor/kernel/src/kernel/pattern/temporary_reply/reply_sink.rs:20` | `ReplySink` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/pattern/retry.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/pattern/status_ask_error.rs:11` | `StatusAskError` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/pattern/status_ask_future.rs:15` | `StatusAskFuture` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `ask_future`, `message`, `status_ask_error`, and others |
| `crates/actor/kernel/src/kernel/pattern/status_reply.rs:47` | `StatusReply` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), Future/Waker |
| `crates/actor/kernel/src/kernel/pattern/status_reply_ack.rs:25` | `StatusReplyAck` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/pattern/temporary_reply.rs:34` | `ReplyWatchers`, `TemporaryReply` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/pattern/timeout.rs:1` | — | Wiring | Keep in kernel | — | — | — | Contains no items |

### 8.23 `kernel/routing` (30 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/routing/management/add_routee.rs:27` | `AddRoutee` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `routee` |
| `crates/actor/kernel/src/kernel/routing/management/adjust_pool_size.rs:26` | `AdjustPoolSize` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/routing/ask_timeout_error.rs:30` | `AskTimeoutError` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/routing/listeners.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/routing/listeners/subscribe.rs:26` | `Subscribe` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/routing/listeners/subscribers.rs:46` | `Subscribers` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_context`, `actor_ref`, `message`, `subscribe`, and others |
| `crates/actor/kernel/src/kernel/routing/listeners/unsubscribe.rs:26` | `Unsubscribe` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref` |
| `crates/actor/kernel/src/kernel/routing/listeners/with_subscribers.rs:28` | `WithSubscribers` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, holds closures |
| `crates/actor/kernel/src/kernel/routing/broadcast.rs:28` | `Broadcast` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message` |
| `crates/actor/kernel/src/kernel/routing/broadcast_routing_logic.rs:27` | `BroadcastRoutingLogic` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message`, `routee`, `routing_logic` |
| `crates/actor/kernel/src/kernel/routing/custom_routee.rs:32` | `CustomRoutee` | Runtime mechanism | Keep in kernel | — | — | — | Trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/routing/management/get_routees.rs:27` | `GetRoutees` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/routing/routed_endpoint/held_messages.rs:29` | `HeldMessages` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `actor_ref`, `message` |
| `crates/actor/kernel/src/kernel/routing/random_routing_logic.rs:35` | `RandomRoutingLogic` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/routing/management/remove_routee.rs:29` | `RemoveRoutee` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `routee` |
| `crates/actor/kernel/src/kernel/routing/routed_endpoint/resizable_pool.rs:31` | `ResizablePool`, `EndResize` | Runtime mechanism | Keep in kernel | — | — | — | Atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/routing/routed_endpoint/resize.rs:24` | `Resize` | Control message / marker | Keep in kernel | — | — | — | No invariants or decision logic (do not write vacuous theorems under #2164) |
| `crates/actor/kernel/src/kernel/routing/resizer.rs:30` | `Resizer` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/routing/round_robin_routing_logic.rs:31` | `RoundRobinRoutingLogic` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/routing/routed_endpoint.rs:58` | `RoutedEndpoint` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/routing/routee.rs:33` | `Routee` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/routing/management/routees.rs:28` | `Routees` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `routee` |
| `crates/actor/kernel/src/kernel/routing/router.rs:35` | `Router` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/routing/routing_logic.rs:25` | `RoutingLogic` | Runtime mechanism | Keep in kernel | — | — | — | Trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/routing/scatter_gather/scatter_gather_first_completed_routing_logic.rs:33` | `ScatterGatherFirstCompletedRoutingLogic` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/routing/scatter_gather/reply.rs:33` | `GatherSink`, `PendingReply`, `ScatterGatherReply` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, shared ownership (Arc/Weak), trait objects, holds closures |
| `crates/actor/kernel/src/kernel/routing/scatter_gather/request.rs:24` | `Phase`, `ScatterGatherRequest` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/routing/scatter_gather/routees.rs:35` | `ScatterGatherRoutees` | Runtime mechanism | Keep in kernel | — | — | — | Shared ownership (Arc/Weak) |
| `crates/actor/kernel/src/kernel/routing/smallest_mailbox_routing_logic.rs:38` | `SmallestMailboxRoutingLogic` | Runtime-dependent | Keep in kernel | — | — | — | Depends on runtime mechanism types: `message`, `random_routing_logic`, `routee`, `routing_logic` |
| `crates/actor/kernel/src/kernel/routing/timeout_error.rs:22` | `TimeoutError` | Error value | Keep in kernel | — | — | — | Error value without decision logic (depends on alloc) |

### 8.24 `kernel/sync` (9 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/sync/lock_cell.rs:35` | `LockStorage`, `LockCell`, `StaticLockCell` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, trait objects, holds closures, trait definition (extension point / port) |
| `crates/actor/kernel/src/kernel/sync/owner_record.rs:34` | `OwnerRecord`, `OwnerMark` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/sync/reentrant_cell.rs:45` | `LeaveSignal`, `ReentrantCell`, `Holder`, `Place`, `Entered`, `Suspended`, `Borrowed` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics, shared ownership (Arc/Weak), trait objects |
| `crates/actor/kernel/src/kernel/sync/set_once.rs:38` | `SetOnce` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics |
| `crates/actor/kernel/src/kernel/sync/spin_lock_factory.rs:36` | `SpinLockFactory`, `SpinRawLock` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, trait objects, holds closures |
| `crates/actor/kernel/src/kernel/sync/switch.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Switch`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/sync/switch/locked_switch.rs:35` | `LockedSwitch` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init |
| `crates/actor/kernel/src/kernel/sync/switch/revert_guard.rs:31` | `RevertGuard` | Runtime mechanism | Keep in kernel | — | — | — | Atomics |
| `crates/actor/kernel/src/kernel/sync/switch.rs:54` | `Switch` | Runtime mechanism | Keep in kernel | — | — | — | Interior mutability / locks / once-init, atomics |

### 8.25 `kernel/text` (12 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/text/glob.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/text/glob/glob_pattern.rs:45` | `GlobPattern` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/text/helpers.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/text/helpers/current_time_millis_to_utc_string.rs:1` | Functions only | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/text/helpers/timestamp.rs:1` | Functions only | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on port (Decision D) |
| `crates/actor/kernel/src/kernel/text/version.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Version`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/text/version/fraktor_version.rs:30` | `FraktorVersion` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/text/version/pre_release_kind.rs:26` | `PreReleaseKind` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/text/version/release_version.rs:29` | `ReleaseVersion` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/text/version/unsupported_fraktor_version.rs:34` | `UnsupportedFraktorVersion` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/text/version/version_parse_error.rs:32` | `VersionParseError` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`) |
| `crates/actor/kernel/src/kernel/text/version.rs:52` | `Version` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |

### 8.26 `kernel/timing` (8 files)

| File:line | Types | Category | Verdict | Target module | Affected crates | Lean | Reason |
|---|---|---|---|---|---|---|---|
| `crates/actor/kernel/src/kernel/timing/pretty_duration.rs:1` | — | Wiring | Keep in kernel | — | — | — | Only `mod` / `use` wiring. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/timing/pretty_duration/pretty_duration_format.rs:1` | Functions only | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/timing/pretty_duration/pretty_duration_input.rs:34` | `PrettyDurationInput` | Generic utility | Needs owner decision C | — | — | — | Outside actor-model domain (equivalent to Pekko `util` / `io`), depends on alloc (Decision B) |
| `crates/actor/kernel/src/kernel/timing/timeout.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `Timeout`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/timing/timeout.rs:33` | `Timeout` | VO (no decision) | Keep in kernel | — | — | — | Duration wrapper without decision logic. Move together in the Wave that extracts the decision |
| `crates/actor/kernel/src/kernel/timing/token_bucket.rs:1` | — | Wiring | Keep in kernel | — | — | — | `mod` / `use` wiring and `TokenBucket`. Update wiring in the Wave that moves children |
| `crates/actor/kernel/src/kernel/timing/token_bucket.rs:45` | `TokenBucket` | Entity | Needs owner decision D (W6) | `fraktor_actor_domain::timing::token_bucket` | fraktor-actor-kernel, fraktor-actor, tools/lean | TokenBucket (repoint extraction to `kernel-domain`): `offer_negative`, `offer_keeps_state`, `offer_step`, `offer_qnt_invariants`. Remove `Clock` trait (port) and accept `now: i64` as parameter | Core extraction (public type) |

## 9. Out of scope for this document

- Changes to production code, `tools/lean/`, and `.github/workflows/`. Those belong in each Wave's PR from Section 5.
- Switching LoggerInit, PermitAcquire, and ResizerBounds from hand-written models to extracted proofs (Section 3). Tracked as remaining work under #2164.
- Inventory of crates outside `kernel`, such as `fraktor-actor-typed-kernel`.
