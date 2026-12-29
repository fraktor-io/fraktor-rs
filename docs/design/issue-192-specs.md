# Design: #192 ProviderSelectionSpec, ActorWithBoundedStashSpec, and FunctionRefSpec

English | [日本語](./issue-192-specs.ja.md)

> 2026-11-26 revision: Updated this document in response to independent review (3 High, 11 Medium, 7 Low; 21 items total) and owner decisions (handling of E1/E2, E3, and H1 direction). E3 was initially pending review and was subsequently approved as an exclusion by the owner (owner approval, 2026-11-26), so the E3 sections now reflect that approved exclusion. Individual responses appear in §8 at the end.

This document records the design for [Issue #192](https://github.com/fraktor-io/fraktor-rs/issues/192). It covers porting `ProviderSelectionSpec`, `ActorWithBoundedStashSpec`, and `FunctionRefSpec` from Apache Pekko v2.0.0 `actor-tests` to Rust and turning the three target ledger nodes green. This document covers Phase 1 (design); Phase 2 (implementation) proceeds after design review passes. The ledger is not modified in Phase 1.

Upstream sources (Pekko v2.0.0):

- [ProviderSelectionSpec.scala](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/ProviderSelectionSpec.scala): implementation is `ProviderSelection` in `ActorSystem.scala` (`Settings` reads `pekko.actor.provider` to select it)
- [ActorWithBoundedStashSpec.scala](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithBoundedStashSpec.scala): implementation is `Stash` / `StashSupport`, `BoundedDequeBasedMailbox`, and dispatcher/mailbox config resolution
- [FunctionRefSpec.scala](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala): implementation is `FunctionRef` and `ActorCell.addFunctionRef` / `removeFunctionRef` (`functionRefs` registry in `dungeon/Children.scala`)

Porting rules follow `docs/guides/porting-rules.md`. Format precedents are `docs/design/issue-177-frequency-sketch.md` and `docs/goals/issue-177-frequency-sketch.md` from [PR #205](https://github.com/fraktor-io/fraktor-rs/pull/205), plus the recent `docs/design/issue-188-specs.md`.

## 1. What to port

### Case count recount

We recounted `"..." in { ... }` in upstream. **`FunctionRefSpec` differs from the estimate.**

| Spec | Issue / ledger estimate | Recounted actual (executed cases) | Notes |
|:---|---:|---:|:---|
| ProviderSelectionSpec | 4 | **4** | Matches |
| ActorWithBoundedStashSpec | 5 | **5** | Matches. Helper methods `testDeadLetters` and `testStashOverflowException` are not cases. |
| FunctionRefSpec | 5 | **9** | Four cases defined in `commonTests` (forward messages, be watchable, be able to watch, terminate when their parent terminates) run in both toplevel and non-toplevel contexts (4 x 2 = 8), plus 1 "not be found" case = 9. The estimate of 5 counted definition sites (4 + 1). |
| Total | 14 | **18** | 14 by definition site, 18 by executed case count. Phase 2 ledger `cases.total` records the executed count of 18 (4, 5, and 9 per node). |

Rust test functions match the executed case count (`FunctionRefSpec` uses separate test functions per creation path rather than calling a shared helper from two paths; §1.3).

### 1.1 Mapping: ProviderSelectionSpec

Target file: `crates/actor/bundle/tests/provider_selection_spec.rs` (one node per file, with a header comment citing the upstream path).

Each upstream case checks three things: (1) the selection's `fqcn`, (2) `hasCluster`, and (3) that `ProviderClass` parsed by `Settings` from a config string matches (1). Check (3) is specific to HOCON config files and Typesafe Config, which `fraktor-rs` does not have (§2.1). The port replaces (3) with checking that `ProviderSelection::from_setting` (mirroring upstream `ProviderSelection.apply`, §2.1) maps the setting string to the same selection value. **This substitution is a porting-fidelity decision rather than a case exclusion (owner decision, 2026-11-26; following G0b decision E and #154 D1; see §5 E1).** All four counted cases verify the same behavior as upstream using typed inputs instead of HOCON.

| # | Upstream case | Rust test name | Port / Skip |
|:---:|:---|:---|:---|
| 1 | create a Local ProviderSelection and set local provider fqcn in Settings | `provider_selection_local_has_local_fqcn_and_no_cluster` | Port ((3) substituted per E1 fidelity decision) |
| 2 | create a Remote ProviderSelection and set remote provider fqcn in Settings | `provider_selection_remote_has_remote_fqcn_and_no_cluster` | Port (same; upstream checks `ProviderSelection("remote") == ProviderSelection(RemoteActorRefProvider)` by passing both key and FQCN to `apply`, and the port passes both to `from_setting`) |
| 3 | create a Cluster ProviderSelection and set cluster provider fqcn in Settings | `provider_selection_cluster_has_cluster_fqcn_and_has_cluster` | Port (same; only this case has `hasCluster == true`; both `"cluster"` and Cluster FQCN map to `Cluster`) |
| 4 | create a Custom ProviderSelection and set custom provider fqcn in Settings | `provider_selection_custom_keeps_the_given_fqcn_and_has_no_cluster` | Port (same; upstream value is `"other.ActorRefProvider"`; validation is deferred to `dynamicAccess` at use time, not construction; also verifies upstream asymmetry where `from_setting(LOCAL_PROVIDER_FQCN) == Custom(..)`) |

### 1.2 Mapping: ActorWithBoundedStashSpec

Target file: `crates/actor/bundle/tests/actor_with_bounded_stash_spec.rs`. All 5 cases are ported. All depend on the §2.2 additions (stash capacity, bounded mailbox, programmatic dispatcher/mailbox definitions and alias resolution, and DeadLetter observation). Config comes from Rust values instead of HOCON strings (§5 E2; fidelity decision, not a case exclusion).

Key upstream config values: dispatcher 1 / mailbox 1 have mailbox capacity 10 and stash capacity 20; dispatcher 2 / mailbox 2 have mailbox capacity 100 and stash capacity 20; aliases chain in two steps (`aliased-1 = dispatcher-1`, `aliased-2 = aliased-1`). The bounded mailbox push timeout is 500ms, which does not appear in case observations and is not ported (recorded as a one-line fidelity decision in §5 E2).

| # | Upstream case | Rust test name | Port / Skip |
|:---:|:---|:---|:---|
| 1 | end up in DeadLetters in case of a capacity violation when configured via dispatcher | `bounded_stash_dead_letters_on_unstash_overflow_via_dispatcher` | Port. Stashes 11 messages, calls `unstashAll` on `world`, verifies the 1 message exceeding mailbox capacity 10 (`hello1`) becomes a `DeadLetter`, and after stopping verifies the remaining 10 (`hello2` to `hello11`) become `DeadLetter` in order. |
| 2 | end up in DeadLetters in case of a capacity violation when configured via mailbox | `bounded_stash_dead_letters_on_unstash_overflow_via_mailbox` | Port (same flow as Case 1, configured via mailbox). |
| 3 | throw a StashOverflowException in case of a stash capacity violation when configured via dispatcher | `bounded_stash_overflows_at_the_twenty_first_stash_via_dispatcher` | Port. Verifies 20 stashes succeed, the 21st hits capacity overflow, the actor catches it, replies `STASHOVERFLOW`, stops, and all 20 stashed messages become `DeadLetter`. Exception catching is replaced with `try_stash` (§2.2). |
| 4 | throw a StashOverflowException in case of a stash capacity violation when configured via mailbox | `bounded_stash_overflows_at_the_twenty_first_stash_via_mailbox` | Port (same flow as Case 3, configured via mailbox). |
| 5 | get stash capacity from aliased dispatchers | `bounded_stash_resolves_stash_capacity_through_dispatcher_aliases` | Port. Resolves two-hop alias (`aliased-2 -> aliased-1 -> dispatcher-1`) to confirm the same capacities (mailbox 10, stash 20) using the Case 1 flow. |

### 1.3 Mapping: FunctionRefSpec

Target file: `crates/actor/bundle/tests/function_ref_spec.rs`. Eight of 9 cases are ported, and 1 (Case 9) is excluded with owner approval (§5 E3).

Upstream helper actors: `Super` handles `GetForwarder` by registering a forwarding function via its cell's `addFunctionRef` and returning the `FunctionRef`, and handles `DropForwarder` via `removeFunctionRef`. `SupSuper` spawns `Super` as a child and forwards all messages to it (non-toplevel creation path).

| # | Upstream case | Rust test name | Port / Skip |
|:---:|:---|:---|:---|
| 1 | (toplevel) forward messages | `function_ref_created_by_a_toplevel_actor_forwards_messages` | Port. Verifies `Forwarded(msg, sender)` preserves the original sender. |
| 2 | (toplevel) be watchable | `function_ref_created_by_a_toplevel_actor_is_watchable` | Port. Probe watches and receives `Terminated` after `remove_function_ref`. |
| 3 | (toplevel) be able to watch | `function_ref_created_by_a_toplevel_actor_can_watch` | Port. `FunctionRef` watches another `FunctionRef` and receives `Terminated` as a message to its function on removal. Also verifies `is_watching` remains true after removal until `unwatch` is called (matching upstream note on how this differs from normal actors). |
| 4 | (toplevel) terminate when their parent terminates | `function_ref_created_by_a_toplevel_actor_terminates_when_its_parent_terminates` | Port. Stopping the parent with `PoisonPill` delivers `Terminated` for the `FunctionRef` to the watching probe. |
| 5 | (non-toplevel) forward messages | `function_ref_created_by_a_non_toplevel_actor_forwards_messages` | Port (same flow as Case 1 via `SupSuper`). |
| 6 | (non-toplevel) be watchable | `function_ref_created_by_a_non_toplevel_actor_is_watchable` | Port (same as Case 2). |
| 7 | (non-toplevel) be able to watch | `function_ref_created_by_a_non_toplevel_actor_can_watch` | Port (same as Case 3). |
| 8 | (non-toplevel) terminate when their parent terminates | `function_ref_created_by_a_non_toplevel_actor_terminates_when_its_parent_terminates` | Port. Upstream sends `PoisonPill` to `SupSuper` (`s`). `PoisonPill` is not forwarded, so `SupSuper` stops, its child `Super` stops, and the `FunctionRef` created by `Super` terminates, verifying **cascading ancestor termination** (corrected per review M8). |
| 9 | (not registered) not be found | N/A | **Excluded (E3, owner-approved).** Rationale in §5 E3. |

## 2. Existing implementation and additions

Inspection of `crates/actor/bundle` and `crates/actor-testkit/bundle`:

| Item | Existing status |
|:---|:---|
| `ProviderSelection` / `Settings` provider resolution | **Missing.** `ActorSystem` is constructed directly from name and boundary, with no config files or `ProviderClass`. `kernel::setup::ActorSystemSetup` (typed setup collection) exists. |
| Stash core | **Present (unbounded).** `ActorContext::stash` / `unstash_all` exist with FIFO order, return to mailbox on restart, and forwarding to dead letters on stop (pinned by `tests/context_stash_test.rs`). However, `actor_context.rs` docs explicitly note "Pekko's `stash-capacity` setting and `StashOverflowException` are not ported", so **capacity and overflow exceptions are missing**. |
| Bounded mailbox | **Missing.** The mailbox is a single per-shard queue (`kernel::executor::shard_queue`), with no per-actor mailbox or capacity. `Props` only stores `with_dispatcher(name)` and has no `with_mailbox`. No dispatcher/mailbox capacity tables or aliases exist. |
| `DeadLetter` observation | **Not observable from integration tests.** Stopped actor stashes forward to dead letters, but dead letters do not publish `DeadLetter` events (as documented in `actor_context.rs`). Executor unit tests swap in a recording function ref, which integration tests under `tests/` cannot do, and testkit has no `DeadLetter` subscription helper. |
| `FunctionRef` | **Partially present.** `ActorSystem::function_ref(name, handler)` (`kernel::executor::Executor::function_ref`) supports top-level forwarding, watch, stop, and watcher `Terminated` delivery (pinned by `actor_system_value_test.rs`). `ActorSystem::watch(watcher, target)` accepts any `ActorRef` as watcher, providing the foundation for watching and being watched (corrected per review L3). Three pieces are missing compared to upstream: (1) creation is system-root only, lacking cell-scoped `addFunctionRef` with parent lifecycle ownership; (2) it returns plain `ActorRef`, lacking `FunctionRef`-specific `watch`, `unwatch`, and `isWatching`; (3) `removeFunctionRef` is not exposed publicly (removal only happens via stop). |

### 2.1 ProviderSelection public API (new)

Files: `crates/actor/bundle/src/kernel/actor/provider_selection.rs`, `provider_selection/provider_selection_value.rs`, and `provider_selection_test.rs` (unit tests). Public surface lives under `kernel::actor`, matching upstream `ActorSystem.scala`.

**Use a single entry point mirroring upstream `ProviderSelection.apply` (`ActorSystem.scala:136-143`, fixed per review H3).** The earlier split into `from_key` and `from_fqcn` is withdrawn because it diverges from upstream on Local FQCN handling and on passing an FQCN to the key entry point.

```rust
pub const LOCAL_PROVIDER_FQCN: &str = "org.apache.pekko.actor.LocalActorRefProvider";
pub const REMOTE_PROVIDER_FQCN: &str = "org.apache.pekko.remote.RemoteActorRefProvider";
pub const CLUSTER_PROVIDER_FQCN: &str = "org.apache.pekko.cluster.ClusterActorRefProvider";

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum ProviderSelection {
  Local,
  Remote,
  Cluster,
  Custom(String),
}

impl ProviderSelection {
  // Mirrors upstream apply:
  //   "local"                                  -> Local
  //   "remote" | REMOTE_PROVIDER_FQCN          -> Remote
  //   "cluster" | CLUSTER_PROVIDER_FQCN        -> Cluster
  //   anything else                            -> Custom(input as-is)
  // Note: LOCAL_PROVIDER_FQCN falls into "anything else" and becomes Custom (not Local).
  pub fn from_setting(value: &str) -> Self;
  pub fn fqcn(&self) -> &str;           // Constant for Local/Remote/Cluster; stored string for Custom
  pub fn has_cluster(&self) -> bool;    // True only for Cluster
}
```

Differences from upstream:

- Upstream `Settings.ProviderClass` comes from parsing config strings via Typesafe Config. Because the port has no config parser, `from_setting` provides the mapping (setting string -> selection -> `fqcn`). Treated as a fidelity decision rather than an exclusion (E1, §5).
- Upstream validates `Custom` only when `dynamicAccess` uses it. The port likewise performs no validation on construction: empty strings, whitespace-only strings, trailing dots, consecutive dots, and very long strings are all stored verbatim as `Custom` (§3).
- Matching is case-sensitive as in upstream: `"LOCAL"` and `" local"` become `Custom`.
- `ProviderSelection` is not wired into `ActorSystem` construction yet. `fraktor-rs` has no remote or cluster provider implementations to consume it. Wiring belongs to the issue that adds provider implementations; this issue ports only the selection type and mapping. Confirm this scope cut in design review.

`no_std`: `Custom(String)` uses `alloc`; everything else uses `core`. No new dependencies.

### 2.2 Bounded stash public API (new and modified)

File layout and contents:

| File | Contents |
|:---|:---|
| `crates/actor/bundle/src/kernel/actor/stash_overflow_exception.rs` (new) | `StashOverflowException` (value type preserving exception name, following `InvalidActorNameException`) |
| `crates/actor/bundle/src/kernel/actor/dispatch_settings.rs` (new) | `DispatchSettings` (dispatcher/mailbox definitions and alias table; registered as `Setup` in `ActorSystemSetup`) |
| `crates/actor/bundle/src/kernel/actor/props.rs` (modified) | Add `with_mailbox(name)` and `mailbox()` (pairing with `with_dispatcher`) |
| `crates/actor/bundle/src/kernel/actor/actor_context.rs` (modified) | Add `try_stash()` and update the "not ported" doc comment on `stash()` |
| `crates/actor/bundle/src/kernel/actor/actor_system_value.rs` (modified) | Update `with_setup` doc comment ("setup does not affect startup or execution"), since `DispatchSettings` affects execution (review L5) |
| `crates/actor/bundle/src/kernel/executor/executor_value.rs` (modified) | Resolve definitions at spawn and store per actor; check stash capacity, send `unstash_all` overflow to dead letters, publish `DeadLetter` (§2.3) |
| `crates/actor/bundle/src/kernel/actor/dead_letter.rs` (added in #191; not created here) | Reuse #191's `DeadLetter` value type directly (§2.3; updated in re-review 2 Medium 2 to match actual code) |
| `crates/actor/bundle/tests/actor_with_bounded_stash_spec.rs` | 5 upstream cases |
| `crates/actor/bundle/tests/bounded_stash_property_test.rs` | PBT / model check (§3; outside upstream, excluded from ledger counts) |
| `crates/actor/kernel/specs/interface/bounded_stash_contract.qnt` | Quint spec (§4) |

Capacity types make zero unrepresentable (review M1). Upstream `Stash.scala:185` treats `capacity <= 0` as **unlimited** (default `stash-capacity` is `-1`), and `LinkedBlockingDeque(0)` throws on mailbox capacity 0. The earlier design treating capacity 0 as a boundary is withdrawn.

```rust
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CapacityLimit {
  Unlimited,                  // Matches upstream capacity <= 0
  Limited(NonZeroUsize),      // Represents positive capacities only
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct MailboxDefinition {
  // None means "unspecified"; resolution falls back per key to the next layer (M9).
  // Some(CapacityLimit::Unlimited) means "explicitly unlimited", distinct from unspecified.
  pub mailbox_capacity: Option<CapacityLimit>,
  pub stash_capacity: Option<CapacityLimit>,
}

#[derive(Clone, Default)]
pub struct DispatchSettings {
  // definition name -> definition; alias name -> target name
  pub fn new() -> Self;
  pub fn define_dispatcher(&mut self, name: &str, definition: MailboxDefinition) -> &mut Self;
  pub fn define_mailbox(&mut self, name: &str, definition: MailboxDefinition) -> &mut Self;
  pub fn alias_dispatcher(&mut self, alias: &str, target: &str) -> &mut Self;
  pub fn resolve_dispatcher(&self, name: &str) -> Result<Option<MailboxDefinition>, DispatchResolutionError>;
  pub fn resolve_mailbox(&self, name: &str) -> Result<Option<MailboxDefinition>, DispatchResolutionError>;
}
impl Setup for DispatchSettings {}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DispatchResolutionError {
  AliasCycle { name: String },        // Alias cycle
  AliasTargetUnknown { name: String },// Alias target is undefined
  AliasTooDeep { name: String },      // Alias depth exceeds upstream limit of 20
}

impl ActorContext<'_> {
  pub fn try_stash(&mut self) -> Result<(), StashOverflowException>;
  // stash() remains compatible; on capacity-configured actors, overflow panics
  // with StashOverflowException (matching upstream uncaught throw).
}
```

Design decisions:

- **Replace exception catching with `try_stash`.** Upstream's overflow actor catches `StashOverflowException` in a `try`/`catch` block, counts stashes, replies on the 21st, and stops itself. Because Rust `receive` has no return value, a panic cannot be caught by the actor itself and instead triggers supervision restart. `try_stash() -> Result` is the primary path used by Cases 3 and 4. Existing `stash()` stays for compatibility and panics on overflow (matching uncaught upstream exceptions propagating to supervision), with unchanged behavior for unbounded actors.
- **Double-stashing the same message remains a panic as a separate contract violation (review L4).** The existing contract (stashing the same delivery twice panics) stays a panic even in `try_stash`, keeping capacity counts separate from contract violations.
- **Per-key 3-stage fallback applies only to stash capacity (review M9, re-review N1).** Matching upstream `getMailboxType`, mailbox capacity uses only the mailbox definition when a mailbox is specified (defaulting to unlimited if unspecified) and does not fall back to the dispatcher. Only when no mailbox is specified does mailbox capacity use the dispatcher's mailbox definition.
- **Keep per-key fallback scoped to stash capacity (review M9, re-review N1).** Upstream `Mailboxes.stashCapacityFromConfig` (`Mailboxes.scala:314-321`) falls back per key across mailbox config, dispatcher config, and default mailbox config. The port applies this per-key fallback only to stash capacity, while mailbox capacity follows the rule above without falling back from mailbox to dispatcher. Distinguishing `None` (unspecified) from `Some(Unlimited)` (explicitly unlimited) enables this. When neither specifies a limit, capacity is unlimited (current behavior).
- **Unknown names do not error (review H2).** Dispatcher/mailbox names absent from `DispatchSettings` keep current behavior (name recorded only, unlimited). Green `SupervisorMiscSpec` (`crates/actor/bundle/tests/supervisor_misc_spec.rs`) uses undefined `"pinned-dispatcher"` and `"test-dispatcher"`, so failing spawn on unknown names would break that node. Errors occur only for alias cycles, undefined alias targets, and alias chains exceeding upstream `MaxDispatcherAliasDepth` (20).
- **Surface resolution errors via panic without changing signatures (H2).** `ActorSystem::actor_of` returns `ActorRef` and `ActorContext::actor_of` returns `Result<_, InvalidActorNameException>`, leaving no room for a new error type in either signature. On `DispatchResolutionError` during spawn, panic with the error in the message (matching upstream `ConfigurationException`). Because `resolve_dispatcher` and `resolve_mailbox` return `Result`, unit tests check resolution directly without panics. No extra `try_` APIs are added.
- **Aliases affect name resolution only.** Alias depth caps at 20 as in upstream, resolving until a definition is reached. Resolved capacities are fixed at spawn time; later changes to definitions do not affect existing actors. A name exists as either a definition or an alias, never both: registering a definition removes any same-named alias, and registering an alias removes any same-named definition (last write wins).
- **Enforce mailbox capacity only at `unstash_all` (review M10).** The earlier design of sending normal `tell` overflows straight to dead letters is withdrawn. No case observes that behavior, counting on every delivery hits the hot path, and PR #236 (per-actor mailboxes) will replace that counting anyway. Because the current runtime uses one queue per shard with no per-actor mailbox, `unstash_all` scans current queued messages for that actor before prepending and sends excess messages to dead letters (the only path tested by Cases 1, 2, and 5). Normal `tell` remains unbounded, documented in the goal doc and PR body. Bounded mailbox push timeout (500ms wait) has no counterpart in the synchronous kernel and is not ported (E2).
- **Construct tests with `TestKit::new(ActorSystem::with_setup(..))` (review L5).** Because `FraktorSpec` has no setup constructor, bounded-stash tests pass `ActorSystem::with_setup` carrying `DispatchSettings` into `TestKit` without adding new testkit entry points. Update `with_setup` docs to reflect that `DispatchSettings` affects execution.

`no_std`: definition tables use `BTreeMap` (`alloc`), capacity checks use `core` only, and no `Clock` port is needed since push timeout is not ported. No new dependencies.

### 2.3 DeadLetter observation (new)

Cases 1, 2, and 5 verify that `testActor` receives `DeadLetter(message, sender, recipient)`. The port publishes dead-letter values so tests can subscribe to them:

```rust
// Do not derive PartialEq / Eq (review L1). Message does not implement PartialEq<Message>,
// so deriving fails to compile. Following UnhandledMessage, derive Clone and expose getters.
#[derive(Clone, Debug)]
pub struct DeadLetter {
  message: Message,     // Original sent message
  sender: ActorRef,     // Original sender
  recipient: ActorRef,  // Intended recipient actor
}
impl DeadLetter {
  pub fn message(&self) -> &Message;
  pub fn sender(&self) -> ActorRef;
  pub fn recipient(&self) -> ActorRef;
}
```

Tests receive with `expect_msg_type::<DeadLetter>()` and compare fields through getters (`expect_msg` requires `Message: PartialEq<E>` and is not used).

Events publish to the existing event stream, matching upstream `system.eventStream.subscribe(testActor, classOf[DeadLetter])`. Integration-test probes can subscribe directly via `EventStream::subscribe(Some(ActorRef), EventClass::of::<T>())`, following `publish_unhandled` in the executor (review L6). No fallback branch or testkit wrapper is needed; testkit remains unchanged.

DeadLetter publication reuses #191's types and path (updated in re-review 2 Medium 2 to match actual code). Executor `publish_dead_letter` wraps and sends to the `deadLetters` handle, and `route_at_dead_letters` publishes it. Publication occurs in four places: stop cleanup (stash drain and queue drain), `unstash_all` overflow, and closed `FunctionRef` boundaries. Only the closed `FunctionRef` boundary forwards the raw unwrapped message to `deadLetters` per upstream `deadLetterMessageHandler`, so `route_at_dead_letters` sets `recipient` to `deadLetters` itself (re-review 2 Medium 1). Direct `tell` to `system.dead_letters()` is handled directly by `route_at_dead_letters`.

### 2.4 FunctionRef public API (new)

Files: `crates/actor/bundle/src/kernel/actor/function_ref.rs`, `function_ref/function_ref_value.rs`, and unit tests `function_ref_value_test.rs`. Existing `ActorSystem::function_ref` (system-root) remains for compatibility and shares the internal registry.

**Make `FunctionRef` a newtype around `ActorRef` (ID + generation only; fixed per review H1, direction settled by owner decision 2026-11-26).** The earlier design stored `WeakActorSystem` (`alloc::rc::Weak<RefCell<Executor>>`), making `FunctionRef` `!Send` and `!Sync`, which violated `Message::new`'s `M: Any + Send + Sync` bound and prevented sending `FunctionRef` as a message (`replyTo ! ref`, `DropForwarder(ref)`). Review confirmed `E0277` with a scratch `cargo check`. It also violated the ownership decision (`docs/guides/porting-rules.md`: refs are value handles of ID + generation, and runtime references are passed at call sites).

```rust
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FunctionRef {
  inner: ActorRef, // Handle (ID + generation) only; holds no runtime reference
}

impl FunctionRef {
  pub fn as_actor_ref(&self) -> ActorRef;
  pub fn path(&self) -> ActorPath;
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef);
}

// Watch operations live on ActorSystem (&mut self) and ActorContext (lent by executor)
// taking &FunctionRef, rather than on FunctionRef itself, because they need runtime access.
impl ActorSystem {
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef;
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef;
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool;
}
impl ActorContext<'_> {
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef;
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef;
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool;
}

impl ActorContext<'_> {
  pub fn add_function_ref<H>(&mut self, handler: H) -> FunctionRef
  where
    H: Fn(&ActorRef, Message) + Send + Sync + 'static; // Matches FunctionBoundary Handler = Arc<dyn Fn + Send + Sync> (L2)
  pub fn remove_function_ref(&mut self, target: &FunctionRef) -> Result<(), ForeignFunctionRefError>;
}
```

Why this shape and how it interacts with the ownership model:

- **No dependency on PR #236 (multi-threaded executor) Phase 1.** Whether internals stay `Rc` or move to `Arc<spin::Mutex>` is being decided in #236 D1/D2; the earlier design coupled `Send` to that outcome. The newtype plus borrowed-method shape works regardless of #236's outcome. Per owner decision (2026-11-26), we adopt this decoupled shape rather than splitting off a part blocked on #236, so #192 is never blocked by #236.
- **Matches the ownership model.** Handles are plain values, runtime references are passed on demand via `ActorContext` / `ActorSystem`, holding a `FunctionRef` creates no reference cycles, and `Clone + Eq + Send + Sync` allows passing it in messages.
- **No double-borrow panic when watching from `receive`.** The earlier design's `RefCell::borrow_mut` risked colliding with the active delivery borrow. Context methods go through the executor reference already lent during delivery, avoiding any conflict.

Design decisions:

- **Return dedicated `FunctionRef` rather than plain `ActorRef`.** Case 3 needs a distinct receiver type for "a `FunctionRef` itself watches another ref", with operations exposed on context/system. Target uses (probe watching, message sends, equality) use `as_actor_ref()` and `tell`.
- **Scope creation under the parent cell.** `add_function_ref` generates a unique name under the parent actor's path, registers it, and terminates it when the parent stops (Cases 4 and 8). Multiple refs can be created under the same parent.
- **Use `Fn` for handlers (review L2).** Aligns with `FunctionBoundary`'s `Handler = Arc<dyn Fn + Send + Sync>` and existing `ActorSystem::function_ref`, avoiding `FnMut` / `Box<dyn FnMut>` which would require locking on `post`.
- **Removing another cell's `FunctionRef` panics instead of returning false (review M7).** Upstream (`Children.scala:98`) checks `require(ref.path.parent eq self.path, ...)` and throws `IllegalArgumentException` (actor failure). The port likewise panics (propagating to supervision as actor failure), documented as a fidelity decision in the goal doc. Removing one's own `FunctionRef` is idempotent: removing an already-removed ref from its own cell is a no-op.
- **Sends to a removed `FunctionRef` route to dead letters at the boundary (review M6).** Existing behavior was not already compatible: `FunctionBoundary::close` made `post` a no-op. Upstream `stop()` swaps the handler to `deadLetterMessageHandler`. On removal, the port routes the boundary to dead letters so direct `ActorRef::tell` posts also emit `DeadLetter`.
- **Implement post-removal routing lock-free (re-review N3).** Because `FunctionBoundary::handler` is an immutable `Arc`, do not add a lock on every `post`. Branch on the existing `open` atomic flag, and when closed forward via a `Send + Sync` dead-letters handle captured at creation (similar to `EventStreamBusWeak` in `start_unhandled_message_forwarder`).
- **Identify `Terminated` sender replacement via the registry (re-review N4).** Because the boundary branch of `enqueue_to` also serves cross-shard actors, check whether the watcher is in the function-ref registry rather than switching on the branch.
- **Set `Terminated` sender delivered to a `FunctionRef` to the terminated target itself (review M5).** Upstream (`ActorRef.scala:879-880`) passes `Terminated(f)(existenceConfirmed = true, addressTerminated = false)` with `sender = f`, and tests expect `Forwarded(Terminated(f)(true, false), f)`. Existing `enqueue_to` sets `sender = receiver`, so restrict this override strictly to notifications for function-ref watchers (leaving normal actor notifications unchanged).
- **Preserve upstream `is_watching` semantics.** When a watched target terminates, `Terminated` is delivered to the `FunctionRef` handler, but the watch entry is not automatically cleared; `is_watching` remains true until `function_ref_unwatch` is called or the `FunctionRef` itself terminates (pinned by Case 3; self-termination cleanup in §3 F3).
- Keep existing `ActorSystem::function_ref` return type unchanged (public API compatibility) and leave existing unit tests untouched.

`no_std`: handlers use `Arc<dyn Fn>` (`alloc`), registries use `alloc` collections. `FunctionRef` wraps `ActorRef` (which holds an `Arc`), so it cannot derive `Copy` (`E0204`; re-review N2); `Clone + Send + Sync` suffices for message passing. No new dependencies.

## 3. Properties to preserve (invariants) and adversarial inputs

### ProviderSelection

| ID | Invariant |
|:---|:---|
| S1 | Fixed mapping (mirroring upstream `apply`): `from_setting("local")` is `Local`, both `from_setting("remote")` and `from_setting(REMOTE_PROVIDER_FQCN)` are `Remote`, both `from_setting("cluster")` and `from_setting(CLUSTER_PROVIDER_FQCN)` are `Cluster`, and each variant's `fqcn()` returns its constant. |
| S2 | `has_cluster()` is true if and only if the value is `Cluster`. |
| S3 | Keys and FQCNs share one namespace through a single entry point: Remote and Cluster FQCNs map to built-in variants, while `from_setting(LOCAL_PROVIDER_FQCN)` maps to `Custom(LOCAL_PROVIDER_FQCN)` rather than `Local` (upstream asymmetry). All other strings are stored verbatim in `Custom` and returned unchanged by `fqcn()`. |
| S4 | Value equality: `Custom("a") == Custom("a")` and `Custom("local") != Local`. |

Adversarial inputs:

| Input | Potential failure | Verification |
|:---|:---|:---|
| Empty string `""` | Must map to `Custom("")`; upstream performs no validation on construction | PBT, unit tests |
| Case or whitespace variants (`"LOCAL"`, `" local"`, `"local "`) | Treating them as built-in keys violates S1 | PBT (included in key pool) |
| Wildcard-like strings (`"cl*"`, `"*"`, consecutive dots `"a..b"`, trailing dot) | Provider selection is not pattern matching; all must stay `Custom` | PBT |
| Very long strings (10,000 chars) | Must not truncate or corrupt on clone | PBT (included in length pool) |
| Strings containing NUL or non-ASCII | Rust `String` preserves them verbatim as `Custom` | PBT |

Add PBT in `crates/actor/bundle/tests/provider_selection_property_test.rs` using fixed-seed SplitMix64 (no external dependencies; `proptest` adoption is decided in [#212](https://github.com/fraktor-io/fraktor-rs/issues/212)) to check S1 to S4 over arbitrary strings. The candidate pool mixes the 3 built-in keys, **all 3 FQCNs (including the Local FQCN -> `Custom` asymmetry)**, case/whitespace variants, empty strings, long strings, and non-ASCII strings. Do not pin the withdrawn S3 ("separate namespaces") in PBT, as that would cement the wrong semantics.

### Bounded stash

Let `cap_s` be stash capacity, `cap_m` be mailbox capacity, and stash contents be ordered oldest-first.

| ID | Invariant |
|:---|:---|
| B1 | Stash length never exceeds `cap_s`. `try_stash` succeeds iff length < `cap_s`; at capacity it leaves state unchanged and returns `Err(StashOverflowException)`. `Unlimited` (matching upstream `capacity <= 0`) always succeeds. Capacity 0 is unrepresentable via `NonZeroUsize`. |
| B2 | Ordering: stash is FIFO. `unstash_all` prepends messages to the front of the mailbox in oldest-first order (preserving existing behavior). |
| B3 | `unstash_all` overflow (upstream prepends via `theStash.reverseIterator` + `enqueueFirst`; order fixed per review M2): already-queued messages remain intact; the **newest** `cap_m - queued` stashed messages fit; the oldest excess messages are dropped, and `DeadLetter` events are emitted **newest-victim-first** among the dropped set. In upstream Case 1, of 11 unstashed messages only the oldest (`hello1`) drops (1 dead letter), and the other 10 are processed. Prototype check: stash `[0,1,2]`, queued `[3,4]`, `cap_m = 3` yields queued `[2,3,4]` and dead `[1,0]`. |
| B4 | Stop cleanup: on actor stop, upstream calls `unstashAll` in `postStop` into the bounded mailbox. The oldest `k` messages that do not fit emit `DeadLetter` in reverse order (newest victim first), and the remaining messages drain oldest-first. With dispatcher-1 settings (stash 20, mailbox 10), stashing 15 messages and sending `PoisonPill` yields upstream order `hello5, 4, 3, 2, 1, hello6..15`. With an unbounded mailbox, all stashed messages go to dead letters oldest-first with original senders intact (existing behavior). |
| B5 | Config resolution: **only stash capacity** falls back across three stages (mailbox -> dispatcher -> default; scoped per M9 and re-review N1). **Mailbox capacity does not fall back to dispatcher**: if a mailbox is named, use its definition (defaulting to unlimited if unspecified); use the dispatcher definition only when no mailbox is named. Unknown names are not errors and remain unlimited (H2). Errors occur only for alias cycles, undefined alias targets, or alias depth > 20, surfaced by panic without changing signatures. Resolved capacities are fixed at spawn and unaffected by later definition edits. |
| B6 | Capacities are tracked per actor. Stashes or queued messages of another actor sharing the same dispatcher do not consume this actor's capacity. |

Adversarial inputs:

| Input | Potential failure | Verification |
|:---|:---|:---|
| Stash capacity 1 / capacity boundaries | Capacity 0 is unrepresentable (M1). Boundaries taking `usize` treat `<= 0` as unlimited per upstream (pinned by unit tests). At capacity 1, the 2nd stash overflows, exposing `<` vs `<=` off-by-one bugs | Unit tests, PBT (capacity pool includes `Unlimited` and `Limited(1)`) |
| Exact capacity vs capacity + 1 | Upstream succeeds on 20 and overflows on 21; catches off-by-one errors | Cases 3 and 4, PBT |
| Mailbox capacity matching queued count or short by 1 | Mailbox capacity 0 is unrepresentable (cannot be constructed upstream either). Checks dropped count, dropped set (oldest), and emission order (newest victim first) on `unstash_all` | Unit tests, PBT, Quint (§4) |
| Alias cycles (self-loop, 2-node mutual loop), undefined alias target, depth >= 21, empty name | Infinite loop or silent fallback to defaults. Unknown dispatcher name itself is not an error (H2) | Unit tests (resolution test table) |
| Both dispatcher and mailbox specified (including partial definitions) | Misapplied per-key fallback (B5, M9) | Unit tests |
| Double-stashing the same message | Existing contract (stashing same delivery twice panics); mixing with capacity checks could skew counts | Existing `context_stash_test` scope; unchanged here |
| Interleaving `PoisonPill` and stash cleanup | Stashed messages duplicated to dead letters or lost on stop | Cases 1 and 2 (stopping via `PoisonPill`) |

Add PBT in `bounded_stash_property_test.rs` driving fixed-seed operation sequences (`stash`, `unstash_all`, `stop`, combining `Unlimited`, `Limited(1)`, `Limited(2)`, and small capacities) against a `VecDeque` reference model to check B1 to B4 at every step. The reference model's dead-letter order matches B3/B4 (oldest dropped, emitted newest-victim-first). Because stash internals are not directly readable from the public API, checks compare the observed handled message sequence and dead-letter sequence. Config resolution (B5) is deterministic and tested via a unit-test table rather than PBT.

### FunctionRef

| ID | Invariant |
|:---|:---|
| F1 | Forwarding: sends to a registered `FunctionRef` invoke the handler once preserving the original sender. After removal, sends do not invoke the handler and route to dead letters. |
| F2 | Watchability: a `FunctionRef` can be watched like a normal actor; on removal, each watcher receives `Terminated` exactly once. Duplicate removal does not emit a second `Terminated`. |
| F3 | Watching: when a target watched by a `FunctionRef` terminates, `Terminated` arrives as a message to its handler with `sender` set to the terminated target (M5). The watch entry is not cleared by target termination; it clears only on `function_ref_unwatch` or **when the `FunctionRef` itself terminates** (upstream `FunctionRef.sendTerminated` clears `watching` on self-stop; exception added per review M4). `unwatch` is idempotent. Store `watching` in a dedicated `FunctionRef` set separate from the executor's `watchers` delivery table (which removes pairs upon notification), otherwise `is_watching` would turn false immediately after `Terminated` and fail Cases 3 and 7. |
| F4 | Parent stop and cascade: stopping a parent actor terminates all `FunctionRef`s it created and notifies their watchers without affecting other parents' refs. Stopping an ancestor cascades through children to their `FunctionRef`s (Case 8: `SupSuper` stop -> `Super` stop -> `FunctionRef` termination). |
| F5 | Removal scope: `remove_function_ref` removes only `FunctionRef`s created by the current cell. Passing another cell's `FunctionRef` returns `ForeignFunctionRefError`, which fails the actor per upstream `require` when it is returned from the run (M7, #3040). Removing one's own `FunctionRef` is idempotent. |
| F6 | Uniqueness: two `FunctionRef`s created by the same parent are distinct targets; removing one does not stop forwarding to the other, and generated path names never collide. |

Adversarial inputs:

| Input | Potential failure | Verification |
|:---|:---|:---|
| Double removal / send after removal | Duplicate `Terminated`, panic, or delivery to removed target | Unit tests, model check |
| Removing another parent's `FunctionRef` | Violates F5 (deletes another actor's ref or silently succeeds); must panic per upstream | Unit tests |
| Watching an already-terminated target | Pekko sends `Terminated` immediately; match existing watch behavior in the port | Unit tests (verify parity with existing function-ref watch unit tests) |
| Leaving `unwatch` uncalled | Entry persists per F3; intended spec behavior pinned by Case 3, not a leak to fix | Cases 3 and 7 |
| Interleaving parent stop and removal (removal just before or after stop) | Stopped cell context cannot call removal, so races reduce to double cleanup during stop; must not emit duplicate `Terminated` | Model check, Quint (§4) |
| Mass creation and removal (name-generation collisions) | Name collision hijacking another ref's target | PBT (create/remove sequences) |

Add PBT (model check) in `crates/actor/bundle/tests/function_ref_model_test.rs` driving fixed-seed SplitMix64 sequences (create, remove, watch, unwatch, stop parent, send) against a reference registry model (active set, watch map, delivered `Terminated` set) to check F1 to F6, printing seed and step number on failure.

## 4. State transitions and Quint decisions

**Write Quint specs for bounded stash and `FunctionRef`. Do not write a Quint spec for `ProviderSelection`.**

### Bounded stash: rationale and structure

Stash is a state machine tracking count, capacity, queued count, and message locations (stashed, queued, dead-lettered, handled). B3 (oldest dropped on overflow) and B4 (every message reaches dead letters once on stop) are multi-step trace properties, and off-by-one boundary bugs can slip past fixed cases.

- File: `crates/actor/kernel/specs/interface/bounded_stash_contract.qnt` (single file, single module, picked up by CI's `scripts/quint-check-specs.sh` matching `crates/*/specs/*.qnt`, following `TokenBucket`).
- State: `stashed: List[int]` (message IDs, oldest first), `queued: List[int]` (mailbox queue, oldest first), `dead: List[int]` (emission order), `handled: List[int]`; config as `pure val` (stash and mailbox capacity pairs, using `Unlimited` and small `Limited` instances, never 0; M1).
- Transitions: `tell` (enqueues up to mailbox limit so non-empty queues can form; M3), `stashNext`, `unstashAll`, `stop`, `handleOne` (moves head of queue to handled). Define `init` and `step` explicitly as `any { init, tell, stashNext, unstashAll, stop, handleOne }` so CI `quint run` can take steps even after `stop` (following `token_bucket`).
- Invariants: `stashWithinCapacity` (B1), `noLossNoDuplication` (every ID appears in exactly one of stashed, queued, dead, or handled), `deadLettersAreOldestOnOverflow` (B3: dropped set is oldest and emitted newest-victim-first), combined as `val invariant`.
- Negative controls: `bugNewestDropped` (drops newest on overflow; fails `deadLettersAreOldestOnOverflow`), `bugOffByOneCapacity` (allows capacity + 1; fails `stashWithinCapacity`), `bugStopDropsStash` (drops stash on stop; fails `noLossNoDuplication`). Each is a `run` ending in `Test` proving the fault breaks the invariant.
- Omitted from model: push timeout duration (time omitted; 500ms not ported per E2) and dispatcher/mailbox name resolution (deterministic function checked by unit-test tables).

### FunctionRef: rationale and structure

The `FunctionRef` registry is a state machine whose watch relationships evolve across creation, removal, and parent termination. F2/F4 ("`Terminated` delivered exactly once") are trace properties where double cleanup across removal and parent stop can slip past fixed cases.

- File: `crates/actor/kernel/specs/interface/function_ref_contract.qnt` (single file, single module).
- State: `registered: Set[int]` (`FunctionRef` IDs), `parentOf: int -> int` (parent-child tree for cascading ancestor stop; M8), `deliveryWatchers: Set[(int, int)]` (delivery registrations, cleared on notification), `watching: Set[(int, int)]` (`FunctionRef`'s own watching set, separate from delivery registrations, cleared only on `unwatch` or self-stop; M4), `terminatedSent: Set[(int, int)]` (delivered `Terminated` pairs). Watchers include both `FunctionRef` IDs and a sentinel for external probes.
- Transitions: `addRef(parent)`, `removeRef(ref)`, `stopParent(parent)` (cascades to children and their `FunctionRef`s), `stopRef(ref)` (self-stop clearing `watching`), `watch(watcher, ref)`, `unwatch(watcher, ref)`. Define `init` and `step` like bounded stash.
- Invariants: `terminatedExactlyOnce` (at most one `Terminated` per pair), `terminatedOnlyAfterEnd` (notified target is unregistered), `noForwardAfterRemoval` (zero forwards to unregistered IDs via ghost counter), `watchSurvivesUntilUnwatchOrSelfStop` (F3), combined as `val invariant`.
- Negative controls: `bugDoubleCleanup` (notifies twice across removal and parent stop), `bugAutoUnwatch` (auto-clears watching on target termination, violating F3), `bugOrphanRefs` (leaves `FunctionRef` alive after parent stop).
- Omitted from model: handler body (forwards tracked by count only), serialization (E3), and path strings.

### ProviderSelection: why no Quint spec

`ProviderSelection` is a stateless pure mapping (`string -> selection -> fqcn`) with no transitions. S1 to S4 are single-step properties checked directly by PBT over arbitrary strings. Writing a Quint spec would duplicate the same checks in another syntax without catching new bug classes (matching the #188 decision for `ImmutableIntMap`).

## 5. Porting differences and exclusion proposals (E1 to E3)

E1/E2 and E3 are handled differently and documented separately to avoid confusion.

### E1 and E2 are not case exclusions (owner decision, 2026-11-26)

E1 (`ProviderSelection` `Settings`/HOCON parsing) and E2 (bounded stash HOCON definitions and FQCN instantiation) are **not added to `cases.excluded`**. They are recorded as porting-fidelity decisions in the Phase 2 goal document (`docs/goals/issue-192-specs.md`) and PR body, following G0b decision E (no HOCON config system yet) and #154 D1 (typed inputs mirroring upstream keys without a HOCON parser; `DnsSettingsSpec` is 10/10/10 green with `excluded: []`). In the ledger, `ProviderSelectionSpec` is 4/4/4 (`excluded: []`) and `ActorWithBoundedStashSpec` is 5/5/5 (`excluded: []`).

The condition for this treatment is that **every counted case verifies the same behavior as upstream using typed inputs in place of HOCON**. This design meets that condition (`from_setting` for `ProviderSelection`, `DispatchSettings` values for bounded stash). Behaviors that **do not appear in the cases**, such as push timeout (500ms), are noted in one line in the goal doc and PR body. Normal `tell` overflow is not closed as "won't port"; per owner decision (2026-11-26, re-review 2), it is tracked as a known divergence in issue #246 for the #234 phase. PR #238's body includes a one-line alignment note for E1/E2 (keeping `Refs #192` on line 1).

| ID | Scope | Handling | Rationale |
|:---|:---|:---|:---|
| E1 | Config-reading portion of all 4 `ProviderSelectionSpec` cases | Not excluded. Omit HOCON config strings, Typesafe Config `Settings.ProviderClass`, and classloader lookup; substitute typed entry point `from_setting` (mirroring upstream `apply`) and port all cases. Document as a fidelity decision in goal doc and PR body. | `fraktor-rs` has no config file system and configures provider selection programmatically. An FQCN is a JVM class name that has meaning in Rust only as an identifier string. |
| E2 | Config mechanism and unobserved behaviors in `ActorWithBoundedStashSpec` | Not excluded. Omit HOCON dispatcher/mailbox definitions and reflection-based FQCN mailbox instantiation (`Bounded10` / `Bounded100`); supply definitions via Rust values (`DispatchSettings`). Note unobserved behaviors (500ms push timeout and normal `tell` overflow, M10) in one line in goal doc and PR body. Track normal `tell` overflow (upstream `DeadLetter` after push timeout) as an unported known divergence in issue #246 for #234 rather than closing it as "won't port" (owner decision, 2026-11-26). | Config files and reflection-based instantiation are JVM-specific. Blocking push timeout has no counterpart in the synchronous kernel and does not appear in case observations (overflow destination and ordering). |

### E3 is an approved exclusion (owner approval, 2026-11-26)

| ID | Scope | Handling | Rationale |
|:---|:---|:---|:---|
| E3 | `FunctionRefSpec` Case 9 "not be found" | **Approved as an exclusion.** Because this excludes a case, owner approval is required; the owner (`j5ik2o`) approved it on 2026-11-26. Record 1 exclusion with approver and approval date on the `FunctionRefSpec` ledger node. | Upstream verifies that resolving an unregistered `FunctionRef` by path does not recover a `FunctionRef` via a Java serialization round-trip (`serialize-messages = on`). `fraktor-rs` has neither path-based ref resolution nor message serialization. It is neither `not_built` (not a language-helper test) nor `do_not_port` (not node-wide). The earlier rationale ("unregistered `FunctionRef` cannot be represented in types") was wrong and is withdrawn (a removed `FunctionRef` is unregistered). Revisit once path-based ref resolution or message serialization lands. |

Self-authored files: all new files in this issue are ports referencing upstream Pekko, with zero self-authored files. If that changes in Phase 2, record paths and reasons in the PR body and report.

## 6. Ledger update plan (Phase 2)

Do not touch the ledger in Phase 1. Phase 2 updates the three target nodes as follows:

| Node ID | total / ported / passing | rust.test_file | status |
|:---|:---|:---|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ProviderSelectionSpec.scala` | 4 / 4 / 4, `excluded: []` (E1 is a fidelity decision, not an exclusion) | `crates/actor/bundle/tests/provider_selection_spec.rs` | green |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithBoundedStashSpec.scala` | 5 / 5 / 5, `excluded: []` (E2 is a fidelity decision, not an exclusion) | `crates/actor/bundle/tests/actor_with_bounded_stash_spec.rs` | green |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala` | 9 / 8 / 8, 1 excluded (`cases.excluded` records `approved_by: j5ik2o`, `approved_at: 2026-11-26`) | `crates/actor/bundle/tests/function_ref_spec.rs` | green (with 1 exclusion) |

Also set `rust.crate: fraktor-actor` and `verified_against: v2.0.0`, and regenerate `docs/baseline/v2.0.0-undocumented-nodes.tsv` to align the target nodes (following #188). Record internal-API unit tests (`ProviderSelection` mapping, `DispatchSettings` resolution, `FunctionRef` removal scope) under `rust.cases_outside_test_file`. Verify goal completion via the exit code of `ledger/tools/rollup.py --goal <goal_id>`.

Note: `needs.premise_flags: []` on the `FunctionRefSpec` ledger node conflicts with upstream's Java serialization requirement; this is a separate ledger-extraction omission (review L7) and out of scope here.

## 7. Phase 2 checklist (outside Phase 1 scope)

- Implement red (failing tests) -> green. Write the three spec files first, confirm red via compile or test failure, then implement the core. Recommended order: `ProviderSelection` -> bounded stash -> `FunctionRef` (since `DeadLetter` publication from the first two supports `FunctionRef` observation).
- Record §5 E1 and E2 as fidelity decisions in `docs/goals/issue-192-specs.md` and the PR body. Record E3 as 1 approved exclusion in the ledger (owner approval, 2026-11-26).
- Run all CI checks locally: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, Python tests under `ledger/tools`, and `scripts/quint-check-specs.sh` (confirming `bounded_stash.qnt` and `function_ref.qnt` are included).
- Preserve existing public API compatibility. Changes are limited to §2 additions, `stash()` doc updates, and executor internals (capacity tracking and `DeadLetter` publication).
- **PR body line 1**: Change `Refs #192` to `Closes #192` when marking ready for review so merge closes the issue (only after E3 exclusion approval is in place; E1/E2 are not exclusions and do not block this).
- **License headers**: Add Apache-2.0 headers to every new `crates/**/*.rs` file. For Pekko ports, run `python3 tools/license-headers/license_headers.py --apply --kind pekko --source <upstream_path> <file>` (omitting `--source` when no upstream file is referenced), include a `Mirrors org.apache.pekko....` or porting marker line, and never write MIT expressions. Before pushing, verify `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` exits 0 (added in PR #215; the canonical procedure is in the license-header and third-party attribution section of the `fraktor-migration-intake` skill).
- When rebasing or merging `main`, resolve any PR #215 license-header conflicts by keeping both sides.

## 8. Review response table (2026-11-26)

Responses to independent review (`pr238-design-review.md`, verdict: changes requested; 3 High, 11 Medium, 7 Low; 21 items total) and owner decisions (2026-11-26). Adopted 20 items; declined 1 (L7, with rationale).

| ID | Finding | Action | Rationale and location |
|:---|:---|:---|:---|
| H1 | `FunctionRef` holding `WeakActorSystem` is `!Send` / `!Sync` and cannot be sent in messages | **Fixed** | Made `FunctionRef` a newtype around `ActorRef` (ID + generation only) and placed `watch` / `unwatch` / `is_watching` on `ActorSystem` and `ActorContext` taking `&FunctionRef` (§2.4). Avoids depending on PR #236 Phase 1 (`Rc` vs `Arc`) and matches the ownership decision (handles are values, runtime references passed on demand). Direction confirmed by owner decision (2026-11-26); #192 is not blocked on #236. |
| H2 | Failing spawn on undefined dispatcher names breaks green `SupervisorMiscSpec` | **Fixed** | Kept unknown names as name-only (unlimited); errored only on alias cycles, undefined alias targets, and alias depth > 20, surfaced via panic without changing signatures (matching upstream `ConfigurationException`; §2.2 B5 and design decisions). |
| H3 | `ProviderSelection` mapping differed from upstream `apply` | **Fixed** | Consolidated to single entry point `from_setting` mirroring upstream `ActorSystem.scala:136-143`, documented Local FQCN -> `Custom` asymmetry, rewrote S1/S3, and added all 3 FQCNs to PBT pool (§2.1, §3). |
| M1 | Stash capacity 0 semantics were inverted from upstream | **Fixed** | Used `CapacityLimit::{Unlimited, Limited(NonZeroUsize)}` so 0 is unrepresentable; `usize` boundaries treat `<= 0` as unlimited per upstream (§2.2, §3 B1 and adversarial inputs, §4 Quint). |
| M2 | B3 contradicted itself and dead-letter order differed from upstream | **Fixed** | Specified upstream `reverseIterator` + `enqueueFirst` order in B3 and B4 (newest kept, oldest dropped, emitted newest-victim-first; on stop, oldest `k` overflow messages emit in reverse first) and aligned PBT reference model and Quint (§3). |
| M3 | Quint `bounded_stash` lacked a `tell` transition | **Fixed** | Added bounded `tell` transition and explicit `init` / `step` (§4). |
| M4 | Source of `is_watching` and self-stop cleanup | **Fixed** | Updated F3 ("persists on target stop, clears on `unwatch` or self-stop"), gave `FunctionRef` a dedicated `watching` set, and separated delivery watchers from `watching` in Quint (§2.4, §3, §4). |
| M5 | `Terminated` sender delivered to `FunctionRef` | **Fixed** | Set `sender` = terminated target, `existenceConfirmed = true`, `addressTerminated = false`, scoped strictly to function-ref watcher notifications (§2.4, §3 F3). |
| M6 | Sends to removed `FunctionRef` were not already compatible | **Fixed** | Acknowledged existing `post` no-op and specified replacing boundary routing to dead letters on removal (§2.4). |
| M7 | Removing another cell's `FunctionRef` | **Fixed** | Withdrew silent false return; specified panic matching upstream `require` (actor failure), documented as a fidelity decision in the goal doc (§2.4, §3 F5). |
| M8 | Misread Case 8 and cascading parent stop | **Fixed** | Rewrote Case 8 as `SupSuper` stop -> `Super` stop -> `FunctionRef` termination cascade, added cascade to F4, and added parent-child tree to Quint (§1.3, §3, §4). |
| M9 | Upstream config resolution uses per-key fallback | **Fixed** | Used `Option` to distinguish unspecified from explicit unlimited, added per-key mailbox -> dispatcher -> default fallback, and capped alias depth at 20 (§2.2, §3 B5). |
| M10 | Immediate dead-lettering on normal `tell` overflow introduced new behavior | **Fixed (adopted recommendation)** | Withdrew normal `tell` overflow handling and scoped capacity enforcement to `unstash_all` scan; documented normal `tell` remaining unbounded in goal doc and PR body (§2.2, §5 E2). |
| M11 | Recording E1/E2 approvals in `cases.excluded` did not fit the ledger | **Fixed** | Treated E1/E2 as fidelity decisions documented in goal doc and PR body rather than exclusions (§5, §6), settled by owner decision (2026-11-26). |
| L1 | Deriving `PartialEq, Eq` on `DeadLetter` fails to compile | **Fixed** | Dropped derive; used `Clone` plus getters, with tests receiving via `expect_msg_type::<DeadLetter>()` (§2.3). |
| L2 | `FnMut` / `Box<dyn FnMut>` handler mismatched existing code | **Fixed** | Aligned handler to `Fn` (`Arc<dyn Fn + Send + Sync>`) (§2.4). |
| L3 | §2 table claim "no watch API" was only half true | **Fixed** | Noted `ActorSystem::watch` already accepts any `ActorRef` as watcher and narrowed missing pieces to `unwatch`, `is_watching`, and context methods (§2 table). |
| L4 | Double-stash handling was unspecified | **Fixed** | Documented that double-stash remains a panic per existing contract even in `try_stash` (§2.2). |
| L5 | `with_setup` doc update and test setup | **Fixed** | Added `with_setup` docs to modified files and specified `TestKit::new(ActorSystem::with_setup(..))` with no new testkit entry points (§2.2). |
| L6 | Event-stream subscription already works without checking | **Fixed** | Removed probe-check branch and testkit wrapper proposal; scoped `DeadLetter` publication to the 3 executor sites excluding direct `tell` to `system.dead_letters()` (§2.3). |
| L7 | Missing `needs.premise_flags` on `FunctionRefSpec` ledger node | **Declined (separate issue)** | Ledger-extraction omission outside this design; noted in §6 as a separate issue. |
| E1 | `ProviderSelection` `Settings` / HOCON portion | **Not excluded (owner decision)** | Recorded as a fidelity decision in Phase 2 goal doc and PR body; documented the condition (all counted cases test upstream behavior via typed inputs) in §5 and aligned PR #238 body. Ledger: 4/4/4, `excluded: []`. |
| E2 | Bounded stash HOCON / FQCN instantiation and push timeout | **Not excluded (owner decision)** | Recorded like E1; documented unobserved behaviors (push timeout, normal `tell` overflow) in one line in goal doc and PR body. Ledger: 5/5/5, `excluded: []`. |
| E3 | `FunctionRef` "not be found" | **Approved as exclusion (owner approval, 2026-11-26); recorded as 1 exclusion in ledger** | Case exclusion required owner approval. While pending, kept out of ledger and marked pending in PR; corrected rationale in §5 (withdrew wrong "unrepresentable in types" claim). Remaining 8 cases proceeded. |

## 9. Re-review responses (2026-11-26, conditional approval)

Responses to new findings N1 to N4 from re-review (`pr238-design-rereview.md`, verdict: conditional approval). N1 and N2 were applied before the first implementation commit; N3 and N4 were noted in §2.4 as implementation constraints.

| ID | Finding | Action |
|:---|:---|:---|
| N1 (Medium) | Mailbox capacity does not fall back to dispatcher in upstream; 3-stage fallback applies only to stash capacity | **Fixed.** Split B5 and §2.2 so only stash capacity falls back (mailbox -> dispatcher -> default), while mailbox capacity uses the mailbox definition if named (defaulting to unlimited) and dispatcher only when no mailbox is named. Added unit-test case: bounded dispatcher (cap 10) + mailbox defining only stash 20. |
| N2 (Low) | `#[derive(Copy)]` on `FunctionRef` fails to compile (`E0204`) | **Fixed.** Removed `Copy` derive and corrected the "core value" sentence (§2.4). |
| N3 (Low) | Post-removal `FunctionRef` routing implementation (no hot-path lock) | **Noted for implementation** (§2.4): branch on atomic `open` flag and forward via dead-letters handle captured at creation, with no lock. |
| N4 (Low) | Detecting when to override `Terminated` sender | **Noted for implementation** (§2.4): check whether the watcher is in the function-ref registry rather than branching on `enqueue_to`. |

## 10. Re-re-review responses (2026-11-26, conditional approval)

Responses to re-re-review (`pr238-design-rereview2.md`, verdict: conditional approval). Fixed Medium 1 and Medium 2, and documented Low items including Low 2 in the goal doc (owner decision, 2026-11-26).

| ID | Finding | Action |
|:---|:---|:---|
| Medium 1 | `DeadLetter` recipient for stopped `FunctionRef` differed from upstream | **Fixed.** Closed `FunctionRef` boundary forwards raw unwrapped message to `deadLetters` so `route_at_dead_letters` sets `recipient` = `deadLetters` itself. Updated 2 regression tests and model-test `DeadLetter` classification (§2.3). |
| Medium 2 | Design did not reflect reusing #191's `DeadLetter` | **Fixed (docs only).** Updated §2.2 table and §2.3 to #191's types and path and added this section. Added a note to #191 design D1 that `add_function_ref` `FunctionRef`s emit dead letters. Updated `function_ref` passing count in goal doc to 11 passing. |
| Low 1 | `alias_mailbox` exists in neither design nor upstream | **Fixed.** Removed `alias_mailbox` and mailbox alias table; upstream aliases dispatchers only and reads mailboxes directly via `getConfig(id)`. |
| Low 2 | M7 and H2 fidelity decisions missing from goal doc | **Documented.** Added M7 (removing another cell's `FunctionRef` panics per upstream `require`) and H2 (unknown names stay unlimited; tracked as known divergence in issue #247) to the goal doc's known-divergences section. |
| Low 3 | Deduplicating double notifications dropped M5 sender | **Fixed.** When a watcher appears in both tables, kept the function-ref notification (`sender` = terminated target) and added sender check to regression tests. Added `watchByRefDelivery` state and run to Quint. |
| Low 4 | Post-removal "other cell's `FunctionRef`" check relied on registry | **Fixed.** Changed `remove_function_ref` to compare against parent path per upstream `require`, so removing another cell's ref panics even after it was removed. |
| Low 5 | `actor_capacities` grew on every spawn and was scanned on every `try_stash` even without `DispatchSettings` | **Partially fixed.** Omitted entries when both capacities are unlimited so unbounded systems keep an empty table. Moving capacities onto cells is deferred to #234 when per-actor mailboxes land. |
| Decision item 1 (E2) | Normal `tell` overflow on bounded mailboxes | **Deferred past #192 (owner decision, 2026-11-26).** Recorded as a known divergence in goal doc and tracked in issue #246 for #234; not closed as "won't port" and not placed in `cases.excluded`. |
| Decision item 2 (H2) | Unknown dispatcher/mailbox names remain unlimited | **Deferred past #192 (owner decision, 2026-11-26).** Kept temporarily for compatibility, documented in known divergences, tracked in issue #247, and not placed in `cases.excluded`. |
