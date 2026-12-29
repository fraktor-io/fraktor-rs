import RestartHistory.Funs
import DispatcherResolution.Spec

/-! Proofs about `DispatcherSelection::{resolve_for_actor, resolve_for_user_guardian}` and
`DispatcherLookupVerdict::{is_builtin, resolve_inherited_ref, verify}`
(`crates/actor/domain/src/dispatch/`, Issue #1511), against the Spec
translated from `crates/actor/kernel/specs/interface/dispatcher_inheritance_contract.qnt`:

| `dispatcher_inheritance.qnt`         | theorem                                        |
|--------------------------------------|------------------------------------------------|
| `resolveForActor`                    | `resolve_for_actor_refines`                    |
| `resolveForUserGuardian`             | `resolve_for_user_guardian_refines`            |
| `resolveInherited`                   | `resolve_inherited_ref_refines`                |
| `verifyDispatcher`                   | `verify_refines`                               |
| `builtinsAlwaysConfigured`           | `builtins_always_configured`                   |
| `blockingIoThroughputIsOne`          | `blocking_io_throughput_is_one`                |
| `unexpandedSameAsParentRejected`     | `unexpanded_same_as_parent_rejected`           |
| `inheritedNeverUnexpanded`           | `inherited_from_parent_never_same_as_parent`   |
| `userGuardianNeverSameAsParent`      | `user_guardian_never_same_as_parent`           |
| `crates/actor/kernel/specs/boundary/single_consumer_mailbox_boundary.qnt` | |
| `selectKind` | `fifo_capacity_refines`, `fifo_unbounded_refines`, `fifo_sharing_refines` |
| `invariant` (queue markers) | `single_consumer_unbounded_markers`, `non_blocking_bounded_markers` |
| `default_pinned_dispatcher.qnt`      | `kind_after_registration_refines`              |
| `kindMatchesRegistration`            | `pinned_default_resolves_to_pinned`            |
| `kindMatchesRegistration`            | `reregister_shared_default_restores_default`   |
| `pinnedDefaultActorsHaveDedicated...`| `pinned_default_places_actors_dedicated`       |
| `bootstrapPresent` (pinned guard)    | `pinned_default_never_overridden_by_bootstrap` |
| `default_executor_context_contract.qnt` |                                             |
| `configured`                         | `named_executor_never_takes_the_context`, `default_executor_takes_the_context` |
| `sectionOf` / `configured`           | `fallback_factory_refines`, `fallback_factory_unavailable_iff` |
| `missingExecutorIsRefused`           | `missing_named_factory_is_an_error`, `refused_iff_nothing_makes_the_executor` |
| `defaultExecutorIsTheContext`        | `default_executor_takes_the_context_beside_any_default` |
| `mutantTellFallsBackToTheContext`, `mutantTellStartsOnTheContext` | `refutes_mutant_falls_back_to_the_context` |
| `mutantTellFollowsTheRegistration`   | `refutes_mutant_follows_the_default`           |
| `sectionOf`                          | `own_section_decides_the_place`                |
| `mutantTellIgnoresTheExecutor`       | `refutes_mutant_ignores_named_executor`        |
| `purePolicyConsistency` (Balancing)  | `balancing_preserved_on_shared_reregistration` |
| `purePolicyConsistency` (unreg)      | `unregistered_custom_resolves_to_none`         |
| `purePolicyConsistency` (coexist)    | `coexisting_shared_and_pinned_prefers_shared`  |
| `named_execution_context.qnt`        |                                                |
| `callingThreadPrecedence`            | `calling_thread_always_selects_calling_thread` |
| `explicitSlotPrecedence`             | `explicit_slot_precedes_fallbacks`             |
| `builtinFactoryPrecedence`           | `builtin_factory_precedes_default_factory`     |
| `selectExecutionContextTarget` / `pinnedRunsDedicated` | `pinned_non_default_without_slot_is_dedicated` |
| `dispatcher_interceptor.qnt`         |                                                |
| `registeredOnce`                     | `observer_begin_register_at_most_once`         |
| `noUnregisterBeforeRegisterEnds`     | `observer_unregister_never_before_register_finishes` |
| `closeDuringRegisterTest` (`exitRegister`) | `observer_unregister_during_register_defers_to_finish` |
| `unregisteredOnce`                   | `observer_done_never_unregisters_again`        |
| `unregisteredOnce` (failed spawn)    | `observer_failed_spawn_never_unregisters`      |
| `ObserverLifecycle` encoding         | `observer_lifecycle_u8_roundtrip`              |
| `crates/actor/kernel/specs/interface/calling_thread_dispatcher_model_contract.qnt` | |
| `attachActor`                        | `interceptor_target_refines`                   |
| `dispatcher_fallback_executor.qnt`   |                                                |
| `spawnBalancing` / `spawnPoolDispatcher` (#88) | `resolve_fallback_throughput_refines` |
| `spawnBalancing` / `spawnPoolDispatcher` (#88) | `own_throughput_precedes_default`     |
| `spawnPlainConfig` (#88)             | `builtin_throughput_precedes_default`          |
| `ignores_own_executor_settings` (#88)| `refutes_mutant_ignores_own_throughput`        |
| `mailbox_throughput_deadline_contract.qnt` (#2397) |                                  |
| `hasDeadline`                        | `resolve_throughput_deadline_refines`          |
| `hasDeadline` (`own == Unset`)       | `unset_throughput_deadline_is_inherited`       |
| `zeroIsNoDeadlineTest`               | `zero_throughput_deadline_turns_inherited_off` |
| `mutantZeroIsNotASetting`            | `refutes_mutant_zero_is_not_a_setting`         |
| `blocking_io_dispatcher_contract.qnt` (stream) |                                     |
| `poolForIoDispatcher` (#2790)        | `follows_builtin_blocking_io_alias_refines`    |
| `poolForIoDispatcher` (`BuiltinBlockingIo`) | `stream_blocking_io_follows_reference_alias` |
| `poolForIoDispatcher` (`CustomIo`)   | `user_alias_precedes_reference_alias`          |
| `Dispatchers.scala:164, 196`         | `registered_dispatcher_precedes_reference_alias` |
| stream `reference.conf:35`           | `other_ids_never_follow_reference_alias`       |
| `mutantIgnoresAlias` (#2790)         | `refutes_mutant_ignores_user_alias`            |
| `Dispatchers.scala:164, 196`         | `refutes_mutant_ignores_registration`          |
| `crates/actor/kernel/specs/interface/module_dispatchers_contract.qnt` (#3059) |       |
| `registered`, `started`              | `interceptor_target_refines`                   |
| `firstRegistrationWins`, `eachSettingHasItsSource` | `takes_module_interceptor_refines` |
| `firstRegistrationWins`              | `keeps_module_executor_refines`                |
| `refusesLostInterceptors`            | `only_an_application_executor_replaces_the_module` |
| `eachSettingHasItsSource`            | `first_given_refines`                          |
| `applicationNamesTheType`            | `named_kind_precedes_module_configuration`     |
| `started`                            | `merged_kind_refines`, `kept_module_executor_decides_pinning` |
| `mutantDropsModuleExecutor`          | `refutes_mutant_drops_module_executor`         |
| `mutantPrefersModule`                | `refutes_mutant_prefers_module`                |
-/

namespace DispatcherResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DispatcherResolution.Spec

abbrev RustRef := dispatch.dispatcher_ref.DispatcherRef
abbrev RustSel := dispatch.dispatcher_selection.DispatcherSelection
abbrev RustVerdict := dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict
abbrev RustKindTag := dispatch.dispatcher_kind_tag.DispatcherKindTag
abbrev RustPlacement := dispatch.actor_executor_placement.ActorExecutorPlacement

/-- Abstraction from Rust `DispatcherRef` to `Spec.DRef`. -/
def absRef : RustRef → DRef
  | .NotGiven => .notGiven
  | .SameAsParent => .sameAsParent
  | .Default => .defaultDisp
  | .Internal => .internalDisp
  | .BlockingIo => .blockingIo
  | .Custom => .custom

/-- Abstraction from Rust `DispatcherSelection` to `Spec.Selection`. -/
def absSel : RustSel → Selection
  | .FromDeploy => .fromDeploy
  | .FromParent => .fromParent
  | .FromProps => .fromProps
  | .UseDefault => .useDefault

/-- Abstraction from Rust `DispatcherLookupVerdict` to `Spec.Verdict`. -/
def absVerdict : RustVerdict → Verdict
  | .Configured t => .configured t.val
  | .NotConfigured => .notConfigured

/- Informal: exhaustive case split on `hasDeploy`, `deploy`, and `props` shows that
`DispatcherSelection::resolve_for_actor` is total and matches `Spec.resolveForActor`. -/
theorem resolve_for_actor_refines (hasDeploy : Bool) (deploy props : RustRef) :
    ∃ sel,
      dispatch.dispatcher_selection.DispatcherSelection.resolve_for_actor hasDeploy deploy props = ok sel ∧
      absSel sel = resolveForActor hasDeploy (absRef deploy) (absRef props) := by
  cases hasDeploy <;> cases deploy <;> cases props <;>
    simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_actor, absSel, absRef, resolveForActor]

/- Informal: case split on `props` shows that `DispatcherSelection::resolve_for_user_guardian`
is total and matches `Spec.resolveForUserGuardian`. -/
theorem resolve_for_user_guardian_refines (props : RustRef) :
    ∃ sel,
      dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian props = ok sel ∧
      absSel sel = resolveForUserGuardian (absRef props) := by
  cases props <;>
    simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian, absSel, absRef,
      resolveForUserGuardian]

/- Informal: exhaustive case split on `sel`, `deploy`, `props`, and `parent` shows that
`DispatcherLookupVerdict::resolve_inherited_ref` matches `Spec.resolveInherited`. -/
theorem resolve_inherited_ref_refines (sel : RustSel) (deploy props parent : RustRef) :
    ∃ out,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.resolve_inherited_ref sel deploy props parent = ok out ∧
      absRef out = resolveInherited (absSel sel) (absRef deploy) (absRef props) (absRef parent) := by
  cases sel <;> cases deploy <;> cases props <;> cases parent <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split on `d` and `isRegistered` shows that
`DispatcherLookupVerdict::verify` matches `Spec.verify` (including exact throughputs 5 and 1). -/
theorem verify_refines (d : RustRef) (isRegistered : Bool) :
    ∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify d isRegistered = ok v ∧
      absVerdict v = verify (absRef d) isRegistered := by
  cases d <;> cases isRegistered <;>
    exact ⟨_, rfl, by
      simp [absVerdict, absRef, verify,
        dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT,
        dispatch.dispatcher_lookup_verdict.BLOCKING_IO_THROUGHPUT]⟩

/- Informal: built-in dispatchers (`Default`, `Internal`, `BlockingIo`, `NotGiven`) are
always configured even when `isRegistered = false`. -/
theorem builtins_always_configured (d : RustRef) (isRegistered : Bool)
    (h : dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.is_builtin d = ok true) :
    ∃ t, dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify d isRegistered = ok (.Configured t) := by
  cases d <;> cases isRegistered <;> simp_all [
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.is_builtin,
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify]

/- Informal: `default-blocking-io-dispatcher` always verifies as `Configured 1`. -/
theorem blocking_io_throughput_is_one (isRegistered : Bool) :
    ∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .BlockingIo isRegistered = ok v ∧
      absVerdict v = .configured 1 := by
  cases isRegistered <;>
    exact ⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.BLOCKING_IO_THROUGHPUT]⟩

/- Informal: `internal-dispatcher` and `default-dispatcher` always verify as `Configured 5`. -/
theorem internal_and_default_throughput_is_five (isRegistered : Bool) :
    (∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .Internal isRegistered = ok v ∧
      absVerdict v = .configured 5) ∧
    (∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .Default isRegistered = ok v ∧
      absVerdict v = .configured 5) := by
  cases isRegistered <;>
    exact ⟨⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT]⟩,
      ⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT]⟩⟩

/- Informal: an unexpanded `..` (`SameAsParent`) is always rejected as `NotConfigured`,
even if `isRegistered = true`. -/
theorem unexpanded_same_as_parent_rejected (isRegistered : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .SameAsParent isRegistered = ok .NotConfigured := by
  cases isRegistered <;> rfl

/- Informal: inheriting from any parent never produces `SameAsParent`. -/
theorem inherited_from_parent_never_same_as_parent (deploy props parent : RustRef) :
    ∃ out,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.resolve_inherited_ref .FromParent deploy props parent = ok out ∧
      out ≠ .SameAsParent := by
  cases parent <;> exact ⟨_, rfl, by simp⟩

/- Informal: a user-provided guardian with `..` resolves to `UseDefault` and never `SameAsParent`. -/
theorem user_guardian_never_same_as_parent :
    dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian .SameAsParent = ok .UseDefault := by
  simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian]

/- Informal: negative-control witnesses refute all three broken mutants. -/
theorem refutes_mutant_missing_builtins :
    verify .internalDisp false ≠ mutantMissingBuiltins .internalDisp false ∧
    verify .blockingIo false ≠ mutantMissingBuiltins .blockingIo false := by
  decide

theorem refutes_mutant_wrong_blocking_throughput :
    verify .blockingIo false ≠ mutantWrongBlockingThroughput .blockingIo false := by
  decide

theorem refutes_mutant_ignores_parent_inheritance :
    resolveForActor false .notGiven .sameAsParent ≠ mutantIgnoresParentInheritance false .notGiven .sameAsParent ∧
    resolveForActor true .sameAsParent .custom ≠ mutantIgnoresParentInheritance true .sameAsParent .custom := by
  decide

/-- Abstraction from Rust `DispatcherKindTag` to `Spec.KindTag`. -/
def absKindTag : RustKindTag → KindTag
  | .Default => .defaultKind
  | .ForkJoin => .forkJoin
  | .Pinned => .pinned
  | .Balancing => .balancing
  | .Manual => .manual
  | .CallingThread => .callingThread

/-- Abstraction from Rust `ActorExecutorPlacement` to `Spec.Placement`. -/
def absPlacement : RustPlacement → Placement
  | .SharedPoolSlot => .sharedPoolSlot
  | .DedicatedPinnedExecutor => .dedicatedPinnedExecutor
  | .Manual => .manual

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::kind_after_registration`
matches `Spec.kindAfterRegistration`. -/
theorem kind_after_registration_refines (isDefault : Bool) (existing : Option RustKindTag) (pinned : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration isDefault existing pinned = ok out ∧
      absKindTag out = kindAfterRegistration isDefault (existing.map absKindTag) pinned := by
  cases isDefault <;> cases pinned <;> cases existing with
  | none => exact ⟨_, rfl, rfl⟩
  | some k => cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::resolve_kind`
matches `Spec.resolveKind`. -/
theorem resolve_kind_refines (isDefault isBuiltinNonDefault : Bool) (configured : Option RustKindTag) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind isDefault isBuiltinNonDefault configured = ok out ∧
      out.map absKindTag = resolveKind isDefault isBuiltinNonDefault (configured.map absKindTag) := by
  cases isDefault <;> cases isBuiltinNonDefault <;> cases configured with
  | none => exact ⟨_, rfl, rfl⟩
  | some k => cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::allows_bootstrap_override`
matches `Spec.allowsBootstrapOverride`. -/
theorem allows_bootstrap_override_refines (isDefault hasShared hasPinned namesExecutor : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override
        isDefault hasShared hasPinned namesExecutor = ok out ∧
      out = allowsBootstrapOverride isDefault hasShared hasPinned namesExecutor := by
  cases isDefault <;> cases hasShared <;> cases hasPinned <;> cases namesExecutor <;>
    simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override, allowsBootstrapOverride]

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::actor_placement`
matches `Spec.actorPlacement`. -/
theorem actor_placement_refines (hasShared hasPinned : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement hasShared hasPinned = ok out ∧
      absPlacement out = actorPlacement hasShared hasPinned := by
  cases hasShared <;> cases hasPinned <;> exact ⟨_, rfl, rfl⟩

/- Informal: registering `default_id` as pinned and querying `resolve_kind` always returns `some .Pinned`. -/
theorem pinned_default_resolves_to_pinned (existing : Option RustKindTag) :
    ∃ k,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration true existing true = ok k ∧
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind true false (some k) = ok (some .Pinned) := by
  cases existing with
  | none => exact ⟨.Pinned, rfl, rfl⟩
  | some tag => cases tag <;> exact ⟨.Pinned, rfl, rfl⟩

/- Informal: re-registering a pinned `default_id` as shared restores `Default` (not `ForkJoin`). -/
theorem reregister_shared_default_restores_default :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration true (some .Pinned) false =
      ok .Default := by
  rfl

/- Informal: a pinned default dispatcher is never overridden by `BootstrapSetup::default_execution_context`. -/
theorem pinned_default_never_overridden_by_bootstrap (isDefault hasShared namesExecutor : Bool) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override
      isDefault hasShared true namesExecutor = ok false := by
  cases isDefault <;> cases hasShared <;> cases namesExecutor <;> rfl

/- Informal: a dispatcher whose section names an executor other than the `default-executor` never runs
on the given context, whatever the setup registers (`AbstractDispatcher.scala:441-446`). -/
theorem named_executor_never_takes_the_context (isDefault hasShared hasPinned : Bool) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override
        isDefault hasShared hasPinned true = ok false ∧
      (∀ hasThreads, configured true hasThreads .namesForkJoin ≠ .givenContext) := by
  cases isDefault <;> cases hasShared <;> cases hasPinned <;>
    exact ⟨rfl, fun hasThreads => by cases hasThreads <;> decide⟩

/- Informal: for every section, a dispatcher without a registration of its own takes the given context
exactly when `configured` puts it there (`AbstractDispatcher.scala:607-620`). -/
theorem default_executor_takes_the_context (isDefault hasThreads : Bool) (own ofDefault : Section) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override
          isDefault false false (decide (sectionOf own ofDefault = .namesForkJoin)) = ok out ∧
      (out = true ↔ configured true hasThreads (sectionOf own ofDefault) = .givenContext) := by
  cases isDefault <;> cases hasThreads <;> cases own <;> cases ofDefault <;> simp [
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override,
    sectionOf, mergedSection, configured]

/-- The factory in the answer of `DefaultDispatcherPolicy::fallback_factory`. -/
def answered {T E : Type} : core.result.Result T E → Option T
  | .Ok factory => some factory
  | .Err _ => none

/- Informal: for each pair of dispatcher sections and each available provider, the answer is the
factory at the place that the Quint contract chooses, and an error exactly where it refuses. -/
theorem fallback_factory_refines {T : Type} (own ofDefault : Section) (threads context : Option T) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.fallback_factory
        (decide (sectionOf own ofDefault = .namesForkJoin)) threads context = ok out ∧
      answered out =
        (configured context.isSome threads.isSome (sectionOf own ofDefault)).factory threads context ∧
      (answered out = none ↔
        configured context.isSome threads.isSome (sectionOf own ofDefault) = .refused) := by
  cases own <;> cases ofDefault <;> cases threads <;> cases context <;>
    exact ⟨_, rfl, rfl, by simp [answered, configured, sectionOf, mergedSection]⟩

/- Informal: the answer is an error precisely when nothing makes the executors of the dispatcher and
the context is either not for it or absent (`AbstractDispatcher.scala:426-446`). -/
theorem fallback_factory_unavailable_iff {T : Type} (named : Bool) (threads context : Option T) :
    (∃ error, dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.fallback_factory named threads context =
        ok (.Err error)) ↔
      threads = none ∧ (named = true ∨ context = none) := by
  cases named <;> cases threads <;> cases context <;>
    simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.fallback_factory]

/- Informal: `Cannot instantiate ExecutorServiceConfigurator` (`AbstractDispatcher.scala:430-438`).
No context and no other input turns the missing executor of a named section into an answer. -/
theorem missing_named_factory_is_an_error {T : Type} (context : Option T) :
    ∃ error, dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.fallback_factory true none context =
      ok (.Err error) :=
  (fallback_factory_unavailable_iff true none context).mpr ⟨rfl, .inl rfl⟩

/- Informal: `configureExecutor` reads the section of the dispatcher alone
(`AbstractDispatcher.scala:441-446`), so one on the `default-executor` runs on the context for every
section of the default dispatcher and every factory, also where that one itself may not take the
context because it is pinned or registered (`Dispatchers.scala:212-213`). -/
theorem default_executor_takes_the_context_beside_any_default {T : Type}
    (isDefault hasShared hasPinned namesExecutor : Bool) (ofDefault : Section) (threads : Option T) (context : T) :
    ∃ defaultTakesIt,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override
          isDefault hasShared hasPinned namesExecutor = ok defaultTakesIt ∧
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.fallback_factory
          (decide (sectionOf .namesDefaultExecutor ofDefault = .namesForkJoin)) threads (some context) =
        ok (.Ok context) := by
  cases isDefault <;> cases hasShared <;> cases hasPinned <;> cases namesExecutor <;> cases ofDefault <;>
    exact ⟨_, rfl, rfl⟩

/- Informal: `missingExecutorIsRefused` and `onlyMissingExecutorsAreRefused` of the contract: a
dispatcher is refused exactly on a host without threads, when its section does not lead to the
context (`AbstractDispatcher.scala:426-446`). -/
theorem refused_iff_nothing_makes_the_executor (host : Host) (own ofDefault : Section) :
    configured host.hasContext host.hasThreads (sectionOf own ofDefault) = .refused ↔
      host = .withoutThreads ∧ sectionOf own ofDefault ≠ .namesDefaultExecutor := by
  cases host <;> cases own <;> cases ofDefault <;> decide

/- Informal: a section that names an executor decides the place alone, and one that names none leaves
it to the default dispatcher (`Dispatchers.scala:218-232`). -/
theorem own_section_decides_the_place (hasContext hasThreads : Bool) (own ofDefault : Section) :
    configured hasContext hasThreads (sectionOf own ofDefault) =
      if own = .namesNone then configured hasContext hasThreads (sectionOf .namesNone ofDefault)
      else configured hasContext hasThreads own := by
  cases own <;> cases ofDefault <;> cases hasContext <;> cases hasThreads <;> rfl

/- Informal: the silent fallback of #3567 moved a dispatcher that names a missing executor onto the
context, and nothing else tells it apart from the contract. -/
theorem refutes_mutant_falls_back_to_the_context (hasContext hasThreads : Bool) (merged : Section) :
    mutantFallsBackToTheContext hasContext hasThreads merged ≠ configured hasContext hasThreads merged ↔
      hasContext = true ∧ hasThreads = false ∧ merged ≠ .namesDefaultExecutor := by
  cases hasContext <;> cases hasThreads <;> cases merged <;> decide

/- Informal: the lost context of #3567 hit exactly the dispatchers on the `default-executor` beside a
default dispatcher that may not take the context. -/
theorem refutes_mutant_follows_the_default (defaultTakesIt hasContext hasThreads : Bool) (merged : Section) :
    mutantFollowsTheDefault defaultTakesIt hasContext hasThreads merged ≠ configured hasContext hasThreads merged ↔
      defaultTakesIt = false ∧ hasContext = true ∧ merged = .namesDefaultExecutor := by
  cases defaultTakesIt <;> cases hasContext <;> cases hasThreads <;> cases merged <;> decide

/- Informal: the kernel before the fix gave the context to a default dispatcher with a named executor. -/
theorem refutes_mutant_ignores_named_executor :
    allowsBootstrapOverride true false false true ≠ mutantIgnoresNamedExecutor true false false true := by
  decide

/- Informal: when default is pinned (not shared), actors and internal actors are placed on dedicated pinned executors. -/
theorem pinned_default_places_actors_dedicated :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement false true =
      ok .DedicatedPinnedExecutor := by
  rfl

/- Informal: negative-control witnesses refute the pre-#1566 mutants. -/
theorem refutes_mutant_default_kind_always_default :
    resolveKind true false (some .pinned) ≠ mutantDefaultKindAlwaysDefault true false (some .pinned) := by
  decide

theorem refutes_mutant_default_place_shared_only :
    actorPlacement false true ≠ mutantDefaultPlaceSharedOnly false true := by
  decide

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency` /
`reregisterBalancingShared`: re-registering an existing `Balancing` dispatcher as shared preserves `Balancing`. -/
theorem balancing_preserved_on_shared_reregistration :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration false (some .Balancing) false =
      ok .Balancing := by
  rfl

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency` /
`queryUnregisteredCustom`: an unregistered custom dispatcher ID resolves to `none`. -/
theorem unregistered_custom_resolves_to_none :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind false false none =
      ok none := by
  rfl

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency`:
when shared and pinned coexist, placement selects `SharedPoolSlot`. -/
theorem coexisting_shared_and_pinned_prefers_shared :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement true true =
      ok .SharedPoolSlot := by
  rfl

/- Informal: negative-control witness refutes `bugBalancingOverwrittenToForkJoin`. -/
theorem refutes_mutant_balancing_overwritten_to_fork_join :
    kindAfterRegistration false (some .balancing) false ≠
      mutantBalancingOverwrittenToForkJoin false (some .balancing) false := by
  decide

/- Informal: `CallingThread` always selects `CallingThread`, even when it is
the default dispatcher or also has an explicit pool slot registered (#1750). -/
theorem calling_thread_always_selects_calling_thread
    (isDefault hasSlot hasBuiltin hasDefault hasPool : Bool) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target
      (some .CallingThread) isDefault hasSlot hasBuiltin hasDefault hasPool =
      ok .CallingThread := by
  cases isDefault <;> cases hasSlot <;> cases hasBuiltin <;> cases hasDefault <;> cases hasPool <;>
    simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]

/- Informal: for a non-CallingThread, non-default dispatcher with an explicit
pool slot, `ExistingSlot` takes precedence over lazy fallbacks (#1750). -/
theorem explicit_slot_precedes_fallbacks
    (kind : Option RustKindTag) (hasBuiltin hasDefault hasPool : Bool)
    (hNotCalling : kind ≠ some .CallingThread) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target
      kind false true hasBuiltin hasDefault hasPool =
      ok .ExistingSlot := by
  cases kind with
  | none =>
    cases hasBuiltin <;> cases hasDefault <;> cases hasPool <;>
      simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]
  | some tag =>
    cases tag with
    | CallingThread => exact absurd rfl hNotCalling
    | Default | ForkJoin | Pinned | Balancing | Manual =>
      cases hasBuiltin <;> cases hasDefault <;> cases hasPool <;>
        simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]

/- Informal: for a non-default inheriting dispatcher without an explicit slot,
a boundary's dedicated built-in factory precedes the default factory (#1750). -/
theorem builtin_factory_precedes_default_factory
    (kind : Option RustKindTag) (hasDefault : Bool)
    (hInherits : kind ≠ some .CallingThread ∧ kind ≠ some .Pinned ∧ kind ≠ some .Manual) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target
      kind false false true hasDefault true =
      ok .BuiltinFallbackSlot := by
  cases kind with
  | none =>
    cases hasDefault <;>
      simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]
  | some tag =>
    cases tag with
    | CallingThread => exact absurd rfl hInherits.1
    | Pinned => exact absurd rfl hInherits.2.1
    | Manual => exact absurd rfl hInherits.2.2
    | Default | ForkJoin | Balancing =>
      cases hasDefault <;>
        simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]

/- Informal: a non-default pinned dispatcher without an explicit slot
selects `PinnedDedicated` (`named_execution_context.qnt::pinnedRunsDedicated`,
Pekko `PinnedDispatcherConfigurator.dispatcher()`, #154). -/
theorem pinned_non_default_without_slot_is_dedicated
    (hasBuiltin hasDefault hasPool : Bool) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target
      (some .Pinned) false false hasBuiltin hasDefault hasPool =
      ok .PinnedDedicated := by
  cases hasBuiltin <;> cases hasDefault <;> cases hasPool <;>
    simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.execution_context_target]

abbrev RustObserverLifecycle := dispatch.observer_lifecycle.ObserverLifecycle

/- Informal: `from_u8 (to_u8 s) = s` for every `ObserverLifecycle` state (#1750). -/
theorem observer_lifecycle_u8_roundtrip (s : RustObserverLifecycle) :
    (do
      let raw ← dispatch.observer_lifecycle.ObserverLifecycle.to_u8 s
      dispatch.observer_lifecycle.ObserverLifecycle.from_u8 raw) = ok s := by
  cases s <;>
    simp [dispatch.observer_lifecycle.ObserverLifecycle.to_u8,
      dispatch.observer_lifecycle.ObserverLifecycle.from_u8] <;>
    rfl

/- Informal: translated from `dispatcher_interceptor.qnt::registeredOnce`:
once `begin_register` claims registration and produces `next`, a second
`begin_register` on `next` returns `none` (#1750). -/
theorem observer_begin_register_at_most_once (s next : RustObserverLifecycle)
    (h : dispatch.observer_lifecycle.ObserverLifecycle.begin_register s = ok (some next)) :
    dispatch.observer_lifecycle.ObserverLifecycle.begin_register next = ok none := by
  cases s <;> simp [dispatch.observer_lifecycle.ObserverLifecycle.begin_register] at h <;>
    subst h <;> rfl

/- Informal: translated from `dispatcher_interceptor.qnt::noUnregisterBeforeRegisterEnds`:
`request_unregister` signals immediate unregistration (`true`) only when the
observer is already `Registered` (i.e. after `register` has completed) (#1750). -/
theorem observer_unregister_never_before_register_finishes (s next : RustObserverLifecycle)
    (h : dispatch.observer_lifecycle.ObserverLifecycle.request_unregister s = ok (next, true)) :
    s = .Registered ∧ next = .Done := by
  cases s <;> simp [dispatch.observer_lifecycle.ObserverLifecycle.request_unregister] at h
  exact ⟨rfl, h.symm⟩

/- Informal: translated from `dispatcher_interceptor.qnt::closeDuringRegisterTest` /
`exitRegister`: requesting `unregister` during `Registering` defers to
`UnregisterPending` without firing immediately, and `finish_register` then
transitions to `Done` and fires `unregister` (#1750). -/
theorem observer_unregister_during_register_defers_to_finish :
    dispatch.observer_lifecycle.ObserverLifecycle.request_unregister .Registering =
      ok (.UnregisterPending, false) ∧
    dispatch.observer_lifecycle.ObserverLifecycle.finish_register .UnregisterPending =
      ok (.Done, true) := by
  exact ⟨rfl, rfl⟩

/- Informal: translated from `dispatcher_interceptor.qnt::unregisteredOnce`:
once in `Done`, neither `request_unregister` nor `finish_register` fires
`unregister` again (#1750). -/
theorem observer_done_never_unregisters_again :
    dispatch.observer_lifecycle.ObserverLifecycle.request_unregister .Done = ok (.Done, false) ∧
    dispatch.observer_lifecycle.ObserverLifecycle.finish_register .Done = ok (.Done, false) := by
  exact ⟨rfl, rfl⟩

/- Informal: translated from `dispatcher_interceptor.qnt::unregisteredOnce` (failed spawn):
closing a `Pending` observer that never begins `register` transitions to
`ClosedBeforeRegister` without firing `unregister`, and stays silent on drop (#1750). -/
theorem observer_failed_spawn_never_unregisters :
    dispatch.observer_lifecycle.ObserverLifecycle.request_unregister .Pending =
      ok (.ClosedBeforeRegister, false) ∧
    dispatch.observer_lifecycle.ObserverLifecycle.request_unregister .ClosedBeforeRegister =
      ok (.ClosedBeforeRegister, false) := by
  exact ⟨rfl, rfl⟩

/- Informal: case split on the four `Option Std.U32` inputs shows that
`DefaultDispatcherPolicy::resolve_fallback_throughput` is total and matches
`Spec.resolveFallbackThroughput` (`dispatcher_fallback_executor.qnt`, #88). -/
theorem resolve_fallback_throughput_refines
    (own builtin defaultOwn defaultRegistered : Option Std.U32)
    (manualDefault : Std.U32) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_fallback_throughput
        own builtin defaultOwn defaultRegistered manualDefault = ok out ∧
      out.val = resolveFallbackThroughput
        (own.map (·.val)) (builtin.map (·.val))
        (defaultOwn.map (·.val)) (defaultRegistered.map (·.val)) manualDefault.val := by
  cases own <;> cases builtin <;> cases defaultOwn <;> cases defaultRegistered <;>
    exact ⟨_, rfl, rfl⟩

/- Informal: translated from `dispatcher_fallback_executor.qnt::spawnBalancing` /
`spawnPoolDispatcher`: when a dispatcher configures its own throughput, it always
wins ahead of built-in and default throughput (#88). -/
theorem own_throughput_precedes_default (v : Std.U32)
    (builtin defaultOwn defaultRegistered : Option Std.U32) (manualDefault : Std.U32) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_fallback_throughput
      (some v) builtin defaultOwn defaultRegistered manualDefault = ok v := by
  rfl

/- Informal: when no own throughput is configured, a built-in dispatcher's own
default throughput wins ahead of the system default dispatcher (#88). -/
theorem builtin_throughput_precedes_default (v : Std.U32)
    (defaultOwn defaultRegistered : Option Std.U32) (manualDefault : Std.U32) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_fallback_throughput
      none (some v) defaultOwn defaultRegistered manualDefault = ok v := by
  rfl

/- Informal: negative control for `ignores_own_executor_settings` (#88):
ignoring `own = some 11` when `defaultRegistered = some 5` disagrees with
`resolveFallbackThroughput`. -/
theorem refutes_mutant_ignores_own_throughput :
    mutantIgnoresOwnThroughput (some 11) none none (some 5) 5 ≠
      resolveFallbackThroughput (some 11) none none (some 5) 5 := by
  decide

/-- The section of the contract that a configured `Duration` stands for. -/
def absDeadline (time : Option core.time.Duration) : DeadlineSection :=
  deadlineSection (time.map (·.toNanos))

/- Informal: the first time that is given is compared with one million nanoseconds. That is the
same as having at least one whole millisecond, so the time is returned exactly when the section it
came from is `Positive`. Every pair of durations is covered, without a hypothesis. -/
theorem resolve_throughput_deadline_refines (own defaultOwn : Option core.time.Duration) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline
        own defaultOwn = ok out ∧
      out.isSome = hasDeadline (absDeadline own) (absDeadline defaultOwn) ∧
      ∀ time, out = some time → own = some time ∨ (own = none ∧ defaultOwn = some time) := by
  cases own with
  | some time =>
    rcases Nat.lt_or_ge time.toNanos 1000000 with h | h
    · simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
        dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.MIN_THROUGHPUT_DEADLINE_NANOS,
        core.time.Duration.as_nanos, absDeadline, deadlineSection, hasDeadline, h, Nat.not_le.mpr h]
    · simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
        dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.MIN_THROUGHPUT_DEADLINE_NANOS,
        core.time.Duration.as_nanos, absDeadline, deadlineSection, hasDeadline, h, Nat.not_lt.mpr h]
  | none =>
    cases defaultOwn with
    | none =>
      simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
        absDeadline, deadlineSection, hasDeadline]
    | some time =>
      rcases Nat.lt_or_ge time.toNanos 1000000 with h | h
      · simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
          dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.MIN_THROUGHPUT_DEADLINE_NANOS,
          core.time.Duration.as_nanos, absDeadline, deadlineSection, hasDeadline, h, Nat.not_le.mpr h]
      · simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
          dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.MIN_THROUGHPUT_DEADLINE_NANOS,
          core.time.Duration.as_nanos, absDeadline, deadlineSection, hasDeadline, h, Nat.not_lt.mpr h]

/- Informal: a section without a time gives the same as the section of the default dispatcher. -/
theorem unset_throughput_deadline_is_inherited (defaultOwn : Option core.time.Duration) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline
      none defaultOwn =
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline
      defaultOwn none := by
  cases defaultOwn <;> rfl

/- Informal: `Duration::ZERO` is chosen because it is given, and it has no whole millisecond.
What the default dispatcher says does not matter. -/
theorem zero_throughput_deadline_turns_inherited_off (defaultOwn : Option core.time.Duration) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline
      (some core.time.Duration.ZERO) defaultOwn = ok none := by
  simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_throughput_deadline,
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.MIN_THROUGHPUT_DEADLINE_NANOS,
    core.time.Duration.as_nanos, core.time.Duration.toNanos, core.time.Duration.ZERO]

/- Informal: an own `Zero` in front of a `Positive` default separates the mutant. -/
theorem refutes_mutant_zero_is_not_a_setting :
    mutantZeroIsNotASetting .zero .positive ≠ hasDeadline .zero .positive := by
  decide

open dispatch.fifo_policy

/-- The two inputs to the extracted policy, indexed by the Quint selector. -/
def selectedFifo (limit : Bool) : FifoPolicy :=
  if limit then .Bounded else .SingleConsumerUnbounded

/- Split on the selected kind. Each extracted match returns successfully,
and the marker tests reduce to the corresponding fields of selectKind. -/
theorem fifo_capacity_refines (limit : Bool) :
    FifoPolicy.is_bounded (selectedFifo limit) = ok (selectKind limit).bounded ∧
    FifoPolicy.is_bounded (selectedFifo limit) = ok (selectKind limit).acceptsBounded := by
  cases limit <;> constructor <;> rfl

theorem fifo_unbounded_refines (limit : Bool) :
    FifoPolicy.accepts_unbounded (selectedFifo limit) = ok (selectKind limit).acceptsUnbounded := by
  cases limit <;>
    simp [selectedFifo, FifoPolicy.accepts_unbounded, FifoPolicy.is_bounded, selectKind]

theorem fifo_sharing_refines (limit : Bool) :
    FifoPolicy.supports_multiple_consumers (selectedFifo limit) = ok (!(selectKind limit).rejectsSharing) := by
  cases limit <;> rfl

/- Specialize the three judgments to each constructor so the two sides of
the sharing invariant are checked independently of the selector. -/
theorem single_consumer_unbounded_markers :
    FifoPolicy.is_bounded .SingleConsumerUnbounded = ok false ∧
    FifoPolicy.accepts_unbounded .SingleConsumerUnbounded = ok true ∧
    FifoPolicy.supports_multiple_consumers .SingleConsumerUnbounded = ok false :=
  ⟨(fifo_capacity_refines false).1, fifo_unbounded_refines false, fifo_sharing_refines false⟩

theorem non_blocking_bounded_markers :
    FifoPolicy.is_bounded .Bounded = ok true ∧
    FifoPolicy.accepts_unbounded .Bounded = ok false ∧
    FifoPolicy.supports_multiple_consumers .Bounded = ok true :=
  ⟨(fifo_capacity_refines true).1, fifo_unbounded_refines true, fifo_sharing_refines true⟩

/- Informal: over all 16 inputs, the extracted decision follows the built-in alias
exactly when Pekko's lookup is answered by the alias of stream's `reference.conf:35`. -/
theorem follows_builtin_blocking_io_alias_refines
    (isStream hasUserAlias isRegistered targetKnown : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.follows_builtin_blocking_io_alias
      isStream hasUserAlias isRegistered targetKnown =
      ok (decide (lookupSource isStream hasUserAlias isRegistered targetKnown = .referenceAlias)) := by
  cases isStream <;> cases hasUserAlias <;> cases isRegistered <;> cases targetKnown <;> rfl

/- Informal: with nothing configured or registered, the stream id leads to
`default-blocking-io-dispatcher` (stream `reference.conf:35`). -/
theorem stream_blocking_io_follows_reference_alias :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.follows_builtin_blocking_io_alias
      true false false true = ok true := by
  rfl

/- Informal: an alias of the user always replaces the one of `reference.conf`. -/
theorem user_alias_precedes_reference_alias (isStream isRegistered targetKnown : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.follows_builtin_blocking_io_alias
      isStream true isRegistered targetKnown = ok false := by
  cases isStream <;> cases isRegistered <;> cases targetKnown <;> rfl

/- Informal: a dispatcher registered under the id is used before any value of the
configuration (`Dispatchers.scala:164, 196`). -/
theorem registered_dispatcher_precedes_reference_alias (isStream hasUserAlias targetKnown : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.follows_builtin_blocking_io_alias
      isStream hasUserAlias true targetKnown = ok false := by
  cases isStream <;> cases hasUserAlias <;> cases targetKnown <;> rfl

/- Informal: no other id has this built-in alias. -/
theorem other_ids_never_follow_reference_alias (hasUserAlias isRegistered targetKnown : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.follows_builtin_blocking_io_alias
      false hasUserAlias isRegistered targetKnown = ok false := by
  cases hasUserAlias <;> cases isRegistered <;> cases targetKnown <;> rfl

/- Informal: negative-control witnesses refute the two broken precedences. -/
theorem refutes_mutant_ignores_user_alias :
    lookupSource true true false true ≠ mutantIgnoresUserAlias true true false true := by
  decide

theorem refutes_mutant_ignores_registration :
    lookupSource true false true true ≠ mutantIgnoresRegistration true false true true := by
  decide

abbrev RustClaim := dispatch.application_claim.ApplicationClaim

/-- Abstraction from Rust `ApplicationClaim` to `Spec.Claim`. -/
def absClaim : RustClaim → Claim
  | .Unnamed => .unnamed
  | .Named kind => .named (absKindTag kind)
  | .Registered kind => .registered (absKindTag kind)

/- Informal: a shared registration must receive the very slot supplied by its caller.
Without a registration only the calling-thread instance can report. Refusal is
equivalent to the absence of both reporters, including for a pinned registration. -/
theorem interceptor_target_refines {T : Type} (kind : Option RustKindTag) (registration : Option (Bool × T)) :
    ∃ target,
      dispatch.interceptor_target.InterceptorTarget.select kind registration = ok target ∧
      (∀ slot, target = .Shared slot ↔ sharedReporter registration = some slot) ∧
      (target = .CallingThread ↔ callerReports (kind.map absKindTag) registration.isSome = true) ∧
      (target = .Refused ↔ sharedReporter registration = none ∧
        callerReports (kind.map absKindTag) registration.isSome = false) := by
  rcases registration with _ | ⟨pinned, slot⟩
  · rcases kind with _ | kind
    · simp [dispatch.interceptor_target.InterceptorTarget.select, sharedReporter, callerReports]
    · cases kind <;> simp [dispatch.interceptor_target.InterceptorTarget.select, sharedReporter, callerReports, absKindTag]
  · cases pinned <;> exact ⟨_, rfl, by simp [sharedReporter, callerReports]⟩

/- Informal: for each application claim, compare the winner of the first registration
and per-setting fallback with the decision to take the module's interceptor. -/
theorem takes_module_interceptor_refines (own : RustClaim) (hasInterceptor : Bool) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.takes_module_interceptor own hasInterceptor =
      ok (interceptorSource (absClaim own) hasInterceptor == some .fromModule) := by
  cases own <;> cases hasInterceptor <;>
    simp [dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.takes_module_interceptor,
      dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor, interceptorSource,
      withFallback, absClaim, Claim.registers, registeredBy, putIfAbsent]

/- Informal: the executor of the module counts exactly when its registration is the
one that `putIfAbsent` leaves for the lookup (`Dispatchers.scala:159-160, 212-213`). -/
theorem keeps_module_executor_refines (own : RustClaim) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor own =
      ok (registeredBy (absClaim own).registers true == some .fromModule) := by
  cases own <;>
    simp [dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor, absClaim, Claim.registers, registeredBy,
      putIfAbsent]

/- Informal: what the application merely configures never replaces what the module
registers, for every claim. -/
theorem only_an_application_executor_replaces_the_module (own : RustClaim) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor own = ok false ↔
      ∃ kind, own = .Registered kind := by
  cases own <;>
    simp [dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor]

/- Informal: exhaustive case split shows `ModuleDispatcherPolicy::merged_kind`
matches `Spec.mergedKind`. -/
theorem merged_kind_refines (isDefault : Bool) (own : RustClaim) (reference : RustKindTag)
    (modulePinned : Option Bool) :
    ∃ out,
      dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.merged_kind isDefault own reference modulePinned = ok out ∧
      absKindTag out = mergedKind isDefault (absClaim own) (absKindTag reference) modulePinned := by
  cases own with
  | Unnamed => cases modulePinned <;> exact ⟨_, rfl, rfl⟩
  | Registered kind => cases modulePinned <;> exact ⟨_, rfl, rfl⟩
  | Named kind =>
    cases modulePinned with
    | none => exact ⟨_, rfl, rfl⟩
    | some pinned => exact kind_after_registration_refines isDefault (some kind) pinned

/- Informal: a kind that the application names, with an executor or without one, goes
ahead of the configuration of the module (`ActorSystem.scala:855-860`). -/
theorem named_kind_precedes_module_configuration (isDefault : Bool) (kind reference : RustKindTag)
    (modulePinned : Option Bool) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.merged_kind isDefault (.Named kind) reference none = ok kind ∧
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.merged_kind isDefault (.Registered kind) reference modulePinned = ok kind :=
  ⟨rfl, rfl⟩

/- Informal: an executor of the module that stays makes the dispatcher pinned exactly
when it is a pinned one, whatever kind the application names, so that the kind and the
executor agree. -/
theorem kept_module_executor_decides_pinning (isDefault pinned : Bool) (kind reference : RustKindTag) :
    ∃ out,
      dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.merged_kind isDefault (.Named kind) reference (some pinned) = ok out ∧
      (out = .Pinned ↔ pinned = true) := by
  cases isDefault <;> cases pinned <;> cases kind <;> exact ⟨_, rfl, by simp⟩

/- Informal: a later module may name the kind exactly when neither side has named one. -/
theorem kind_open_iff_nobody_named_it (own : RustClaim) (isModuleOpen : Bool) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.is_kind_open own isModuleOpen =
      ok ((absClaim own).kind.isNone && isModuleOpen) := by
  cases own <;> cases isModuleOpen <;>
    simp [dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.is_kind_open, absClaim, Claim.kind]

/- Informal: one setting of any type comes from the first section that gives it. -/
theorem first_given_refines {T : Type} (copy : core.marker.Copy T) (own reference : Option T) :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.first_given copy own reference =
      ok (withFallback own reference) := by
  cases own <;> cases reference <;> rfl

/- Informal: negative-control witnesses refute the two broken precedences. -/
theorem refutes_mutant_drops_module_executor :
    dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor (.Named .ForkJoin) ≠
      ok (mutantKeepsModuleExecutor (absClaim (.Named .ForkJoin))) := by
  simp [dispatch.module_dispatcher_policy.ModuleDispatcherPolicy.keeps_module_executor, mutantKeepsModuleExecutor,
    absClaim, Claim.kind]

theorem refutes_mutant_prefers_module :
    withFallback (some 3) (some 5) ≠ mutantPrefersModule (some 3) (some 5) := by
  decide

end DispatcherResolution.Proofs
