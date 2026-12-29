/-! Specification of built-in dispatchers (`internal-dispatcher`,
`default-blocking-io-dispatcher`) and parent dispatcher inheritance (`..`),
translated from `crates/actor/kernel/specs/interface/dispatcher_inheritance_contract.qnt`
and Pekko v2.0.0 (`Dispatchers.scala:65-77, 136`, `reference.conf:638-676`,
`Deployer.scala:36`, `ActorRefProvider.scala:574, 686-709`, Issue #1511). -/

namespace DispatcherResolution.Spec

/-- Classified dispatcher reference. -/
inductive DRef | notGiven | sameAsParent | defaultDisp | internalDisp | blockingIo | custom
  deriving DecidableEq, Repr

/-- Source selected for an actor's dispatcher. -/
inductive Selection | fromDeploy | fromParent | fromProps | useDefault
  deriving DecidableEq, Repr

/-- Pure verification verdict with built-in default throughput. -/
inductive Verdict
  | configured (throughput : Nat)
  | notConfigured
  deriving DecidableEq, Repr

/-- Direct translation of `ActorRefProvider.scala:692-709`. -/
def resolveForActor (hasDeploy : Bool) (deploy props : DRef) : Selection :=
  if hasDeploy then
    match deploy with
    | .notGiven => .fromProps
    | .sameAsParent => .fromParent
    | _ => .fromDeploy
  else if props == .sameAsParent then
    .fromParent
  else
    .fromProps

/-- Direct translation of `ActorRefProvider.scala:574`. -/
def resolveForUserGuardian (props : DRef) : Selection :=
  if props == .sameAsParent then .useDefault else .fromProps

/-- Direct translation of resolving the effective `DRef` from a `Selection`. -/
def resolveInherited (sel : Selection) (deploy props parent : DRef) : DRef :=
  match sel with
  | .fromDeploy => deploy
  | .fromParent =>
    match parent with
    | .notGiven | .sameAsParent => .defaultDisp
    | other => other
  | .fromProps =>
    match props with
    | .notGiven => .defaultDisp
    | other => other
  | .useDefault => .defaultDisp

/-- Direct translation of `Dispatchers.scala:65-77`, `reference.conf:638-676`. -/
def verify (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp | .internalDisp => .configured 5
  | .blockingIo => .configured 1
  | .sameAsParent => .notConfigured
  | .custom => if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 1: rejects `internal-dispatcher` and `default-blocking-io-dispatcher`
when not explicitly registered (pre-#1511 behavior). -/
def mutantMissingBuiltins (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp => .configured 5
  | .sameAsParent => .notConfigured
  | .internalDisp | .blockingIo | .custom =>
    if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 2: gives `default-blocking-io-dispatcher` throughput 5 instead of 1. -/
def mutantWrongBlockingThroughput (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp | .internalDisp | .blockingIo => .configured 5
  | .sameAsParent => .notConfigured
  | .custom => if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 3: ignores `..` in `Props` when no deployment exists. -/
def mutantIgnoresParentInheritance (hasDeploy : Bool) (deploy _props : DRef) : Selection :=
  if hasDeploy then
    match deploy with
    | .notGiven => .fromProps
    | _ => .fromDeploy
  else
    .fromProps

/-- Domain dispatcher kind tag, translated from `crates/actor/kernel/specs/interface/default_pinned_dispatcher_contract.qnt`
(`Dispatchers.scala:270`, Issue #1566). -/
inductive KindTag | defaultKind | forkJoin | pinned | balancing | manual | callingThread
  deriving DecidableEq, Repr

/-- Actor executor placement mode, translated from `crates/actor/kernel/specs/interface/default_pinned_dispatcher_contract.qnt`
(Issue #1566). -/
inductive Placement | sharedPoolSlot | dedicatedPinnedExecutor | manual
  deriving DecidableEq, Repr

/-- Direct translation of `default_pinned_dispatcher.qnt::kindAfterRegistration`
(verified under `purePolicyConsistency` and `reregisterBalancingShared` / `reregisterDefaultShared`). -/
def kindAfterRegistration (isDefaultId : Bool) (existing : Option KindTag) (pinned : Bool) : KindTag :=
  if pinned then
    .pinned
  else
    match existing with
    | none | some .pinned => if isDefaultId then .defaultKind else .forkJoin
    | some other => other

/-- Direct translation of `default_pinned_dispatcher.qnt::resolveKind`
(verified under `kindMatchesRegistration`, `purePolicyConsistency`, and `queryUnregisteredCustom`). -/
def resolveKind (isDefaultId isBuiltinNonDefault : Bool) (configured : Option KindTag) : Option KindTag :=
  match configured with
  | some k => some k
  | none =>
    if isDefaultId then some .defaultKind
    else if isBuiltinNonDefault then some .forkJoin
    else none

/-- `default_pinned_dispatcher.qnt::allowsBootstrapOverride`
(verified under `kindMatchesRegistration` and `configureDefaultPinned` / `configureAliasedPinned`)
for a dispatcher on the `default-executor`. A dispatcher that names another executor never takes the
context: `default_executor_context_contract.qnt::configured` (`AbstractDispatcher.scala:441-446, 602-624`). -/
def allowsBootstrapOverride (isDefaultId hasShared hasPinned namesExecutor : Bool) : Bool :=
  !namesExecutor && !hasPinned && (isDefaultId || !hasShared)

/-- `executor` of a dispatcher section, `default_executor_context_contract.qnt::Section`. -/
inductive Section | namesNone | namesDefaultExecutor | namesForkJoin
  deriving DecidableEq, Repr

/-- What a system was given, and what makes its other executors,
`default_executor_context_contract.qnt::Host`. -/
inductive Host | withoutContext | withContext | withRegisteredDefault | withoutThreads
  deriving DecidableEq, Repr

/-- Whether the system was given an execution context. -/
def Host.hasContext (host : Host) : Bool := host != .withoutContext

/-- Whether something makes the executors other than the given context. -/
def Host.hasThreads (host : Host) : Bool := host != .withoutThreads

/-- Where the actors of a dispatcher run, or that it cannot be configured,
`default_executor_context_contract.qnt::Place`. -/
inductive ExecutorPlace | givenContext | ownThreads | refused
  deriving DecidableEq, Repr

/-- `default_executor_context_contract.qnt::merged` (`Dispatchers.scala:218-232`). -/
def mergedSection (own fallback : Section) : Section :=
  if own = .namesNone then fallback else own

/-- `default_executor_context_contract.qnt::sectionOf`: a dispatcher falls back to the default one,
whose `executor` is `default-executor` in the reference configuration (`reference.conf:388`). -/
def sectionOf (own ofDefault : Section) : Section :=
  mergedSection own (mergedSection ofDefault .namesDefaultExecutor)

/-- `default_executor_context_contract.qnt::configured` for a dispatcher without a registered
configurator, on the section that `sectionOf` gives: the `default-executor` is the given context
(`AbstractDispatcher.scala:441-446, 607-620`), and an executor that nothing makes is an error
(`AbstractDispatcher.scala:426-438`). -/
def configured (hasContext hasThreads : Bool) (merged : Section) : ExecutorPlace :=
  if hasContext && merged = .namesDefaultExecutor then .givenContext
  else if hasThreads then .ownThreads
  else .refused

/-- The factory at a place. A refused dispatcher has none. -/
def ExecutorPlace.factory {T : Type} (place : ExecutorPlace) (own bootstrap : Option T) : Option T :=
  match place with
  | .givenContext => bootstrap
  | .ownThreads => own
  | .refused => none

/-- Negative-control mutant (`mutantTellFallsBackToTheContext` and `mutantTellStartsOnTheContext`):
an executor that nothing makes is replaced by the context. -/
def mutantFallsBackToTheContext (hasContext hasThreads : Bool) (merged : Section) : ExecutorPlace :=
  match configured hasContext hasThreads merged with
  | .refused => if hasContext then .givenContext else .refused
  | place => place

/-- Negative-control mutant (`mutantTellFollowsTheRegistration`): the context is gone for every
dispatcher when the default one may not take it. -/
def mutantFollowsTheDefault (defaultTakesIt hasContext hasThreads : Bool) (merged : Section) : ExecutorPlace :=
  configured (defaultTakesIt && hasContext) hasThreads merged

/-- Negative-control mutant (`mutantTellIgnoresTheExecutor`): the default dispatcher takes the context
whichever executor it names. -/
def mutantIgnoresNamedExecutor (isDefaultId hasShared hasPinned _namesExecutor : Bool) : Bool :=
  !hasPinned && (isDefaultId || !hasShared)

/-- Direct translation of `default_pinned_dispatcher.qnt::actorPlacement`
(verified under `pinnedDefaultActorsHaveDedicatedDistinctSlots`, `purePolicyConsistency`,
and `evaluateReregisteredSharedPlacement`). -/
def actorPlacement (hasShared hasPinned : Bool) : Placement :=
  if hasShared then .sharedPoolSlot
  else if hasPinned then .dedicatedPinnedExecutor
  else .manual

/-- Negative-control mutant 4 (pre-#1566, `bugDefaultKindAlwaysDefault`):
`kind_of(default_id)` always returns `Default`. -/
def mutantDefaultKindAlwaysDefault (isDefaultId isBuiltinNonDefault : Bool)
    (configured : Option KindTag) : Option KindTag :=
  if isDefaultId then some .defaultKind
  else
    match configured with
    | some k => some k
    | none => if isBuiltinNonDefault then some .forkJoin else none

/-- Negative-control mutant 5 (pre-#1566, `bugDeadLetterNotPinned`):
`default_place()` only checks shared pool slots. -/
def mutantDefaultPlaceSharedOnly (hasShared _hasPinned : Bool) : Placement :=
  if hasShared then .sharedPoolSlot else .manual

/-- Negative-control mutant 6 (`bugBalancingOverwrittenToForkJoin`):
re-registering an existing `Balancing` dispatcher as shared overwrites it with `ForkJoin`. -/
def mutantBalancingOverwrittenToForkJoin (isDefaultId : Bool) (_existing : Option KindTag)
    (pinned : Bool) : KindTag :=
  if pinned then .pinned
  else if isDefaultId then .defaultKind
  else .forkJoin

/-- Fallback throughput precedence for config-only and `pool-dispatcher` sections,
translated from `crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt`
(`Dispatchers.scala:218-232`, Issue #88). -/
def resolveFallbackThroughput (own builtin defaultOwn defaultRegistered : Option Nat)
    (manualDefault : Nat) : Nat :=
  match own with
  | some v => v
  | none =>
    match builtin with
    | some v => v
    | none =>
      match defaultOwn with
      | some v => v
      | none =>
        match defaultRegistered with
        | some v => v
        | none => manualDefault

/-- Negative-control mutant 7 (pre-#88, `ignores_own_executor_settings`):
ignores the dispatcher's own configured throughput and falls back directly to
built-in / default throughput. -/
def mutantIgnoresOwnThroughput (_own builtin defaultOwn defaultRegistered : Option Nat)
    (manualDefault : Nat) : Nat :=
  resolveFallbackThroughput none builtin defaultOwn defaultRegistered manualDefault

/-- `Section` of `crates/actor/kernel/specs/interface/mailbox_throughput_deadline_contract.qnt`
(Issue #2397): what the section of a dispatcher says about `throughput-deadline-time`. -/
inductive DeadlineSection | unset | zero | positive
  deriving DecidableEq, Repr

/-- `hasDeadline` of `mailbox_throughput_deadline_contract.qnt`: whether a run of the
dispatcher has a deadline, from its own section and the one of the default dispatcher. -/
def hasDeadline (own inherited : DeadlineSection) : Bool :=
  if own = .unset then inherited = .positive else own = .positive

/-- The section that a configured time in nanoseconds stands for. The contract counts in
whole milliseconds, so a time that has none of them is its `Zero`
(`AbstractDispatcher.scala:372`). -/
def deadlineSection : Option Nat → DeadlineSection
  | none => .unset
  | some nanos => if nanos / 1000000 = 0 then .zero else .positive

/-- Negative-control mutant (`mutantZeroIsNotASetting` of
`mailbox_throughput_deadline_contract.qnt`): a time of zero leaves the deadline of the
default dispatcher on. -/
def mutantZeroIsNotASetting (own inherited : DeadlineSection) : Bool :=
  if own = .positive then true else inherited = .positive

/-- What answers the lookup of a dispatcher id that has no section of its own
(`Dispatchers.scala:159-198`): a registered configurator, an alias of the user,
the alias of stream's `reference.conf:35`, or nothing. -/
inductive LookupSource | registered | userAlias | referenceAlias | notConfigured
  deriving DecidableEq, Repr

/-- The string value at an id in the loaded configuration: the user's value
replaces the one of `reference.conf`. Only
`pekko.stream.materializer.blocking-io-dispatcher` has a reference alias here
(stream `reference.conf:35`).

`targetKnown` is fraktor-added: Pekko's `reference.conf:653` always defines
`default-blocking-io-dispatcher`, while a fraktor table may not know it. The
reference alias then does not exist. -/
def configuredAlias (isStreamBlockingIo hasUserAlias targetKnown : Bool) : Option LookupSource :=
  let user := if hasUserAlias then some LookupSource.userAlias else none
  let reference := if isStreamBlockingIo && targetKnown then some LookupSource.referenceAlias else none
  user.or reference

/-- Translation of `Dispatchers.lookupConfigurator` (`Dispatchers.scala:164, 171-180, 189, 196`):
a registered configurator is used first, then the value of the configuration,
and an id with neither is not configured. -/
def lookupSource (isStreamBlockingIo hasUserAlias isRegistered targetKnown : Bool) : LookupSource :=
  if isRegistered then .registered
  else (configuredAlias isStreamBlockingIo hasUserAlias targetKnown).getD .notConfigured

/-- Negative-control mutant 8 (`mutantIgnoresAlias` of
`crates/stream/kernel/specs/interface/blocking_io_dispatcher_contract.qnt`):
the reference alias wins over an alias of the user. -/
def mutantIgnoresUserAlias (isStreamBlockingIo _hasUserAlias isRegistered targetKnown : Bool) : LookupSource :=
  lookupSource isStreamBlockingIo false isRegistered targetKnown

/-- Negative-control mutant 9: the reference alias wins over a dispatcher
registered under the id. -/
def mutantIgnoresRegistration (isStreamBlockingIo hasUserAlias _isRegistered targetKnown : Bool) : LookupSource :=
  lookupSource isStreamBlockingIo hasUserAlias false targetKnown

/-- What the application says about a dispatcher: nothing about its kind, a kind,
or an executor whose registration gave it this kind. -/
inductive Claim | unnamed | named (kind : KindTag) | registered (kind : KindTag)
  deriving DecidableEq, Repr

/-- One of the two sides that may define a dispatcher. -/
inductive Side | application | fromModule
  deriving DecidableEq, Repr

/-- `Dispatchers.registerConfigurator` (`Dispatchers.scala:212-213`): `putIfAbsent`
keeps the first registration. The application registers before a module does. -/
def putIfAbsent (registrations : List Side) (side : Side) : List Side :=
  if registrations = [] then [side] else registrations

/-- The registration that `Dispatchers.lookupConfigurator` finds
(`Dispatchers.scala:159-160, 196`), translated from
`module_dispatchers_contract.qnt::started`. -/
def registeredBy (byApplication byModule : Bool) : Option Side :=
  let first := if byApplication then putIfAbsent [] .application else []
  (if byModule then putIfAbsent first .fromModule else first).head?

/-- Whether the claim comes with an executor of the application. -/
def Claim.registers : Claim → Bool
  | .registered _ => true
  | _ => false

/-- The kind that the claim names. -/
def Claim.kind : Claim → Option KindTag
  | .unnamed => none
  | .named kind | .registered kind => some kind

/-- `Config.withFallback` for one setting (`ActorSystem.scala:855-860`), translated
from `module_dispatchers_contract.qnt::firstSize`: the first of the two sections
that has a value gives it. -/
def withFallback {α : Type _} (own reference : Option α) : Option α :=
  [own, reference].findSome? id

/-- The shared registration that can become `Watched` in
`module_dispatchers_contract.qnt::registered` (`ActorModelSpec.scala:528-543`).
A pinned configurator returns a different instance per lookup (`Dispatchers.scala:395-404`). -/
def sharedReporter {T : Type} (registration : Option (Bool × T)) : Option T :=
  (registration.filter fun r => !r.1).map Prod.snd

/-- `calling_thread_dispatcher_model_contract.qnt::attachActor` counts registrations
on the calling-thread instance (`CallingThreadDispatcherModelSpec.scala:44-53`).
`module_dispatchers_contract.qnt::started` looks up registrations before configuration. -/
def callerReports (kind : Option KindTag) (hasRegistration : Bool) : Bool :=
  !hasRegistration && kind == some .callingThread

/-- Apply `module_dispatchers_contract.qnt::firstRegistrationWins` to the configurator
and `eachSettingHasItsSource` to its interceptor (`Dispatchers.scala:159-164, 212-213`,
`ActorSystem.scala:855-860`). A module offers a calling-thread interceptor. -/
def interceptorSource (own : Claim) (hasInterceptor : Bool) : Option Side :=
  let supplied := if hasInterceptor then some Side.application else none
  withFallback supplied (registeredBy own.registers true)

/-- The kind of the dispatcher when both sides are merged
(`Dispatchers.scala:159-196, 268-271`): the kind of the configuration, over which a
registration of the module goes when it is the one that is looked up. -/
def mergedKind (isDefaultId : Bool) (own : Claim) (reference : KindTag) (modulePinned : Option Bool) : KindTag :=
  let configured := (withFallback own.kind (some reference)).getD reference
  match registeredBy own.registers modulePinned.isSome, own.kind, modulePinned with
  | some .fromModule, some _, some pinned => kindAfterRegistration isDefaultId (some configured) pinned
  | _, _, _ => configured

/-- Negative-control mutant 10 (`mutantDropsModuleExecutor` of
`crates/actor/kernel/specs/interface/module_dispatchers_contract.qnt`): any kind that
the application names drops the executor of the module. -/
def mutantKeepsModuleExecutor (own : Claim) : Bool := own.kind.isNone

/-- Negative-control mutant 11 (`mutantPrefersModule`): the module goes ahead. -/
def mutantPrefersModule {α : Type _} (own reference : Option α) : Option α := withFallback reference own

/-- Capacity and queue requirements after `selectKind(limit)` in
`crates/actor/kernel/specs/boundary/single_consumer_mailbox_boundary.qnt`. -/
structure FifoMarkers where
  bounded : Bool
  acceptsUnbounded : Bool
  acceptsBounded : Bool
  rejectsSharing : Bool

def selectKind (limit : Bool) : FifoMarkers :=
  ⟨limit, !limit, limit, !limit⟩

end DispatcherResolution.Spec
