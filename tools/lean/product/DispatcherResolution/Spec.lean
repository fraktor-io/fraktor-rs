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

/-- Direct translation of `default_pinned_dispatcher.qnt::allowsBootstrapOverride`
(verified under `kindMatchesRegistration` and `configureDefaultPinned` / `configureAliasedPinned`). -/
def allowsBootstrapOverride (isDefaultId hasShared hasPinned : Bool) : Bool :=
  if hasPinned then false
  else if isDefaultId then true
  else !hasShared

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
