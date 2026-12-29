/-!
The dead-letter warning subscription and event-filter state machine, translated from the Quint
model `crates/actor-testkit/bundle/specs/interface/dead_letter_warning_subscription_contract.qnt` (#1399), which is
checked by Quint Verify and replayed against `FraktorSpec` by
`crates/actor-testkit/bundle/src/fraktorspec/dead_letter_warning_subscription_mbt_test.rs`.

The Quint model follows Pekko v2.0.0:
* `TestEventListener.scala:564-580` (subscribing `TestEventListener` to `DeadLetter` and
  `LogEvent` on the event stream and warning on direct and routed dead letters)
* `TestEventListenerSpec.scala:23-71` (`EventFilter` matching for `ClassicError`, `TypedAnError`,
  `NoCauseError`, and `ClassicWarning`)

What is translated:

| `dead_letter_warning_subscription.qnt` | here |
|---|---|
| `Phase` (`BeforeStart \| Listening \| Stopped`) | `Phase` |
| `FilterKind` | `FilterKind` |
| `EventKind` | `EventKind` |
| `Subscription` | `Subscription` |
| `filterMatches` | `filterMatches` |
| `init`, `start`, `publishDirect`, `publishRouted`, `armFilterKind`, `disarmFilter`, `publishLogEventKind`, `stop`, `publishAfterStop` | functions of the same names |
| `directWarningsMatch`, `routedWarningsMatch`, `removedOnStop`, `filterDecisionMatchesSpec`, `filterCountsConsistent`, `invariant` | predicates of the same names |
-/

namespace DeadLetterWarningSubscription.Spec

/-- Listener lifecycle phase (`Phase` in `dead_letter_warning_subscription.qnt`). -/
inductive Phase where
  | beforeStart
  | listening
  | stopped
  deriving DecidableEq, Repr

/-- Armed filter kind (`FilterKind` in `dead_letter_warning_subscription.qnt`). -/
inductive FilterKind where
  | noFilter
  | classicError
  | typedAnError
  | noCauseError
  | classicWarning
  deriving DecidableEq, Repr

/-- Published log event kind (`EventKind` in `dead_letter_warning_subscription.qnt`). -/
inductive EventKind where
  | noEvent
  | errorNoCause
  | errorAnError
  | errorAnotherError
  | warningNoCause
  | warningAnError
  deriving DecidableEq, Repr

/-- Full state of the subscription and armed filter (`Subscription`). -/
structure Subscription where
  phase : Phase
  directSent : Nat
  routedSent : Nat
  directWarnings : Nat
  routedWarnings : Nat
  removed : Bool
  activeFilter : FilterKind
  lastEvent : EventKind
  lastMatched : Bool
  filterMatched : Nat
  filterPassed : Nat
  deriving DecidableEq, Repr

/-- Pure filter matching specification (`filterMatches`). -/
def filterMatches (f : FilterKind) (e : EventKind) : Bool :=
  match f with
  | .noFilter => false
  | .classicError =>
    match e with
    | .errorNoCause => true
    | .errorAnError => true
    | .errorAnotherError => true
    | .warningNoCause => false
    | .warningAnError => false
    | .noEvent => false
  | .typedAnError =>
    match e with
    | .errorAnError => true
    | _ => false
  | .noCauseError =>
    match e with
    | .errorNoCause => true
    | .errorAnError => true
    | .errorAnotherError => true
    | .warningNoCause => false
    | .warningAnError => false
    | .noEvent => false
  | .classicWarning =>
    match e with
    | .warningNoCause => true
    | .warningAnError => true
    | _ => false

/-- Initial state (`init`). -/
def initState : Subscription :=
  { phase := .beforeStart
    directSent := 0
    routedSent := 0
    directWarnings := 0
    routedWarnings := 0
    removed := false
    activeFilter := .noFilter
    lastEvent := .noEvent
    lastMatched := false
    filterMatched := 0
    filterPassed := 0 }

/-- Transition `start` (guard: `s.phase == BeforeStart`). -/
def start (s : Subscription) : Subscription :=
  { s with phase := .listening }

/-- Transition `publishDirect` (guard: `s.phase == Listening ∧ s.directSent < 3`). -/
def publishDirect (s : Subscription) : Subscription :=
  { s with
    directSent := s.directSent + 1
    directWarnings := s.directWarnings + 1 }

/-- Transition `publishRouted` (guard: `s.phase == Listening ∧ s.routedSent < 3`). -/
def publishRouted (s : Subscription) : Subscription :=
  { s with
    routedSent := s.routedSent + 1
    routedWarnings := s.routedWarnings + 1 }

/-- Transition `armFilterKind` (guard: `s.phase == Listening ∧ f ≠ NoFilter`). -/
def armFilterKind (s : Subscription) (f : FilterKind) : Subscription :=
  { s with
    activeFilter := f
    lastEvent := .noEvent
    lastMatched := false }

/-- Transition `disarmFilter` (guard: `s.phase == Listening ∧ s.activeFilter ≠ NoFilter`). -/
def disarmFilter (s : Subscription) : Subscription :=
  { s with
    activeFilter := .noFilter
    lastEvent := .noEvent
    lastMatched := false }

/-- Transition `publishLogEventKind` (guard: `s.phase == Listening ∧ e ≠ NoEvent`). -/
def publishLogEventKind (s : Subscription) (e : EventKind) : Subscription :=
  let matched := filterMatches s.activeFilter e
  { s with
    lastEvent := e
    lastMatched := matched
    filterMatched := if matched then s.filterMatched + 1 else s.filterMatched
    filterPassed := if matched then s.filterPassed else s.filterPassed + 1 }

/-- Transition `stop` (guard: `s.phase == Listening`). -/
def stop (s : Subscription) : Subscription :=
  { s with phase := .stopped, removed := true }

/-- Transition `publishAfterStop` (guard: `s.phase == Stopped`). -/
def publishAfterStop (s : Subscription) : Subscription :=
  s

/-- `directWarningsMatch`: direct dead-letter warnings equal direct publications. -/
def directWarningsMatch (s : Subscription) : Prop :=
  s.directWarnings = s.directSent

/-- `routedWarningsMatch`: routed dead-letter warnings equal routed publications. -/
def routedWarningsMatch (s : Subscription) : Prop :=
  s.routedWarnings = s.routedSent

/-- `removedOnStop`: the subscription is removed iff the listener is stopped. -/
def removedOnStop (s : Subscription) : Prop :=
  (s.removed = true) ↔ (s.phase = .stopped)

/-- `filterDecisionMatchesSpec`: the recorded match agrees with `filterMatches`. -/
def filterDecisionMatchesSpec (s : Subscription) : Prop :=
  s.lastEvent ≠ .noEvent → s.lastMatched = filterMatches s.activeFilter s.lastEvent

/-- `filterCountsConsistent`: match and pass counters stay consistent with the last decision. -/
def filterCountsConsistent (s : Subscription) : Prop :=
  (s.lastMatched = true → s.filterMatched > 0) ∧
  (s.lastEvent ≠ .noEvent ∧ s.lastMatched = false → s.filterPassed > 0)

/-- Full invariant (`invariant` in `dead_letter_warning_subscription.qnt`). -/
def invariant (s : Subscription) : Prop :=
  directWarningsMatch s ∧
  routedWarningsMatch s ∧
  removedOnStop s ∧
  filterDecisionMatchesSpec s ∧
  filterCountsConsistent s

end DeadLetterWarningSubscription.Spec
