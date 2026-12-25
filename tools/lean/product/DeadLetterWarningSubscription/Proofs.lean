import DeadLetterWarningSubscription.Funs
import DeadLetterWarningSubscription.Spec

/-! Proofs of `EventFilterDecision` and `EventFilterSource`
(`crates/actor/kernel-domain/src/event/`, #1399), extracted by Aeneas into
`DeadLetterWarningSubscription.Funs`, against the Spec translated from
`crates/actor/testkit/specs/interface/dead_letter_warning_subscription_contract.qnt`:

| `dead_letter_warning_subscription.qnt` | theorem |
|---|---|
| `filterMatches` | `rust_filter_matches_refines` |
| `publishLogEventBugTypedMatchesNoCause` | `rust_typed_error_rejects_no_cause` |
| `publishLogEventBugTypedMatchesUnrelatedCause` | `rust_typed_error_rejects_unrelated_cause` |
| `publishLogEventBugNoCauseRejectsCause` | `rust_no_cause_error_accepts_typed_cause` |
| `publishLogEventBugWarningMatchesError` | `rust_classic_warning_rejects_error` |
| `directWarningsMatch`, `routedWarningsMatch` routing | `spec_stream_delegates_routed_dead_letters`, `standalone_sink_handles_routed_dead_letters`, `spec_stream_owns_own_dead_letter_output`, `spec_stream_accepts_and_counts_own_filters`, `stream_rejects_other_system_and_sink_filters`, `sink_accepts_all_but_counts_only_sink` |
| `invariant` (`init` and all `step` actions) | `init_preserves_invariant`, `start_preserves_invariant`, `publishDirect_preserves_invariant`, `publishRouted_preserves_invariant`, `armFilterKind_preserves_invariant`, `disarmFilter_preserves_invariant`, `publishLogEventKind_preserves_invariant`, `rust_publishLogEvent_preserves_invariant`, `stop_preserves_invariant`, `publishAfterStop_preserves_invariant` |

Informal argument:
1. For every `(f : FilterKind)` and `(e : EventKind)`, `rustFilterMatches f e` calls the extracted
   `EventFilterDecision.cause_name_matches` and `EventFilterDecision.matches_event` with the exact
   level/cause/source-text booleans computed by `EventFilter::apply_with_hierarchy` (and `false`
   when `f = noFilter` or `e = noEvent`). Exhaustive case split proves it equals
   `ok (Spec.filterMatches f e)`.
2. For `EventFilterSource`, case splits on `spec_stream : Option Std.I64` and `EventFilterSource`
   prove that a spec registry (`some uid`) delegates routed dead letters to the event stream, owns
   printing unfiltered dead-letter warnings for `uid`, and accepts and counts filters armed for
   `EventStream uid` while rejecting sink filters and other systems' filters.
3. Each transition of `dead_letter_warning_subscription.qnt` preserves all five conjuncts of
   `Spec.invariant`, and `rust_publishLogEvent_preserves_invariant` lifts that preservation directly
   through `rust_filter_matches_refines`.
-/

namespace DeadLetterWarningSubscription.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open event.event_filter_decision event.event_filter_source
open DeadLetterWarningSubscription.Spec

/-! ## Abstraction from `FilterKind` / `EventKind` to `EventFilterDecision` inputs -/

/-- Whether a `FilterKind` expects an `Error` log level. -/
def filterIsError : FilterKind → Bool
  | .classicError => true
  | .typedAnError => true
  | .noCauseError => true
  | .classicWarning => false
  | .noFilter => false

/-- Whether an `EventKind` is an `Error` log event. -/
def eventIsError : EventKind → Bool
  | .errorNoCause => true
  | .errorAnError => true
  | .errorAnotherError => true
  | .warningNoCause => false
  | .warningAnError => false
  | .noEvent => false

/-- Whether an `EventKind` is a `Warning` log event. -/
def eventIsWarning : EventKind → Bool
  | .warningNoCause => true
  | .warningAnError => true
  | _ => false

/-- Whether the filter level agrees with the event level. -/
def levelMatches (f : FilterKind) (e : EventKind) : Bool :=
  match f with
  | .noFilter => false
  | .classicError | .typedAnError | .noCauseError => eventIsError e
  | .classicWarning => eventIsWarning e

/-- Whether the filter restricts the error cause name (all three error filters in the spec do). -/
def filterHasCauseName : FilterKind → Bool
  | .classicError | .typedAnError | .noCauseError => true
  | .classicWarning | .noFilter => false

/-- Whether the filter names `Error.NoCause` (which matches any error cause). -/
def filterIsNoCause : FilterKind → Bool
  | .classicError | .noCauseError => true
  | .typedAnError | .classicWarning | .noFilter => false

/-- Whether the event's cause is an instance of the filter's named cause (`AnError`). -/
def causeIsInstance : FilterKind → EventKind → Bool
  | .typedAnError, .errorAnError => true
  | _, _ => false

/-- Runs the extracted Rust `EventFilterDecision` pipeline on `(f, e)` with matching source and
text (matching `FILTER_SOURCE` and unrestricted text in the spec). -/
def rustFilterMatches (f : FilterKind) (e : EventKind) : Result Bool := do
  if e == .noEvent then
    ok false
  else
    let causeOk ← EventFilterDecision.cause_name_matches
      (filterHasCauseName f) (filterIsNoCause f) (causeIsInstance f e)
    EventFilterDecision.matches_event
      (levelMatches f e) (filterIsError f) causeOk false true

/-! ## Refinement: extracted `EventFilterDecision` matches `Spec.filterMatches` -/

theorem rust_filter_matches_refines (f : FilterKind) (e : EventKind) :
    rustFilterMatches f e = ok (Spec.filterMatches f e) := by
  cases f <;> cases e <;>
    simp [rustFilterMatches, Spec.filterMatches,
      EventFilterDecision.cause_name_matches, EventFilterDecision.matches_event,
      filterHasCauseName, filterIsNoCause, causeIsInstance, levelMatches,
      filterIsError, eventIsError, eventIsWarning, bind_ok]

theorem rust_typed_error_rejects_no_cause :
    rustFilterMatches .typedAnError .errorNoCause = ok false :=
  rust_filter_matches_refines .typedAnError .errorNoCause

theorem rust_typed_error_rejects_unrelated_cause :
    rustFilterMatches .typedAnError .errorAnotherError = ok false :=
  rust_filter_matches_refines .typedAnError .errorAnotherError

theorem rust_no_cause_error_accepts_typed_cause :
    rustFilterMatches .noCauseError .errorAnError = ok true :=
  rust_filter_matches_refines .noCauseError .errorAnError

theorem rust_classic_warning_rejects_error :
    rustFilterMatches .classicWarning .errorNoCause = ok false :=
  rust_filter_matches_refines .classicWarning .errorNoCause

/-! ## Refinement: extracted `EventFilterSource` dead-letter routing and counting -/

theorem spec_stream_delegates_routed_dead_letters (uid : Std.I64) :
    EventFilterSource.handles_routed_dead_letters (some uid) = ok false := by
  unfold EventFilterSource.handles_routed_dead_letters
  simp [core.option.Option.is_none]

theorem standalone_sink_handles_routed_dead_letters :
    EventFilterSource.handles_routed_dead_letters none = ok true := by
  unfold EventFilterSource.handles_routed_dead_letters
  simp [core.option.Option.is_none]

theorem spec_stream_owns_own_dead_letter_output (uid : Std.I64) :
    EventFilterSource.owns_stream_dead_letter_output (some uid) uid = ok true := by
  unfold EventFilterSource.owns_stream_dead_letter_output
  simp

theorem standalone_sink_does_not_own_stream_output (uid : Std.I64) :
    EventFilterSource.owns_stream_dead_letter_output none uid = ok false := by
  rfl

theorem spec_stream_accepts_and_counts_own_filters (uid : Std.I64) :
    ∃ src,
      EventFilterSource.for_registry (some uid) = ok src ∧
      EventFilterSource.accepts_filter src src = ok true ∧
      EventFilterSource.counts_for src src = ok true := by
  refine ⟨EventFilterSource.EventStream uid, rfl, ?_, ?_⟩
  · unfold EventFilterSource.accepts_filter EventFilterSource.counts_for
    simp [bind_ok]
  · unfold EventFilterSource.counts_for
    simp

theorem stream_rejects_other_system_and_sink_filters (u1 u2 : Std.I64) :
    EventFilterSource.accepts_filter (EventFilterSource.EventStream u1) EventFilterSource.Sink = ok false ∧
    EventFilterSource.counts_for (EventFilterSource.EventStream u1) EventFilterSource.Sink = ok false ∧
    EventFilterSource.accepts_filter (EventFilterSource.EventStream u1) (EventFilterSource.EventStream u2) =
      ok (decide (u1 = u2)) := by
  refine ⟨?_, rfl, ?_⟩
  · unfold EventFilterSource.accepts_filter EventFilterSource.counts_for
    simp [bind_ok]
  · unfold EventFilterSource.accepts_filter EventFilterSource.counts_for
    simp [bind_ok]

theorem sink_accepts_all_but_counts_only_sink (armed : EventFilterSource) :
    EventFilterSource.accepts_filter EventFilterSource.Sink armed = ok true ∧
    (EventFilterSource.counts_for EventFilterSource.Sink armed = ok true ↔ armed = EventFilterSource.Sink) := by
  cases armed with
  | Sink =>
    refine ⟨?_, ?_⟩
    · unfold EventFilterSource.accepts_filter
      simp [bind_ok]
    · simp [EventFilterSource.counts_for]
  | EventStream uid =>
    refine ⟨?_, ?_⟩
    · unfold EventFilterSource.accepts_filter
      simp [bind_ok]
    · simp [EventFilterSource.counts_for]

/-! ## Invariant preservation across every action of `dead_letter_warning_subscription.qnt` -/

theorem init_preserves_invariant : Spec.invariant Spec.initState := by
  refine ⟨rfl, rfl, ?_, ?_, ?_⟩
  · simp [Spec.removedOnStop, Spec.initState]
  · intro hne
    exact absurd rfl hne
  · refine ⟨?_, ?_⟩
    · intro h
      exact absurd h Bool.false_ne_true
    · intro ⟨hne, _⟩
      exact absurd rfl hne

theorem start_preserves_invariant (s : Subscription)
    (hphase : s.phase = .beforeStart) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.start s) := by
  obtain ⟨hdir, hrou, hrem, hdec, hcnt⟩ := hinv
  have hremFalse : s.removed = false := by
    cases h : s.removed with
    | false => rfl
    | true =>
      have hst : s.phase = .stopped := hrem.mp h
      rw [hphase] at hst
      cases hst
  refine ⟨hdir, hrou, ?_, hdec, hcnt⟩
  simp [Spec.removedOnStop, Spec.start, hremFalse]

theorem publishDirect_preserves_invariant (s : Subscription) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.publishDirect s) := by
  obtain ⟨hdir, hrou, hrem, hdec, hcnt⟩ := hinv
  refine ⟨?_, hrou, hrem, hdec, hcnt⟩
  simp [Spec.directWarningsMatch, Spec.publishDirect]
  exact hdir

theorem publishRouted_preserves_invariant (s : Subscription) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.publishRouted s) := by
  obtain ⟨hdir, hrou, hrem, hdec, hcnt⟩ := hinv
  refine ⟨hdir, ?_, hrem, hdec, hcnt⟩
  simp [Spec.routedWarningsMatch, Spec.publishRouted]
  exact hrou

theorem armFilterKind_preserves_invariant (s : Subscription) (f : FilterKind)
    (hinv : Spec.invariant s) :
    Spec.invariant (Spec.armFilterKind s f) := by
  obtain ⟨hdir, hrou, hrem, _, _⟩ := hinv
  refine ⟨hdir, hrou, hrem, ?_, ?_⟩
  · intro hne
    exact absurd rfl hne
  · refine ⟨?_, ?_⟩
    · intro h
      exact absurd h Bool.false_ne_true
    · intro ⟨hne, _⟩
      exact absurd rfl hne

theorem disarmFilter_preserves_invariant (s : Subscription) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.disarmFilter s) := by
  obtain ⟨hdir, hrou, hrem, _, _⟩ := hinv
  refine ⟨hdir, hrou, hrem, ?_, ?_⟩
  · intro hne
    exact absurd rfl hne
  · refine ⟨?_, ?_⟩
    · intro h
      exact absurd h Bool.false_ne_true
    · intro ⟨hne, _⟩
      exact absurd rfl hne

theorem publishLogEventKind_preserves_invariant (s : Subscription) (e : EventKind)
    (hinv : Spec.invariant s) :
    Spec.invariant (Spec.publishLogEventKind s e) := by
  obtain ⟨hdir, hrou, hrem, _, _⟩ := hinv
  refine ⟨hdir, hrou, hrem, ?_, ?_⟩
  · intro _
    rfl
  · refine ⟨?_, ?_⟩
    · intro hmatched
      simp [Spec.publishLogEventKind] at hmatched ⊢
      simp [hmatched]
    · intro ⟨_, hnot⟩
      simp [Spec.publishLogEventKind] at hnot ⊢
      simp [hnot]

/-- Applying the extracted Rust `EventFilterDecision` to `publishLogEventKind` yields the
exact `Spec.publishLogEventKind` state and preserves `Spec.invariant`. -/
theorem rust_publishLogEvent_preserves_invariant (s : Subscription) (e : EventKind)
    (hinv : Spec.invariant s) :
    ∃ matched,
      rustFilterMatches s.activeFilter e = ok matched ∧
      let s' : Subscription :=
        { s with
          lastEvent := e
          lastMatched := matched
          filterMatched := if matched then s.filterMatched + 1 else s.filterMatched
          filterPassed := if matched then s.filterPassed else s.filterPassed + 1 }
      s' = Spec.publishLogEventKind s e ∧ Spec.invariant s' := by
  refine ⟨Spec.filterMatches s.activeFilter e, rust_filter_matches_refines s.activeFilter e, rfl,
    publishLogEventKind_preserves_invariant s e hinv⟩

theorem stop_preserves_invariant (s : Subscription) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.stop s) := by
  obtain ⟨hdir, hrou, _, hdec, hcnt⟩ := hinv
  refine ⟨hdir, hrou, ?_, hdec, hcnt⟩
  simp [Spec.removedOnStop, Spec.stop]

theorem publishAfterStop_preserves_invariant (s : Subscription) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.publishAfterStop s) :=
  hinv

end DeadLetterWarningSubscription.Proofs
