/-
Proofs that the matching rule of `EventFilter` satisfies the invariants of
`crates/actor-testkit/bundle/specs/interface/event_filter_match_contract.qnt` (#1408, #3939):

| `event_filter_match.qnt`                | theorem                                        |
|-----------------------------------------|------------------------------------------------|
| `levelMustAgree`                        | `level_must_agree`                             |
| `causeTypeComesFirst`                   | `cause_type_comes_first`                       |
| `aClassAcceptsItselfAlone`              | `a_class_accepts_itself_alone`                 |
| `anAskTimeoutIsEachOfItsClasses`        | `an_ask_timeout_is_each_of_its_classes`        |
| `aParentAcceptsItsSubclassesAlone`      | `a_parent_accepts_its_subclasses_alone`        |
| `noStackTraceWithoutMessagesMatches`    | `no_stack_trace_without_messages_matches`      |
| `ordinaryCauseWithoutMessagesReadsNull` | `ordinary_cause_without_messages_reads_null`   |
| `missingMessageReadsAsNull`             | `missing_message_reads_as_null`                |
| `emptyIsNotMissing`                     | `empty_is_not_missing`                         |

The Rust matcher is checked against the same model step by step by the MBT replay
`event_filter_match_mbt_test.rs`; these theorems hold the model for every filter and
event, beyond the bounded runs of Quint Verify.
-/
import EventFilterMatch.Spec

namespace EventFilterMatch.Proofs

open EventFilterMatch.Spec

theorem rendered_missing : rendered .missing = .null := rfl

theorem textMatches_missing (filter : Filter) :
    textMatches filter .missing = textMatches filter .null := by
  unfold textMatches; rfl

theorem error_beq_warning : (Level.error == Level.warning) = false := by decide

theorem level_must_agree (filter : Filter) (event : Event) : LevelMustAgree filter event := by
  intro h
  unfold eventMatches at h
  simp only [Bool.and_eq_true, beq_iff_eq] at h
  exact h.1.1

theorem cause_type_comes_first (filter : Filter) (event : Event) : CauseTypeComesFirst filter event := by
  intro hError hCause
  unfold eventMatches
  simp [hError, hCause]

theorem a_class_accepts_itself_alone (filter : Filter) (event : Event) :
    AClassAcceptsItselfAlone filter event := by
  intro hError hMatches
  unfold eventMatches at hMatches
  simp only [hError, Bool.not_true, Bool.false_or, Bool.and_eq_true] at hMatches
  have hCause := hMatches.1.2
  refine ⟨?_, ?_, ?_, ?_⟩ <;> intro h <;> simpa [causeMatches, h] using hCause

theorem an_ask_timeout_is_each_of_its_classes (filter : Filter) (event : Event) :
    AnAskTimeoutIsEachOfItsClasses filter event := by
  intro hFilter hEvent hClass hCause hSource hText
  have hLevel : filter.level = event.level := by
    cases hf : filter.level <;> cases he : event.level <;> simp_all [isError]
  have hMatches : causeMatches filter event = true := by
    rcases hClass with h | h | h | h <;> simp [causeMatches, h, hCause, noStackTrace]
  unfold eventMatches
  simp [hLevel, hMatches, hSource, hText]

theorem a_parent_accepts_its_subclasses_alone (filter : Filter) (event : Event) :
    AParentAcceptsItsSubclassesAlone filter event := by
  intro hError hMatches
  unfold eventMatches at hMatches
  simp only [hError, Bool.not_true, Bool.false_or, Bool.and_eq_true] at hMatches
  have hCause := hMatches.1.2
  refine ⟨?_, ?_, ?_⟩ <;> intro h <;> cases hc : event.cause <;>
    simp_all [causeMatches, noStackTrace]

theorem no_stack_trace_without_messages_matches (filter : Filter) (event : Event) :
    NoStackTraceWithoutMessagesMatches filter event := by
  intro hLevel hError hCause hFast
  unfold eventMatches
  rw [← hLevel]
  simp [hError, hCause, hFast]

theorem ordinary_cause_without_messages_reads_null (filter : Filter) (event : Event) :
    OrdinaryCauseWithoutMessagesReadsNull filter event := by
  intro hLevel hError hCause hMessage hCauseMessage hTrace
  have hFast : fastThrow event = false := by
    unfold fastThrow
    simp [hTrace]
  unfold eventMatches
  rw [← hLevel, hFast, hMessage, hCauseMessage, textMatches_missing]
  simp [hError, hCause]

theorem missing_message_reads_as_null (filter : Filter) (event : Event) :
    MissingMessageReadsAsNull filter event := by
  intro hError hMessage
  obtain ⟨fLevel, fSource, fCause, fMode, fText⟩ := filter
  obtain ⟨level, source, message, cause, causeMessage⟩ := event
  simp only at hError hMessage
  subst hMessage
  cases level <;> cases fLevel <;>
    simp_all (config := { decide := true }) [eventMatches, isError, fastThrow, sourceMatches, textMatches_missing, error_beq_warning]

theorem empty_is_not_missing (filter : Filter) (event : Event) : EmptyIsNotMissing filter event := by
  intro hMode hText hMessage hNotMissing hNotNull
  obtain ⟨fLevel, fSource, fCause, fMode, fText⟩ := filter
  obtain ⟨level, source, message, cause, causeMessage⟩ := event
  simp only at hMode hText hMessage hNotMissing hNotNull
  subst hMode hText hMessage
  cases causeMessage <;> simp_all [eventMatches, fastThrow, textMatches, rendered]

end EventFilterMatch.Proofs
