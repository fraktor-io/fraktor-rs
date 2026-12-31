/-
Proofs that the message rules satisfy the invariants of the Quint models
`crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt` and
`crates/actor-testkit-typed/bundle/specs/interface/logging_event_message_contract.qnt` (#1408, #3877), for every event and every
set of test kit conditions:

| `.qnt`                                             | theorem                                   |
|----------------------------------------------------|-------------------------------------------|
| tracing `presentMessageIsLogged`                   | `tracing_present_message_is_logged`       |
| tracing `errorTakesRealCauseMessage`               | `tracing_error_takes_real_cause_message`  |
| tracing `warningTakesAnyCauseMessage`              | `tracing_warning_takes_any_cause_message` |
| tracing `infoAndDebugWriteNull`                    | `tracing_info_and_debug_write_null`       |
| typed `presentMessageIsKept`                       | `typed_present_message_is_kept`           |
| typed `errorTakesRealCauseMessage`                 | `typed_error_takes_real_cause_message`    |
| typed `warningTakesAnyCauseMessage`                | `typed_warning_takes_any_cause_message`   |
| typed `infoAndDebugFormatNull`                     | `typed_info_and_debug_format_null`        |
| typed `throwableKeepsTheCauseMessage`              | `typed_throwable_keeps_the_cause_message` |
| typed `onlyAnErrorHidesNoCause`                    | `typed_only_an_error_hides_no_cause`      |
| typed `noThrowableWithoutCause`                    | `typed_no_throwable_without_cause`, `typed_info_and_debug_have_no_throwable` |
| typed `textAndPatternReadMissingAsEmpty`           | `typed_text_and_pattern_read_missing_as_empty` |

The Rust code is checked against the same models step by step by the replays the Spec names.
-/
import Slf4jMessage.Spec

namespace Slf4jMessage.Proofs

open Slf4jMessage.Spec

theorem tracing_present_message_is_logged (event : Event) : Tracing.PresentMessageIsLogged event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro h
  cases level <;> cases message <;> cases cause <;> cases causeMessage <;>
    simp_all [Tracing.logged, Tracing.slf4jMessage, Tracing.written]

theorem tracing_error_takes_real_cause_message (event : Event) : Tracing.ErrorTakesRealCauseMessage event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hLevel hMessage
  cases cause <;> cases causeMessage <;> simp [Tracing.logged, Tracing.slf4jMessage, Tracing.written]

theorem tracing_warning_takes_any_cause_message (event : Event) : Tracing.WarningTakesAnyCauseMessage event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hLevel hMessage
  cases cause <;> cases causeMessage <;> simp [Tracing.logged, Tracing.slf4jMessage, Tracing.written]

theorem tracing_info_and_debug_write_null (event : Event) : Tracing.InfoAndDebugWriteNull event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hMessage
  rcases hLevel with h | h <;> subst h <;> simp [Tracing.logged, Tracing.slf4jMessage, Tracing.written]

theorem typed_present_message_is_kept (event : Event) : Typed.PresentMessageIsKept event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro h
  cases level <;> cases message <;> cases cause <;> cases causeMessage <;> simp_all [Typed.converted]

theorem typed_error_takes_real_cause_message (event : Event) : Typed.ErrorTakesRealCauseMessage event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hLevel hMessage
  cases cause <;> simp [Typed.converted]

theorem typed_warning_takes_any_cause_message (event : Event) : Typed.WarningTakesAnyCauseMessage event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hLevel hMessage
  cases cause <;> simp [Typed.converted]

theorem typed_info_and_debug_format_null (event : Event) : Typed.InfoAndDebugFormatNull event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hMessage
  simp only at hLevel hMessage
  subst hMessage
  rcases hLevel with h | h <;> subst h <;> simp [Typed.converted]

theorem typed_throwable_keeps_the_cause_message (event : Event) : Typed.ThrowableKeepsTheCauseMessage event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel hCause
  cases level <;> cases cause <;> simp_all [Typed.thrown]

theorem typed_only_an_error_hides_no_cause (event : Event) : Typed.OnlyAnErrorHidesNoCause event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hCause
  cases level <;> cases cause <;> simp_all [Typed.thrown]

theorem typed_no_throwable_without_cause (event : Event) : Typed.NoThrowableWithoutCause event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hCause
  cases level <;> cases cause <;> simp_all [Typed.thrown]

theorem typed_info_and_debug_have_no_throwable (event : Event) : Typed.InfoAndDebugHaveNoThrowable event := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  intro hLevel
  cases level <;> cases cause <;> simp_all [Typed.thrown]

/-- Every condition of the test kit reads a missing text the same way. -/
theorem missing_reads_as_empty (kit : Typed.Kit) :
    Typed.containsText .missing kit.needle = Typed.containsText .empty kit.needle ∧
    Typed.patternMatches .missing kit.pattern = Typed.patternMatches .empty kit.pattern ∧
    Typed.customHolds .missing kit.custom = (kit.custom = .noCustom ∨ kit.custom = .isMissing) := by
  obtain ⟨needle, pattern, custom⟩ := kit
  cases needle <;> cases pattern <;> cases custom <;>
    simp [Typed.containsText, Typed.patternMatches, Typed.customHolds, Typed.orEmpty]

theorem typed_text_and_pattern_read_missing_as_empty (event : Event) (kit : Typed.Kit) :
    Typed.TextAndPatternReadMissingAsEmpty event kit := by
  intro h
  rw [h]
  exact missing_reads_as_empty kit

end Slf4jMessage.Proofs
