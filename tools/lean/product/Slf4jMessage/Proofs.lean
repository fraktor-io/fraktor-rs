/-
Proofs that the message rules satisfy the invariants of the Quint models
`crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt` and
`crates/actor-testkit-typed/bundle/specs/interface/logging_event_message_contract.qnt` (#1408, #3877, #3931), for every event and every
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
| tracing and typed `thrown`                         | `has_throwable_refines`, `every_event_has_an_input` |
| tracing and typed `throwableKeepsTheCauseMessage`  | `typed_throwable_keeps_the_cause_message` |
| tracing and typed `onlyAnErrorHidesNoCause`        | `typed_only_an_error_hides_no_cause`      |
| tracing and typed `noThrowableWithoutCause`        | `typed_no_throwable_without_cause`, `typed_info_and_debug_have_no_throwable` |
| typed `textAndPatternReadMissingAsEmpty`           | `typed_text_and_pattern_read_missing_as_empty` |

`ThrowableDecision::has_throwable` of `fraktor-actor-domain` is extracted from Rust. The kernel's
`LogEvent::has_throwable` calls it, and `TracingLogger` and `LoggingEvent::from_log_event` call that. `has_throwable_refines` proves that it is the model's `thrown` for every
kind of event, every cause, and every text, and `every_event_has_an_input` that these inputs stand for
every event of the model. So the theorems about `Typed.thrown` hold for the extracted function.

`MessageSource::of` and `LoggerNameSource::of` are extracted as well, and `Slf4jRecord` of the kernel calls
them for both loggers. `message_source_refines_typed` and `message_source_refines_tracing` prove that the
text that `MessageSource` names is the message of each model. `logger_name_source_refines` proves the choice
of the logger name. `mdc_keys_are_the_names_of_pekko` and `mdc_keys_are_distinct` are about `MdcKeys`: no
value that the logger puts in the MDC replaces another one of its own.

The rest of the Rust code is checked against the same models step by step by the replays the Spec names.
-/
import Slf4jMessage.Funs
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

section Extracted

open Aeneas Aeneas.Std Result
open fraktor_actor_domain.event.log_event_kind fraktor_actor_domain.event.logged_cause
open fraktor_actor_domain.event.throwable_decision

/-- The level that a kind of log event stands for. -/
def levelOf : LogEventKind → Level
  | .Error => .error
  | .Warning => .warning
  | .Info => .info
  | .Debug => .debug

/-- The cause that a logged cause stands for. -/
def causeOf : LoggedCause → Cause
  | .Absent => .absent
  | .NoCause => .noCause
  | .Real => .real

/-- The extracted decision never fails, and an event that keeps its cause exactly when the decision says
so has the throwable of the model. -/
theorem has_throwable_refines (kind : LogEventKind) (cause : LoggedCause) (message causeMessage : Text) :
    ThrowableDecision.has_throwable kind cause
      ⦃ kept => (if kept then some causeMessage else none) =
        Typed.thrown ⟨levelOf kind, message, causeOf cause, causeMessage⟩ ⦄ := by
  cases kind <;> cases cause <;>
    simp [ThrowableDecision.has_throwable, Typed.thrown, levelOf, causeOf]

/-- No event of the model is out of reach of `has_throwable_refines`. -/
theorem every_event_has_an_input (event : Event) :
    ∃ kind cause, event = ⟨levelOf kind, event.message, causeOf cause, event.causeMessage⟩ := by
  obtain ⟨level, message, cause, causeMessage⟩ := event
  have hLevel : ∃ kind, levelOf kind = level := by
    cases level
    exacts [⟨.Error, rfl⟩, ⟨.Warning, rfl⟩, ⟨.Info, rfl⟩, ⟨.Debug, rfl⟩]
  have hCause : ∃ logged, causeOf logged = cause := by
    cases cause
    exacts [⟨.Absent, rfl⟩, ⟨.NoCause, rfl⟩, ⟨.Real, rfl⟩]
  obtain ⟨kind, rfl⟩ := hLevel
  obtain ⟨logged, rfl⟩ := hCause
  exact ⟨kind, logged, rfl⟩

open fraktor_actor_domain.event.message_source fraktor_actor_domain.event.logger_name_source
open fraktor_actor_domain.event.mdc_keys

/-- The text that a source of the message stands for. -/
def textOf (message causeMessage : Text) : MessageSource → Text
  | .Event => message
  | .Throwable => causeMessage
  | .NullArgument => .null
  | .Missing => .missing

/-- The extracted decision never fails, and it names the message of the typed model, for every event. -/
theorem message_source_refines_typed (kind : LogEventKind) (cause : LoggedCause) (message causeMessage : Text) :
    MessageSource.of kind cause (decide (message ≠ .missing)) (decide (causeMessage ≠ .missing))
      ⦃ source => textOf message causeMessage source =
        Typed.converted ⟨levelOf kind, message, causeOf cause, causeMessage⟩ ⦄ := by
  cases kind <;> cases cause <;> cases message <;> cases causeMessage <;>
    simp [MessageSource.of, ThrowableDecision.has_throwable, textOf, Typed.converted, levelOf, causeOf]

/-- The same decision names the message of the tracing model, where a missing text is written as `null`. -/
theorem message_source_refines_tracing (kind : LogEventKind) (cause : LoggedCause) (message causeMessage : Text) :
    MessageSource.of kind cause (decide (message ≠ .missing)) (decide (causeMessage ≠ .missing))
      ⦃ source => Tracing.written (textOf message causeMessage source) =
        Tracing.logged ⟨levelOf kind, message, causeOf cause, causeMessage⟩ ⦄ := by
  cases kind <;> cases cause <;> cases message <;> cases causeMessage <;>
    simp [MessageSource.of, ThrowableDecision.has_throwable, textOf, Tracing.written, Tracing.logged,
      Tracing.slf4jMessage, levelOf, causeOf]

/-- The name that a source of the logger name stands for. -/
def nameOf {Name : Type} (ownName logClass : Option Name) (logSource : Name) : LoggerNameSource → Option Name
  | .Explicit => ownName
  | .LogClass => logClass
  | .LogSource => some logSource

/-- The extracted decision never fails, and the source that it names has a name, the one of Pekko. -/
theorem logger_name_source_refines {Name : Type} (ownName logClass : Option Name) (logSource : Name) :
    LoggerNameSource.of ownName.isSome logClass.isSome
      ⦃ source => nameOf ownName logClass logSource source = some (loggerName ownName logClass logSource) ⦄ := by
  cases ownName <;> cases logClass <;> simp [LoggerNameSource.of, nameOf, loggerName]

/-- The bytes of each extracted key, in the order of `mdcKeys`. -/
def extractedKeys : List (List Nat) :=
  [MdcKeys.SOURCE, MdcKeys.THREAD, MdcKeys.TIMESTAMP, MdcKeys.ACTOR_SYSTEM, MdcKeys.ADDRESS, MdcKeys.UID].map
    fun key => key.val.map (·.val)

/-- Each constant is the name that Pekko gives the value. -/
theorem mdc_keys_are_the_names_of_pekko :
    extractedKeys = mdcKeys.map fun key => key.toUTF8.toList.map (·.toNat) := by
  unfold extractedKeys MdcKeys.SOURCE MdcKeys.THREAD MdcKeys.TIMESTAMP MdcKeys.ACTOR_SYSTEM MdcKeys.ADDRESS MdcKeys.UID
  decide +kernel

/-- No key is the same as another one. -/
theorem mdc_keys_are_distinct : extractedKeys.Nodup := by
  rw [mdc_keys_are_the_names_of_pekko]
  decide +kernel

end Extracted

end Slf4jMessage.Proofs
