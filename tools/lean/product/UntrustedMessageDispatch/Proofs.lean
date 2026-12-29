/-
Proofs about `DispatchVerdict::decide`
(`crates/remote/domain/src/message_dispatch/dispatch_verdict.rs`, #457) against the Spec
translated from `crates/remote/kernel/specs/interface/untrusted_message_dispatch_contract.qnt`.
Every theorem covers all recipients, messages and settings.

| `untrusted_message_dispatch_contract.qnt` | theorem |
|---|---|
| `respond` | `decide_refines` |
| `noDaemonDeliveryWhenUntrusted` | `untrusted_never_delivers_daemon` |
| `noHarmfulOrSystemMessageWhenUntrusted` | `untrusted_never_delivers_harmful_or_sysmsg` |
| `onlyTrustedSelectionsWhenUntrusted` | `untrusted_selection_requires_root_trusted_and_benign` |
| `remoteActorIsUnknownWhenUntrusted` | `untrusted_remote_falls_through_to_unknown_error` |
| `noReceivedEntryWithoutDebugLogging` | `log_receive_requires_debug_enabled` |
| `trustedMessagesAreDelivered` | `trusted_messages_are_delivered` |
-/
import UntrustedMessageDispatch.Funs
import UntrustedMessageDispatch.Spec

namespace UntrustedMessageDispatch.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_domain

abbrev Verdict := message_dispatch.dispatch_verdict.DispatchVerdict
abbrev Action := message_dispatch.dispatch_action.DispatchAction
abbrev Config := message_dispatch.dispatch_config.DispatchConfig
abbrev Recipient := message_dispatch.recipient_class.RecipientClass
abbrev Message := message_dispatch.message_class.MessageClass

/-- `decide` ends without a panic and with `verdict`. -/
def Decides (recipient : Recipient) (message : Message) (config : Config) (verdict : Verdict) : Prop :=
  message_dispatch.dispatch_verdict.DispatchVerdict.decide recipient message config = ok verdict

/-- Abstraction of the extracted settings. -/
def absConfig (config : Config) : Spec.Config :=
  ⟨config.untrusted_mode, config.log_receive, config.debug_log_enabled⟩

/-- Abstraction of the extracted recipient. -/
def absRecipient : Recipient → Spec.Recipient
  | .RemoteDaemon => .remoteDaemon
  | .LocalRootGuardian => .localActor true
  | .LocalOther => .localActor false
  | .Remote => .remoteActor
  | .Unknown => .unknown

/-- Abstraction of the extracted message. -/
def absMessage : Message → Spec.Message
  | .ActorSelection trusted harmful => .selection trusted harmful
  | .SystemMessage => .systemMessage
  | .PossiblyHarmful => .harmful
  | .Ordinary => .ordinary

/-- Who gets the message after an action. -/
def deliveryOf : Action → Spec.Delivery
  | .TellDaemon => .toDaemon
  | .DeliverSelection => .selected
  | .SendSystemMessage => .systemMessageSent
  | .Tell => .told
  | .DropDaemonMessage | .DropSelection | .DropHarmful | .DropUnknownRecipient => .notDelivered

/-- What the log tells after a verdict, in the order in which the dispatcher writes it. -/
def logOf (verdict : Verdict) : List Spec.LogEntry :=
  (if verdict.logs_receive then [.received] else []) ++
    (if verdict.logs_drop then [.dropped] else []) ++
    match verdict.action with
    | .DropUnknownRecipient => [.unknownRecipient]
    | _ => []

/-- A message that is `PossiblyHarmful`, or a selection that carries one
(`Actor.scala:40-153`, `SystemMessage.scala:202`). -/
def IsHarmful : Message → Prop
  | .PossiblyHarmful | .SystemMessage => True
  | .ActorSelection _ harmful => harmful = true
  | .Ordinary => False

/- Informal: both sides ask the same questions in the same order. -/
theorem decide_refines (recipient : Recipient) (message : Message) (config : Config) :
    ∃ verdict, Decides recipient message config verdict ∧
      deliveryOf verdict.action =
        (Spec.respond (absConfig config) (absRecipient recipient) (absMessage message)).delivery ∧
      logOf verdict =
        (Spec.respond (absConfig config) (absRecipient recipient) (absMessage message)).log := by
  obtain ⟨untrusted, receive, debug⟩ := config
  unfold Decides
  cases message with
  | ActorSelection trusted harmful =>
    cases recipient <;> cases trusted <;> cases harmful <;> cases untrusted <;> cases receive <;>
      cases debug <;> simp [message_dispatch.dispatch_verdict.DispatchVerdict.decide,
        message_dispatch.dispatch_verdict.DispatchVerdict.decide_local,
        message_dispatch.dispatch_verdict.DispatchVerdict.delivered,
        message_dispatch.dispatch_verdict.DispatchVerdict.dropped,
        message_dispatch.dispatch_verdict.DispatchVerdict.UNKNOWN_RECIPIENT,
        absConfig, absRecipient, absMessage, deliveryOf, logOf, Spec.respond, Spec.handledLocally,
        Spec.received, Spec.dropped]
  | _ =>
    cases recipient <;> cases untrusted <;> cases receive <;> cases debug <;> simp [message_dispatch.dispatch_verdict.DispatchVerdict.decide,
        message_dispatch.dispatch_verdict.DispatchVerdict.decide_local,
        message_dispatch.dispatch_verdict.DispatchVerdict.delivered,
        message_dispatch.dispatch_verdict.DispatchVerdict.dropped,
        message_dispatch.dispatch_verdict.DispatchVerdict.UNKNOWN_RECIPIENT,
        absConfig, absRecipient, absMessage, deliveryOf, logOf, Spec.respond, Spec.handledLocally,
        Spec.received, Spec.dropped]

/-- What is known of the one verdict that `decide` gives. -/
private theorem response_of_verdict {recipient : Recipient} {message : Message} {config : Config}
    {verdict : Verdict} (h : Decides recipient message config verdict) :
    deliveryOf verdict.action =
        (Spec.respond (absConfig config) (absRecipient recipient) (absMessage message)).delivery ∧
      logOf verdict =
        (Spec.respond (absConfig config) (absRecipient recipient) (absMessage message)).log := by
  obtain ⟨other, hother, hresponse⟩ := decide_refines recipient message config
  have heq : other = verdict := by
    unfold Decides at h hother
    rw [h] at hother
    simpa using hother.symm
  exact heq ▸ hresponse

/- Informal: `case remoteDaemon` drops every message in untrusted mode, and the only trace of it is the
security entry (`MessageDispatcher.scala:64-67`, `UntrustedSpec.scala:113-126`). -/
theorem untrusted_never_delivers_daemon (message : Message) (config : Config) (verdict : Verdict)
    (huntrusted : config.untrusted_mode = true)
    (h : Decides .RemoteDaemon message config verdict) :
    deliveryOf verdict.action = .notDelivered ∧ verdict.logs_receive = false ∧
      verdict.logs_drop = config.debug_log_enabled := by
  obtain ⟨hdelivery, hlog⟩ := response_of_verdict h
  refine ⟨by simpa [Spec.respond, absRecipient, absConfig, huntrusted] using hdelivery, ?_⟩
  rcases verdict with ⟨action, receive, drop⟩
  rcases config with ⟨untrusted, logReceive, debug⟩
  cases action <;> cases receive <;> cases drop <;> cases debug <;>
    simp_all [Spec.respond, absRecipient, absConfig, Spec.dropped, logOf]

/- Informal: no recipient gets a harmful message in untrusted mode, not even inside a selection
(`MessageDispatcher.scala:84, 94-101`, `UntrustedSpec.scala:128-147, 177-181`). -/
theorem untrusted_never_delivers_harmful_or_sysmsg (recipient : Recipient) (message : Message)
    (config : Config) (verdict : Verdict) (huntrusted : config.untrusted_mode = true)
    (hharmful : IsHarmful message) (h : Decides recipient message config verdict) :
    deliveryOf verdict.action = .notDelivered := by
  rw [(response_of_verdict h).1]
  cases recipient <;> cases message <;>
    simp_all [IsHarmful, Spec.respond, Spec.handledLocally, absRecipient, absMessage, absConfig]

/- Informal: a selection is delivered in untrusted mode exactly when it starts at the root guardian, its
path is trusted and its message is harmless (`MessageDispatcher.scala:82-84`,
`UntrustedSpec.scala:107-111, 149-181`). -/
theorem untrusted_selection_requires_root_trusted_and_benign (recipient : Recipient)
    (trusted harmful : Bool) (config : Config) (verdict : Verdict)
    (huntrusted : config.untrusted_mode = true)
    (h : Decides recipient (.ActorSelection trusted harmful) config verdict) :
    deliveryOf verdict.action ≠ .notDelivered ↔
      recipient = .LocalRootGuardian ∧ trusted = true ∧ harmful = false := by
  rw [(response_of_verdict h).1]
  cases recipient <;> cases trusted <;> cases harmful <;>
    simp [Spec.respond, Spec.handledLocally, absRecipient, absMessage, absConfig, huntrusted]

/- Informal: the guard `!UntrustedMode` of the third case fails, so that the last case logs the error of
an unknown recipient, whatever the log settings are (`MessageDispatcher.scala:106-121`). -/
theorem untrusted_remote_falls_through_to_unknown_error (message : Message) (config : Config)
    (verdict : Verdict) (huntrusted : config.untrusted_mode = true)
    (h : Decides .Remote message config verdict) :
    verdict.action = .DropUnknownRecipient ∧ logOf verdict = [.unknownRecipient] := by
  obtain ⟨hdelivery, hlog⟩ := response_of_verdict h
  have hentry : logOf verdict = [.unknownRecipient] := by
    simpa [Spec.respond, absRecipient, absConfig, huntrusted] using hlog
  refine ⟨?_, hentry⟩
  rcases verdict with ⟨action, receive, drop⟩
  cases action <;> cases receive <;> cases drop <;> simp_all [logOf]

/- Informal: no entry with the text of a message without debug logging, so that the text is never asked
for (`MessageDispatcher.scala:69, 78, 107`, `MessageLoggingSpec.scala:56-58, 78-85`). -/
theorem log_receive_requires_debug_enabled (recipient : Recipient) (message : Message)
    (config : Config) (verdict : Verdict) (hdebug : config.debug_log_enabled = false)
    (h : Decides recipient message config verdict) : verdict.logs_receive = false := by
  have hlog := (response_of_verdict h).2
  have hnone : Spec.LogEntry.received ∉ logOf verdict := by
    rw [hlog]
    have hnot : Spec.received (absConfig config) = [] := by simp [Spec.received, absConfig, hdebug]
    have hdrop : Spec.dropped (absConfig config) = [] := by simp [Spec.dropped, absConfig, hdebug]
    cases recipient <;> cases message <;>
      simp only [Spec.respond, Spec.handledLocally, absRecipient, absMessage, hnot, hdrop] <;>
      (repeat' split) <;> simp
  cases hreceive : verdict.logs_receive with
  | false => rfl
  | true => exact absurd (by simp [logOf, hreceive]) hnone

/- Informal: only untrusted mode keeps a message from a recipient that is known
(`MessageDispatcher.scala:62-114`). -/
theorem trusted_messages_are_delivered (recipient : Recipient) (message : Message) (config : Config)
    (verdict : Verdict) (htrusted : config.untrusted_mode = false)
    (h : Decides recipient message config verdict) :
    deliveryOf verdict.action = .notDelivered ↔ recipient = .Unknown := by
  rw [(response_of_verdict h).1]
  cases recipient <;> cases message <;>
    simp [Spec.respond, Spec.handledLocally, absRecipient, absMessage, absConfig, htrusted]

end UntrustedMessageDispatch.Proofs
