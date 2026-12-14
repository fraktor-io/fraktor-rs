import HeavyQueueGuard
/-
Proofs about `fraktor-stream-kernel-domain::actor_interop` (#1898, stage 9B) against the
stage 9A Quint specifications:

| Theorem | Quint spec | Quint action / invariant |
|---|---|---|
| `stopped_dispatch_drops_tells` | `stage_actor_ref.qnt` | enqueue, stopReleasesQueuedMessages |
| `completed_stage_drops_tells` | `stage_actor_ref.qnt` | enqueue (stageDone → deadLetters) |
| `only_idle_tell_schedules_drain` | `stage_actor_ref.qnt` | enqueue (IDLE → SCHEDULED election) |
| `stopped_dispatch_is_absorbing` | `stage_actor_ref.qnt` | stopStage, stopReleasesQueuedMessages |
| `drain_never_idles_with_queued_messages` | `stage_actor_ref.qnt` | drainHandle, idleOnlyWithEmptyQueue |
| `completed_stage_stops_dispatch` | `stage_actor_ref.qnt` | stopStage, noHandlerRunsAfterStop |
| `terminated_reaches_behaviour_only_while_watching` | `stage_actor_ref.qnt` | handle, targetTerminatedDeliveredAtMostOnce |
| `failure_matcher_wins` | `actor_ref_source.qnt / actor_ref_backpressure_source.qnt` | onMessage, failureMessageAlwaysFailsStage |
| `draining_completes_only_when_empty` | `actor_ref_source.qnt` | tryPush, drainingCompletesOnlyWhenEmpty |
| `completing_never_accepts_elements` | `actor_ref_source.qnt` | onElement, drainingAcceptsNoNewElements |
| `enqueue_only_below_max_buffer` | `actor_ref_source.qnt` | onElement, bufferWithinMaxBuffer |
| `zero_buffer_never_enqueues` | `actor_ref_source.qnt` | onElement (maxBuffer = 0) |
| `fail_strategies_never_drop` | `actor_ref_source.qnt` | onOverflow, failStrategiesNeverDrop |
| `second_unacked_element_overruns` | `actor_ref_backpressure_source.qnt` | onMessage, overrunFailureOnlyOnSecondUnackedElement |
| `ack_only_with_push_of_pending` | `actor_ref_backpressure_source.qnt` | tryPush, ackExactlyOncePerEmittedElement |
| `ack_gate_completes_only_without_pending` | `actor_ref_backpressure_source.qnt` | tryPush, drainingCompletesOnlyWithoutPending |
| `validated_input_buffer_positive` | `actor_ref_sink.qnt` | isValidInputBuffer, inputBufferPositive |
| `sink_sends_only_with_ack_credit` | `actor_ref_sink.qnt` | onPush, backpressureSendsOnlyWithAckCredit |
| `sink_finishes_on_ack_only_when_drained` | `actor_ref_sink.qnt` | onAck, completionOnlyAfterAllElementsForwarded |
| `terminal_signal_sent_at_most_once` | `actor_ref_sink.qnt` | finish / stopStage, atMostOneTerminalSignal |
| `ask_reply_timeout_and_failure_fail_fast_under_stop` | `ask_watch.qnt` | isFailureReply, reply (Stop fails fast) |
| `ask_reply_wrong_type_does_not_fail_fast` | `ask_watch.qnt` | isFailureReply, pushHeadOnce (type check at head) |
| `ask_reply_stop_never_skips` | `ask_watch.qnt` | pushHeadOnce, stopDeciderNeverSkips |
| `watched_stage_renamed_for_ask_is_ask` | `ask_watch.qnt` | handleTermination, terminationFailureNamesOperator |

All `.qnt` files are under `crates/fraktor-stream-kernel/specs/`.
-/
import StreamStage9.Types
import StreamStage9.Funs

namespace StreamStage9.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev StageActorDispatch := actor_interop.stage_actor_dispatch.StageActorDispatch
abbrev TellOutcome := actor_interop.tell_outcome.TellOutcome
abbrev TerminatedRouting := actor_interop.terminated_routing.TerminatedRouting
abbrev MessageClass := actor_interop.actor_ref_message_class.ActorRefMessageClass
abbrev CompletionKind := actor_interop.completion_strategy_kind.CompletionStrategyKind
abbrev ElementDecision := actor_interop.actor_ref_element_decision.ActorRefElementDecision
abbrev Overflow := buffering.overflow_strategy_kind.OverflowStrategyKind
abbrev AckGate := actor_interop.ack_gate.AckGate
abbrev AckAdmission := actor_interop.ack_gate_admission.AckGateAdmission
abbrev AckPush := actor_interop.ack_push.AckPush
abbrev SinkBuffer := actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer
abbrev SinkAckStep := actor_interop.sink_ack_step.SinkAckStep
abbrev SinkPushStep := actor_interop.sink_push_step.SinkPushStep
abbrev TerminalSignal := actor_interop.terminal_signal.TerminalSignal
abbrev AskReplyOutcome := actor_interop.ask_reply_outcome.AskReplyOutcome
abbrev WatchedStageKind := actor_interop.watched_stage_kind.WatchedStageKind
abbrev LogLevelKind := actor_interop.log_level_kind.LogLevelKind
abbrev LogLevelsPolicy := actor_interop.log_levels_policy.LogLevelsPolicy

-- ============================================================================
-- 1. Stage actor dispatch (`stage_actor_ref.qnt`)
-- ============================================================================

/- Informal: once the dispatch stopped, every tell is dropped (`apply` checks `SchedStateStopped`). -/
theorem stopped_dispatch_drops_tells (completed : Bool) :
    actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome .Stopped completed = ok .Dropped := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome
  cases completed <;> simp

/- Informal: a tell to a completed stage is dropped, whatever the election state. -/
theorem completed_stage_drops_tells (s : StageActorDispatch) :
    actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome s true = ok .Dropped := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome
  simp

/- Informal: only the tell that finds the dispatch IDLE wins the election and schedules the drain. -/
theorem only_idle_tell_schedules_drain (s : StageActorDispatch) :
    actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome s false = ok .QueuedAndScheduleDrain ↔
      s = .Idle := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.tell_outcome
  cases s <;> simp

/- Informal: STOPPED is never left, whatever the drain finds. -/
theorem stopped_dispatch_is_absorbing (empty completed : Bool) :
    actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain .Stopped empty completed = ok .Stopped := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain
  cases completed <;> simp

/- Informal: a drain that finds queued messages never publishes IDLE (`publishIdleOrSchedule`). -/
theorem drain_never_idles_with_queued_messages (s r : StageActorDispatch) (completed : Bool)
    (h : actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain s false completed = ok r) :
    r ≠ .Idle := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain at h
  cases completed <;> cases s <;> simp at h <;> (try subst h) <;> simp_all

/- Informal: a completed stage stops the dispatch (`stopDispatch`). -/
theorem completed_stage_stops_dispatch (s : StageActorDispatch) (empty : Bool) :
    actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain s empty true = ok .Stopped := by
  unfold actor_interop.stage_actor_dispatch.StageActorDispatch.after_drain
  simp

/- Informal: a `Terminated` reaches the behaviour only while the stage actor watches its actor. -/
theorem terminated_reaches_behaviour_only_while_watching (watching : Bool) :
    actor_interop.terminated_routing.TerminatedRouting.route watching =
      ok (if watching then .UnwatchAndDeliver else .Drop) := by
  unfold actor_interop.terminated_routing.TerminatedRouting.route
  cases watching <;> simp

-- ============================================================================
-- 2. `Source.actorRef` (`actor_ref_source.qnt`)
-- ============================================================================

/- Informal: the failure matcher is asked first; a failure message never completes the stage. -/
theorem failure_matcher_wins (completion : Option CompletionKind) :
    actor_interop.actor_ref_message_class.ActorRefMessageClass.classify true completion = ok .Failure := by
  unfold actor_interop.actor_ref_message_class.ActorRefMessageClass.classify
  simp

/- Informal: a draining stage completes only once nothing is left to push. -/
theorem draining_completes_only_when_empty (completing : Bool) (remaining : U32)
    (h : actor_interop.draining_completion.DrainingCompletion.completes completing remaining = ok true) :
    completing = true ∧ remaining = 0#u32 := by
  unfold actor_interop.draining_completion.DrainingCompletion.completes at h
  cases completing <;> simp_all

/- Informal: once completing, every new element is dropped, never buffered or pushed. -/
theorem completing_never_accepts_elements (max used : U32) (available : Bool) (strategy : Overflow) :
    actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide max used true available strategy =
      ok .DropWhileCompleting := by
  unfold actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide
  simp

/- Informal: an element is buffered without dropping only while the buffer has room. -/
theorem enqueue_only_below_max_buffer (max used : U32) (completing available : Bool) (strategy : Overflow)
    (h : actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide max used completing available
      strategy = ok .Enqueue) :
    used.val < max.val := by
  unfold actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide at h
  repeat' split at h
  all_goals first
    | (simp at h; done)
    | scalar_tac

/- Informal: without a buffer (`maxBuffer = 0`) an element is pushed or dropped, never buffered. -/
theorem zero_buffer_never_enqueues (used : U32) (available : Bool) (strategy : Overflow) :
    actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide 0#u32 used false available strategy =
      ok (if available then .PushDirect else .DropWithoutDemand) := by
  unfold actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide
  cases available <;> simp

/- Informal: `fail` and `backpressure` drop nothing from the buffer, whatever they decide. -/
theorem fail_strategies_never_drop (max used : U32) (completing available : Bool) (strategy : Overflow)
    (hs : strategy = .Fail ∨ strategy = .Backpressure) (d : ElementDecision)
    (h : actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide max used completing available
      strategy = ok d) :
    actor_interop.actor_ref_element_decision.ActorRefElementDecision.dropped_from_buffer d used = ok 0#u32 := by
  unfold actor_interop.actor_ref_element_decision.ActorRefElementDecision.decide at h
  unfold actor_interop.actor_ref_element_decision.ActorRefElementDecision.dropped_from_buffer
  rcases hs with hs | hs <;> subst hs <;> (repeat' split at h) <;> simp at h <;> (try subst h) <;> simp_all

-- ============================================================================
-- 3. `Source.actorRefWithBackpressure` (`actor_ref_backpressure_source.qnt`)
-- ============================================================================

/- Informal: an element that arrives while one waits for its ack overruns the stage. -/
theorem second_unacked_element_overruns :
    actor_interop.ack_gate.AckGate.admit .Pending = ok .Overrun := by
  unfold actor_interop.ack_gate.AckGate.admit
  simp

/- Informal: an ack is sent only together with the push of the pending element, and the slot is
cleared before it leaves. -/
theorem ack_only_with_push_of_pending (g : AckGate) (available completing : Bool) (p : AckPush)
    (h : actor_interop.ack_gate.AckGate.try_push g available completing = ok p) (hp : p.push_and_ack = true) :
    g = .Pending ∧ p.gate = .Empty := by
  unfold actor_interop.ack_gate.AckGate.try_push at h
  cases g <;> cases available <;> cases completing <;>
    simp [actor_interop.draining_completion.DrainingCompletion.completes] at h <;> (try subst h) <;> simp_all

/- Informal: a draining stage completes only when no element waits. -/
theorem ack_gate_completes_only_without_pending (g : AckGate) (available completing : Bool) (p : AckPush)
    (h : actor_interop.ack_gate.AckGate.try_push g available completing = ok p) (hc : p.complete = true) :
    p.gate = .Empty := by
  unfold actor_interop.ack_gate.AckGate.try_push at h
  cases g <;> cases available <;> cases completing <;>
    simp [actor_interop.draining_completion.DrainingCompletion.completes] at h <;> (try subst h) <;> simp_all

-- ============================================================================
-- 4. `Sink.actorRef` / `Sink.actorRefWithBackpressure` (`actor_ref_sink.qnt`)
-- ============================================================================

/- Informal: a validated input buffer holds at least one element (`require(maxBuffer > 0)`). -/
theorem validated_input_buffer_positive (max : U32) (b : SinkBuffer)
    (h : actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.validate max = ok (some b)) :
    0 < b.max.val := by
  unfold actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.validate at h
  split at h <;> simp at h
  subst h
  scalar_tac

/- Informal: without a waiting ack, a pushed element is buffered, not sent. -/
theorem sink_sends_only_with_ack_credit (b : SinkBuffer) (len : U32) (st : SinkPushStep)
    (h : actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.on_push b len false = ok st) :
    st.send_head = false := by
  unfold actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.on_push at h
  simp at h
  (try subst h)
  simp_all

/- Informal: an ack finishes the sink only when the buffer is empty and upstream finished. -/
theorem sink_finishes_on_ack_only_when_drained (b : SinkBuffer) (len : U32) (finished : Bool)
    (h : actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.on_ack b len finished = ok .Finish) :
    len = 0#u32 ∧ finished = true := by
  unfold actor_interop.backpressure_sink_buffer.BackpressureSinkBuffer.on_ack at h
  repeat' split at h
  all_goals (cases finished <;> simp_all)

/- Informal: once the completion or failure message is signalled, `postStop` sends nothing more. -/
theorem terminal_signal_sent_at_most_once (s : TerminalSignal) :
    (do let s' ← actor_interop.terminal_signal.TerminalSignal.signal s
        actor_interop.terminal_signal.TerminalSignal.abrupt_on_post_stop s') = ok false := by
  unfold actor_interop.terminal_signal.TerminalSignal.signal
    actor_interop.terminal_signal.TerminalSignal.abrupt_on_post_stop
  simp

-- ============================================================================
-- 5. `Flow.ask` / `Flow.watch` (`ask_watch.qnt`)
-- ============================================================================

/- Informal: under `Stop`, `Failure` and `Timeout` fail fast (`Ops.scala:1399-1407`). -/
theorem ask_reply_timeout_and_failure_fail_fast_under_stop (o : AskReplyOutcome)
    (h : o = .Failure ∨ o = .Timeout) :
    actor_interop.ask_reply_outcome.AskReplyOutcome.fails_fast o true = ok true := by
  unfold actor_interop.ask_reply_outcome.AskReplyOutcome.fails_fast
  rcases h with rfl | rfl <;> simp

/- Informal: a wrong-type reply never fails fast; it waits for head-of-line demand (`Flow.scala:1522-1528`). -/
theorem ask_reply_wrong_type_does_not_fail_fast (stop_on_failure : Bool) :
    actor_interop.ask_reply_outcome.AskReplyOutcome.fails_fast .WrongType stop_on_failure = ok false := by
  unfold actor_interop.ask_reply_outcome.AskReplyOutcome.fails_fast
  cases stop_on_failure <;> simp

/- Informal: under `Stop`, no outcome is ever skipped (`stopDeciderNeverSkips`). -/
theorem ask_reply_stop_never_skips (o : AskReplyOutcome) :
    actor_interop.ask_reply_outcome.AskReplyOutcome.skips_on_head o true = ok false := by
  unfold actor_interop.ask_reply_outcome.AskReplyOutcome.skips_on_head
  simp

/- Informal: a watched termination failure renamed inside `Flow.ask` always reports `Ask` (`ask()`). -/
theorem watched_stage_renamed_for_ask_is_ask (k : WatchedStageKind) :
    actor_interop.watched_stage_kind.WatchedStageKind.renamed_for_ask k = ok .Ask := by
  unfold actor_interop.watched_stage_kind.WatchedStageKind.renamed_for_ask
  cases k <;> simp

-- ============================================================================
-- 6. `Flow.log` / `Flow.logWithMarker` (`stream_log.qnt`)
-- ============================================================================

/- Informal: `LogLevels.Off` is never enabled (`Ops.scala:1718`). -/
theorem off_level_is_never_enabled :
    actor_interop.log_levels_policy.LogLevelsPolicy.is_enabled .Off = ok false := by
  unfold actor_interop.log_levels_policy.LogLevelsPolicy.is_enabled
  simp

/- Informal: every non-`Off` level is enabled (`Ops.scala:1718`). -/
theorem non_off_levels_are_enabled (l : LogLevelKind) (h : l ≠ .Off) :
    actor_interop.log_levels_policy.LogLevelsPolicy.is_enabled l = ok true := by
  unfold actor_interop.log_levels_policy.LogLevelsPolicy.is_enabled
  cases l <;> simp_all

/- Informal: only `Error` level attaches the cause object (`Ops.scala:1683-1697`). -/
theorem only_error_attaches_cause_object (l : LogLevelKind) :
    actor_interop.log_levels_policy.LogLevelsPolicy.attaches_cause_object l = ok true ↔ l = .Error := by
  unfold actor_interop.log_levels_policy.LogLevelsPolicy.attaches_cause_object
  cases l <;> simp

/- Informal: `extract` (and `marker`) are evaluated iff `on_element` logging is enabled (`Ops.scala:1665-1671`). -/
theorem extract_evaluated_iff_element_logging_enabled (p : LogLevelsPolicy) :
    actor_interop.log_levels_policy.LogLevelsPolicy.should_evaluate_extract p =
      actor_interop.log_levels_policy.LogLevelsPolicy.is_enabled p.on_element := by
  unfold actor_interop.log_levels_policy.LogLevelsPolicy.should_evaluate_extract
  rfl

/- Informal: default log levels match Pekko `DefaultLogLevels` (`Ops.scala:1749-1750`). -/
theorem default_log_levels_match_pekko :
    actor_interop.log_levels_policy.LogLevelsPolicy.defaults =
      ok { on_element := .Debug, on_finish := .Debug, on_failure := .Error } := by
  unfold actor_interop.log_levels_policy.LogLevelsPolicy.defaults
  rfl

end StreamStage9.Proofs
