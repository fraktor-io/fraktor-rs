# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: ReceiveTimeout setting, rescheduling, firing, stop, restart, child termination hooks, zero-delay startup, and typed notifications
  Acceptance examples derived in reverse from the invariants, transitions, and witnesses of receive_timeout.qnt and typed_receive_timeout.qnt (reverse-draft).
  Runs in which a mutated version breaks an invariant (negative controls) are not scenarios and are linked to EARS in links.yaml under negative_control_runs.

  @SCN-RT-001 @EARS-RT-001 @EARS-RT-002 @status:reverse-draft
  Scenario: Setting a finite timeout schedules it, and returning to infinite or unspecified cancels it
    Given the actor cell's receive timeout is unspecified and the task is empty
    When the actor cell finishes processing a message that sets the receive timeout to a positive finite duration (including the check after processing)
    Then the timeout task is scheduled and the generation advances by one
    When the actor cell finishes processing a message that changes the receive timeout to infinite or unspecified (including the check after processing)
    Then the timeout task becomes empty again

  @SCN-RT-002 @EARS-RT-003 @status:reverse-draft
  Scenario: Processing a regular message schedules the finite timeout deadline again
    Given a finite receive timeout is scheduled on the actor cell
    When processing a regular message that affects the timeout (its handler does not change the receive timeout setting)
    Then the timeout task is updated to a new-generation scheduled state

  @SCN-RT-003 @EARS-RT-004 @status:reverse-draft
  Scenario: NotInfluenceReceiveTimeout messages leave both the scheduled deadline and the fired task unchanged, and the timeout is rescheduled after ReceiveTimeout processing
    Given a finite receive timeout deadline is scheduled on the actor cell
    When processing a NotInfluenceReceiveTimeout message without changing the setting
    Then the scheduled deadline does not move
    When the deadline is reached and ReceiveTimeout is queued, and then a NotInfluenceReceiveTimeout message is processed without changing the setting
    Then the timeout task remains in the fired state
    When processing the queued ReceiveTimeout (its handler does not change the receive timeout setting)
    Then ReceiveTimeout is delivered once and the timeout task returns to the scheduled state

  @SCN-RT-004 @EARS-RT-005 @EARS-RT-006 @status:reverse-draft
  Scenario: ReceiveTimeout fired on deadline arrival is queued exactly once without a sender (noSender)
    Given a finite receive timeout is scheduled on the actor cell
    When the scheduled deadline is reached
    Then the timeout task becomes fired and exactly one senderless ReceiveTimeout is queued

  @SCN-RT-005 @EARS-RT-007 @status:reverse-draft
  Scenario: Clearing the timeout after firing still delivers the ReceiveTimeout already queued
    Given a finite receive timeout fired and one ReceiveTimeout is queued in the mailbox
    When the actor cell finishes processing a message that changes the receive timeout to unspecified (including the check after processing) and then processes the queued ReceiveTimeout (its handler does not change the receive timeout setting)
    Then the timeout task becomes empty and one ReceiveTimeout is delivered

  @SCN-RT-006 @EARS-RT-001 @EARS-RT-005 @EARS-RT-007 @status:reverse-draft
  Scenario: Setting a finite timeout again while a ReceiveTimeout waits schedules a new deadline and preserves two deliveries
    Given a finite receive timeout fired and one ReceiveTimeout is queued in the mailbox
    When the actor cell finishes processing a message that sets the receive timeout again to a positive finite duration (including the check after processing) and the new deadline is then reached
    Then two ReceiveTimeout messages are queued in the mailbox
    When processing the two ReceiveTimeout messages in order (their handler does not change the receive timeout setting)
    Then both ReceiveTimeout messages are delivered

  @SCN-RT-007 @EARS-RT-008 @status:reverse-draft
  Scenario: Stopping the actor cancels the scheduled timeout so it does not fire
    Given a finite receive timeout is scheduled on the actor cell
    When the actor cell is stopped
    Then the timeout task becomes empty and no subsequent deadline arrival occurs

  @SCN-RT-008 @EARS-RT-009 @status:reverse-draft
  Scenario: If creation processing and lifecycle hooks do not change the setting, restart preserves the receive timeout setting and the pending ReceiveTimeout and reschedules the deadline
    Given a finite receive timeout fired and one ReceiveTimeout remains in the mailbox
    And creation processing (constructor and factory) and lifecycle hooks (including preStart called by the default postRestart) do not change the receive timeout setting
    When the actor cell restarts after failure
    Then the receive timeout remains finite, a new deadline is scheduled, and one pending ReceiveTimeout also remains

  @SCN-RT-009 @EARS-RT-010 @status:reverse-draft
  Scenario: If the child actor termination hook does not change the setting, the parent's timeout deadline stays in place
    Given a finite receive timeout is scheduled on the parent actor cell
    And child termination does not complete a pending restart, creation, or stop
    When the child actor termination hook runs without changing the setting
    Then the parent's timeout task and generation remain unchanged

  @SCN-RT-010 @EARS-RT-010 @status:reverse-draft
  Scenario: Even if the child actor termination hook clears the timeout, the existing deadline remains and is cleared after firing and delivery
    Given a finite receive timeout is scheduled on the parent actor cell
    And child termination does not complete a pending restart, creation, or stop
    When the child actor termination hook changes the receive timeout to unspecified
    Then the existing timeout task remains in the scheduled state
    When that deadline is reached and the queued ReceiveTimeout is processed (its handler does not change the receive timeout setting)
    Then one ReceiveTimeout is delivered and the check after processing leaves the timeout task empty

  @SCN-RT-011 @EARS-RT-010 @status:reverse-draft
  Scenario: A setting change in the child actor termination hook takes effect when the next regular or NotInfluenceReceiveTimeout message is processed
    Given the parent actor cell's receive timeout is unspecified and the task is empty
    And child termination does not complete a pending restart, creation, or stop
    When the child actor termination hook sets a receive timeout to a positive finite duration
    Then the task remains empty at that point
    When the next regular message or NotInfluenceReceiveTimeout message is processed (its handler does not change the receive timeout setting)
    Then the deadline is scheduled at the check after that processing

  @SCN-RT-012 @EARS-RT-011 @status:reverse-draft
  Scenario: If a PoisonPill arrives first at startup with a zero-delay timeout in preStart, both zero-delay timeouts are discarded to deadLetters
    Given a PoisonPill has been queued before startup for an actor that sets a zero-delay receive timeout in preStart
    And the PoisonPill is the first message processed
    When startup and PoisonPill processing complete
    Then the actor stops and both zero-delay ReceiveTimeout messages, one sent before processing the PoisonPill and one after, are discarded without delivery

  @SCN-RT-013 @EARS-RT-012 @status:reverse-draft
  Scenario: With a dispatcher that executes in submission order, no prior messages, and no stop, when the FSM's zero-delay StateTimeout and zero-delay ReceiveTimeout overlap, StateTimeout arrives first, followed by ReceiveTimeout
    Given the dispatcher executes zero-delay sends in submission order
    And no other messages were queued for the FSM actor before startup
    And the StateTimeout handler does not stop the actor
    And the FSM actor starts with both a zero-delay StateTimeout and a zero-delay receive timeout set
    When the zero-delay messages at startup are delivered
    Then StateTimeout arrives first, followed by the zero-delay ReceiveTimeout

  @SCN-RT-014 @EARS-RT-001 @status:reverse-draft
  Scenario: Changing the setting in a NotInfluenceReceiveTimeout message handler schedules the deadline again with the changed setting
    Given the actor cell's receive timeout is unspecified or a positive finite deadline is scheduled
    When the NotInfluenceReceiveTimeout message handler sets the receive timeout to a positive finite duration
    Then the timeout task enters the new-generation scheduled state at the check after the handler

  @SCN-RT-015 @EARS-RT-013 @status:reverse-draft
  Scenario: A receive timeout set by a typed behavior delivers its retained notification on each deadline
    Given the typed actor has not set a receive timeout
    When the behavior sets a receive timeout with notification a, processes other messages, and then the deadline passes
    Then the behavior receives notification a
    When the deadline passes again
    Then the behavior receives notification a once more
    When the behavior sets it again with notification b and then the deadline passes
    Then the behavior receives notification b

  @SCN-RT-016 @EARS-RT-013 @status:reverse-draft
  Scenario: When a reset that races the deadline is processed first, ReceiveTimeout delivers the new notification
    Given the typed behavior has set a receive timeout with notification a
    When the reset with notification b remains queued in the mailbox as the deadline passes, and ReceiveTimeout is queued behind it
    Then the behavior receives notification b rather than notification a

  @SCN-RT-020 @EARS-RT-013 @status:reverse-draft
  Scenario: Even if another message racing the deadline is processed first, ReceiveTimeout delivers the retained notification
    Given the typed behavior has set a receive timeout with notification a
    When a message that does not change the setting remains queued in the mailbox as the deadline passes, and ReceiveTimeout is queued behind it
    Then the behavior receives notification a after that message

  @SCN-RT-017 @EARS-RT-014 @status:reverse-draft
  Scenario: A ReceiveTimeout arriving after cancellation is discarded
    Given the typed behavior has set a receive timeout with notification a
    When the behavior cancels the receive timeout and a classic ReceiveTimeout then arrives at the actor
    Then the behavior receives nothing, and the actor continues answering other messages

  @SCN-RT-021 @EARS-RT-014 @status:reverse-draft
  Scenario: A ReceiveTimeout queued behind cancellation is discarded
    Given the typed behavior has set a receive timeout with notification a and its deadline remains active
    When the cancellation remains queued in the mailbox as the deadline passes, and ReceiveTimeout is queued behind it
    Then the behavior receives nothing

  @SCN-RT-018 @EARS-RT-014 @status:reverse-draft
  Scenario: If the behavior cancels the timeout while processing the notification, nothing arrives afterward
    Given the typed behavior has set a receive timeout with notification a and cancels the receive timeout while processing notification a
    When the deadline passes and notification a is received, then a classic ReceiveTimeout arrives at the actor once more
    Then the behavior receives notification a exactly once

  @SCN-RT-019 @EARS-RT-015 @status:reverse-draft
  Scenario: A ReceiveTimeout queued behind a stop does not arrive
    Given the typed behavior has set a receive timeout with notification a
    When the stop command remains queued in the mailbox as the deadline passes, and ReceiveTimeout is queued behind it
    Then the actor stops and the behavior does not receive notification a

  @SCN-RT-022 @EARS-RT-003 @EARS-RT-004 @status:reverse-draft
  Scenario: Identify and NotInfluenceReceiveTimeout do not move the deadline, and a regular message schedules the deadline again
    Given a finite receive timeout is scheduled on the actor cell
    When Identify and NotInfluenceReceiveTimeout messages are processed in sequence without changing the setting
    Then the scheduled deadline and generation do not change
    When a regular message is processed without changing the setting
    Then the timeout task is updated to a new-generation scheduled state

  @SCN-RT-023 @EARS-RT-001 @EARS-RT-005 @status:reverse-draft
  Scenario: A fired ReceiveTimeout carries the Duration of the configured finite timeout
    Given the actor cell's receive timeout is unspecified
    When the receive timeout is set to a specific finite duration and the scheduled deadline is reached
    Then the fired ReceiveTimeout holds the same Duration as the configured finite duration

  @SCN-RT-024 @EARS-RT-004 @status:reverse-draft
  Scenario: A NotInfluenceReceiveTimeout message sent periodically by Timers preserves the receive timeout deadline
    Given a finite receive timeout is scheduled on the actor cell
    When processing a NotInfluenceReceiveTimeout message sent via Timers
    Then the scheduled deadline and generation do not change, and on deadline arrival a ReceiveTimeout with the configured Duration is queued

  @SCN-RT-025 @EARS-RT-001 @status:reverse-draft
  Scenario: Even if the timeout is changed multiple times within a NotInfluenceReceiveTimeout handler, it is rescheduled exactly once with the last setting
    Given a finite receive timeout is scheduled on the actor cell
    When the receive timeout is changed to another value and then returned to the original finite duration within one NotInfluenceReceiveTimeout handler
    Then the check after the handler schedules a new-generation deadline with the Duration of the last setting

  @SCN-RT-026 @EARS-RT-001 @EARS-RT-009 @status:reverse-draft
  Scenario: A receive timeout first set in preStart during restart is scheduled immediately at the finishRecreate check
    Given the actor cell's receive timeout is unspecified and the task is empty
    When the actor cell restarts after failure and first sets a finite receive timeout in preStart during restart
    Then the deadline is scheduled at the finishRecreate check, and on deadline arrival a ReceiveTimeout with the configured Duration is queued
