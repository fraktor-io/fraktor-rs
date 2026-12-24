# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Classic FSM termination, transformation, transitions, timers, construction, and handle re-entry
  These reverse-draft acceptance scenarios come from the invariants, transitions, and witnesses in
  fsm_termination.qnt, fsm_transform.qnt, fsm_transition.qnt, fsm_timing.qnt, fsm_construction.qnt, and fsm_handle_reentry.qnt.
  Runs that violate an invariant in a mutant are negative controls. Instead of listing them as scenarios, links.yaml connects them to EARS requirements through negative_control_runs.

  @SCN-FSM-001 @EARS-FSM-001 @status:reverse-draft
  Scenario: A normal stop from the state function calls onTermination once and the FSM holds no state after stopping
    Given the FSM is running in state 1 with data 1
    When the state function returns a normal stop
    Then onTermination is called exactly once with stop reason Normal, state 1, and data 1
    And the stopped FSM holds no state

  @SCN-FSM-002 @EARS-FSM-002 @status:reverse-draft
  Scenario: A stop with new state data passes the updated data to onTermination
    Given the FSM is running
    When the state function requests a stop with a reason and new state data
    Then onTermination receives the new state data and the stop reason

  @SCN-FSM-003 @EARS-FSM-001 @status:reverse-draft
  Scenario: A transition to an undefined state records the failure reason and an external stop does not call onTermination a second time
    Given the FSM is running
    When the state function uses goto to target an undefined state and the FSM is then stopped externally
    Then onTermination is called exactly once with the failure reason for the undefined state

  @SCN-FSM-004 @EARS-FSM-001 @status:reverse-draft
  Scenario: When normal handling clears the stop reason after an undefined-state transition, an external stop reports Shutdown
    Given the FSM has recorded a failure reason after a transition to an undefined state
    When subsequent processing clears the stop reason and an external stop follows
    Then onTermination is called again with Shutdown for the external stop

  @SCN-FSM-005 @EARS-FSM-003 @status:reverse-draft
  Scenario: A state function wrapped in transform applies using only to accepted events and lets other events fall through
    Given state 0 uses transform and using to map the result to state 1
    When an accepted event is sent
    Then using is applied once and the FSM transitions to state 1
    When the FSM is recreated and receives an event it does not accept while still in state 0
    Then using is not called and the event falls through

  @SCN-FSM-006 @EARS-FSM-004 @status:reverse-draft
  Scenario: stay sends no transition notification and goto targeting the current state notifies live subscribers
    Given subscriber 1 is subscribed to the FSM's transition notifications
    When the state function returns stay
    Then no transition notification reaches subscriber 1
    When the state function uses goto to target the current state
    Then a transition notification for the same state reaches subscriber 1

  @SCN-FSM-007 @EARS-FSM-005 @status:reverse-draft
  Scenario: A subscriber receives the current state on resubscribing after unsubscribing
    Given subscriber 1 subscribed to the FSM's transition notifications and then unsubscribed
    When subscriber 1 resubscribes to transition notifications
    Then a notification of the current state reaches subscriber 1

  @SCN-FSM-008 @EARS-FSM-006 @status:reverse-draft
  Scenario: A stopped subscriber is removed from the list after the termination notification is processed and receives no transition notifications
    Given subscriber 1 has subscribed to transition notifications and the FSM was not watching it before it subscribed
    When subscriber 1 stops and the FSM then changes state and processes the termination notification
    Then the FSM sends no transition notification to subscriber 1 and the subscriber list becomes empty

  @SCN-FSM-009 @EARS-FSM-007 @status:reverse-draft
  Scenario: onTransition can read the previous and next state data and nextStateData is empty after the transition
    Given the FSM is running with state data 0
    When the state data is updated to 1 and a state transition occurs
    Then onTransition receives the previous data 0 and the next data 1
    And nextStateData is empty after the transition completes

  @SCN-FSM-010 @EARS-FSM-008 @status:reverse-draft
  Scenario: The FSM processes messages unstashed during a transition in the new state
    Given the FSM has stashed messages in state 0
    When the FSM unstashes the messages while transitioning to state 1
    Then the FSM processes the unstashed messages in state 1

  @SCN-FSM-011 @EARS-FSM-009 @status:reverse-draft
  Scenario: The default state timeout is re-armed by transitions, stays, and unhandled events, and each deadline fires only once
    Given state A has a default state timeout set
    When the FSM enters state A, stays in state A, or receives an unhandled event in that state
    Then the state timeout is re-armed and each deadline fires at most once

  @SCN-FSM-012 @EARS-FSM-010 @status:reverse-draft
  Scenario: A finite forMax duration overrides the default, and infinity cancels the state timeout
    Given the FSM has states with and without a state timeout
    When the FSM specifies a finite duration with forMax on a transition to a state without a default
    Then the state timeout is set
    When the FSM sets forMax to infinity in a state with a default
    Then no new state timeout is set

  @SCN-FSM-013 @EARS-FSM-011 @status:reverse-draft
  Scenario: After a state timeout is accepted, a transition sets a new deadline only when the target state has a default
    Given the default state timeout fires in the current state
    When the FSM moves to the target state
    Then the FSM rejects state timeout markers from older generations and manages the deadline according to the destination state's default

  @SCN-FSM-014 @EARS-FSM-012 @status:reverse-draft
  Scenario: A one-shot named timer fires exactly once with deadLetters as the sender and leaves the table
    Given the FSM has started a one-shot named timer
    When the timer expires and is accepted
    Then the message reaches the FSM itself exactly once with deadLetters as the sender and the timer is removed from the table

  @SCN-FSM-015 @EARS-FSM-011 @status:reverse-draft
  Scenario: Cancelling a named timer prevents delivery even with a queued marker or a subsequent exception
    Given the FSM has started a named timer
    When a stale marker arrives after cancellation or the FSM cancels the timer before an exception
    Then the FSM discards the stale marker and the cancelled timer does not fire

  @SCN-FSM-016 @EARS-FSM-011 @status:reverse-draft
  Scenario: Starting a named timer preserves the state timeout and a transition triggered by its marker invalidates older state timeout markers
    Given the FSM uses a state timeout and named timers together
    When a named timer is started
    Then the state timeout is not invalidated
    When an old state timeout marker arrives after a named timer marker triggers a transition
    Then the FSM discards the old state timeout marker because the generations differ

  @SCN-FSM-017 @EARS-FSM-012 @status:reverse-draft
  Scenario: A repeating timer stays in the table until cancelled and registering it again with a zero period cancels the old reservation
    Given the FSM has started a named repeating timer
    When the FSM cancels the timer while it fires repeatedly or registers it again with a zero period
    Then the timer stays in the table until cancellation and the old reservation stops firing after cancellation or registration with a zero period

  @SCN-FSM-018 @EARS-FSM-013 @status:reverse-draft
  Scenario: On restart the FSM discards named timer markers from the old instance and accepts only state timeout markers matching the current generation
    Given the FSM restarts with timer markers still in the queue
    When a named timer marker and a state timeout marker from the old instance arrive
    Then the FSM discards the named timer marker from the old instance and accepts the state timeout marker only if its generation matches the current one

  @SCN-FSM-019 @EARS-FSM-014 @status:reverse-draft
  Scenario: A named timer above the delay limit is not reserved, and the state timeout limit is checked after the transition
    Given the scheduler's tick duration determines the delay limit
    When the FSM tries to start a named timer above the limit, the scheduler makes no reservation
    And the FSM checks the state timeout limit after applying the transition

  @SCN-FSM-020 @EARS-FSM-015 @status:reverse-draft
  Scenario: A normal stop or an external stop cancels all state timeouts and named timers
    Given the FSM has no stop reason recorded and holds a state timeout and a named timer
    When the FSM stops
    Then all timers are cancelled and do not fire after stopping

  @SCN-FSM-021 @EARS-FSM-015 @status:reverse-draft
  Scenario: Timer handling follows Pekko's rules for undefined states and previously recorded stop reasons
    Given the FSM uses goto to target an undefined state or has already recorded a stop reason
    When a timer is scheduled or expires, or the FSM stops
    Then a transition to an undefined state cancels the timers unless a previously recorded stop reason prevents cleanup

  @SCN-FSM-022 @EARS-FSM-016 @status:reverse-draft
  Scenario: An initialize failure during construction or in preStart is reported exactly once, only to termination handlers already registered
    Given the FSM is constructed with an undefined initial state
    When initialize fails before or after a termination handler is registered
    Then only the handlers registered at the time of failure are notified exactly once, and handlers registered later are not called
    And the notification comes before initialize returns

  @SCN-FSM-023 @EARS-FSM-017 @status:reverse-draft
  Scenario: Timers started during construction follow the rules for initialization failure, excessive delays, and stops
    Given the FSM starts or cancels a named timer during construction
    Then the request reaches the scheduler at the call
    When the FSM starts after construction, initialize fails, a delay exceeds the limit, the constructor fails, or the FSM stops
    Then only the timers allowed by the rules remain active

  @SCN-FSM-024 @EARS-FSM-018 @status:reverse-draft
  Scenario: The FSM handle runs user code outside the lock and returns the previous snapshot for reentrant reads during an update
    Given the FSM handle has state and data set
    When user code reenters the handle to read it during an update or a read
    Then the handle runs user code without holding the lock and returns the pre-update snapshot during the update

  @SCN-FSM-025 @EARS-FSM-019 @status:reverse-draft
  Scenario: initialize sets the state timeout according to the initial state and any override
    Given the FSM has an initial state specified
    When initialize is called
    Then the timeout is set if the defined initial state has a default or a finite override
    And no timeout is set if there is neither a default nor an override
    And no timeout is set if infinity is specified
    And if the initial state is undefined, no timeout is set and a failure reason is recorded

  @SCN-FSM-026 @EARS-FSM-020 @status:reverse-draft
  Scenario: Replies attached to an applied transition arrive in registration order
    Given the state function attaches multiple replies to the result
    When the transition target is a defined state and the transition is applied
    Then the replies arrive in registration order
    When the state function returns a stop
    Then the replies arrive in registration order before termination processing
    When the FSM is rebuilt and a transition to an undefined state is attempted
    Then no replies arrive

  @SCN-FSM-027 @EARS-FSM-021 @status:reverse-draft
  Scenario: Registering a new whenUnhandled handler replaces the previous one
    Given the FSM has a handler for unhandled event A
    When whenUnhandled replaces it with a handler for event B
    Then event B is handled by the new handler
    And event A is passed to default handling

  @SCN-FSM-028 @EARS-FSM-022 @status:reverse-draft
  Scenario: The initial transition uses the settings at the time initialize was called
    Given the FSM called initialize with state 1 as the initial state
    Then the transition handlers hear the initial transition before the constructor goes on
    When a transition handler is registered afterwards
    Then that handler does not receive the initial transition notification
    When a timeout for state 1 is registered afterwards
    Then that timeout is not set by the initial transition
    When state 2 is specified with start_with afterwards
    Then state 1 is used for the initial transition

  @SCN-FSM-029 @EARS-FSM-023 @status:reverse-draft
  Scenario: Events, transitions, and timers are logged when the settings allow it
    Given the debug setting and DEBUG level of LoggingFSM are enabled
    When go starts a timer and moves the FSM to state 2 and stop cancels the timer
    Then the log records an event, a timer start, a transition, an event, and a timer cancellation in that order
    When the same operations are performed in an FSM with the debug setting disabled
    Then no debug log is emitted

  @SCN-FSM-030 @EARS-FSM-024 @status:reverse-draft
  Scenario: The rolling log returns the state and data recorded before each event was processed, oldest first
    Given the log depth of LoggingFSM is 3
    When the FSM processes log, count, log, count, log in that order
    Then the last read returns log, count, log with data values 1, 1, 2
    When the log is read with the log depth set to 0
    Then an empty log is returned
