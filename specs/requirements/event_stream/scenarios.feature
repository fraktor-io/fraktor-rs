# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Subscribing, delivering, unsubscribing, log control, and suppression in EventStream, EventBus, DeadLetterListener, and TestEventListener
  These acceptance examples derive from the invariants, transitions, and witnesses of the 10 .qnt files in the event_stream domain (reverse-draft).
  Runs that violate invariants in deliberately broken versions are negative controls. The negative_control_runs section of links.yaml links them directly to EARS without creating scenarios.

  @SCN-ES-001 @EARS-ES-001 @status:reverse-draft
  Scenario: A subscriber of a parent channel receives events of descendant channels even when the inheritance relationship is declared later
    Given subscriber "First" subscribes to "Parent" and subscriber "Second" subscribes to "Child" in the EventStream
    When the inheritance relationships "Leaf -> Child" and "Child -> Parent" are declared and an event is published to "Child" and "Leaf"
    Then both "First" and "Second" receive the events of "Child" and "Leaf"

  @SCN-ES-002 @EARS-ES-002 @status:reverse-draft
  Scenario: A logger restarted at a lower log level receives only logs at or below that level
    Given the logger has started at Debug level
    When the logger is restarted at Error level and Debug, Info, Warning, and Error logs are published
    Then the logger receives only the Error log

  @SCN-ES-003 @EARS-ES-003 @status:reverse-draft
  Scenario: Events delivered from the EventStream to subscribers and loggers always have the sender Actor.noSender
    Given a subscriber and an Info-level logger are registered in the EventStream
    When an event is published to the normal channel and to the Info log channel
    Then both the subscriber and the logger receive the event with the sender Actor.noSender

  @SCN-ES-004 @EARS-ES-004 @status:reverse-draft
  Scenario: The InitializeLogger request uses a temporary reply address as its sender when a logger starts
    Given the EventStream is running
    When a logger is started at Info level
    Then the sender of the InitializeLogger request is a temporary reply address instead of the logger itself

  @SCN-ES-005 @EARS-ES-005 @status:reverse-draft
  Scenario: Log level changes from multiple contexts are serialized and after completion the logger subscriptions match the saved level
    Given the log level of the EventStream is 2 and the logger subscribes to levels 1 and 2
    When context 1 completes a change to level 4 and afterwards context 2 changes the level to 1
    Then while context 1 is executing, context 2 does not enter, and after completion the saved level 1 matches the logger subscriptions

  @SCN-ES-006 @EARS-ES-006 @status:reverse-draft
  Scenario: The same context can reenter setLogLevel during a log level change without waiting for itself
    Given context 1 holds the guard for a change to log level 3
    When context 1 requests a nested change to log level 2 and both changes complete
    Then the context never waits for itself and the guard depth returns to 0

  @SCN-ES-007 @EARS-ES-007 @status:reverse-draft
  Scenario: Only 1 UnhandledMessageForwarder starts even when multiple callers try to start it
    Given UnhandledMessageForwarder has not been started yet
    When 2 callers try to start UnhandledMessageForwarder
    Then only 1 UnhandledMessageForwarder is started

  @SCN-ES-008 @EARS-ES-008 @status:reverse-draft
  Scenario: The first caller wins the race to initialize EventStreamUnsubscriber and only 1 caller succeeds
    Given debug is enabled and 1 existing subscriber is registered in an EventStream with a boundary
    When 3 callers race to initialize the unsubscriber
    Then the stream registers exactly 1 unsubscriber from the first caller, emits 1 initialization Debug event and 2 rejection Debug events, and registers the existing subscriber with the winner

  @SCN-ES-009 @EARS-ES-009 @status:reverse-draft
  Scenario: A subscriber added concurrently during unsubscriber initialization is also registered without being lost
    Given caller 1 has just installed the unsubscriber in an EventStream with a boundary
    When subscribers 1 and 2 are added concurrently before and after the snapshot of the initial subscribers
    Then after quiescence both subscribers 1 and 2 are registered with the winner's unsubscriber

  @SCN-ES-010 @EARS-ES-010 @status:reverse-draft
  Scenario: In an EventStream without a boundary, unsubscriber initialization is rejected without registering or logging
    Given an EventStream without a boundary exists
    When a caller invokes initialization of the unsubscriber
    Then the slot stays empty and no Debug events are emitted for initialization or rejection

  @SCN-ES-011 @EARS-ES-011 @status:reverse-draft
  Scenario: Unsubscribing from the last channel or from all channels stops the watch even if the Debug recipient fails
    Given a subscriber subscribes to 2 channels and is watched, and the Debug recipient is configured to fail
    When the subscriber leaves all channels individually or unsubscribe-all is called
    Then the unsubscribe notice reaches the unsubscriber before Debug is published, and watching of the subscriber stops

  @SCN-ES-012 @EARS-ES-012 @status:reverse-draft
  Scenario: At startup the system starts the unsubscriber, starts a DeadLetterListener if configured, and unsubscribes stopped subscribers
    Given the actor system is in its initial state
    When the system and the unsubscriber start with each setting of log-dead-letters (on and off) and a subscriber stops in each case
    Then a DeadLetterListener is watched according to the configuration, and the stopped subscriber is removed from the subscription list

  @SCN-ES-013 @EARS-ES-013 @status:reverse-draft
  Scenario: Termination removes subscribers that stop while subscribed, are already stopped at registration, stop before registration arrives, or belong to another system
    Given EventStreamUnsubscriber is running
    When a subscriber of the same system or of a different system stops, or a stopped actor is registered for subscription
    Then after the termination notice is processed, that actor is removed from the subscription list

  @SCN-ES-014 @EARS-ES-014 @status:reverse-draft
  Scenario: The unsubscriber rechecks the latest subscription table and keeps the watch when concurrent subscription and unsubscription notices arrive out of order
    Given EventStreamUnsubscriber is watching subscriber 1
    When an unsubscribe is followed by a resubscribe and the unsubscribe notice arrives later than the resubscribe notice
    Then the unsubscriber re-checks the latest subscription table and keeps the watch on subscriber 1

  @SCN-ES-015 @EARS-ES-015 @status:reverse-draft
  Scenario: The ActorEventBus delivers per classifier without duplicates in ActorRef.compareTo order regardless of registration order
    Given the event bus of ManagedActorClassification is empty
    When subscribers are registered to 2 classifiers in reverse order and with duplicates, and some are unsubscribed
    Then each classifier has an independent delivery order that always follows ActorRef.compareTo in ascending order

  @SCN-ES-016 @EARS-ES-016 @status:reverse-draft
  Scenario: When a watched subscriber that is also a classifier stops, it is unsubscribed from both the subscriber side and the classifier side
    Given actor 3 is registered in the event bus as both a subscriber and classifier 2
    When actor 3 stops or a Register message is processed after actor 3 has stopped
    Then actor 3 is removed from both the subscriber side and the classifier side, and the stop of an unwatched actor does not change the table
    And if deleting classifier 2 leaves a gap in the sequence numbers, subsequent Register and Unregister messages are held and no Debug events are emitted for adding or removing watches

  @SCN-ES-017 @EARS-ES-017 @EARS-ES-033 @status:reverse-draft
  Scenario: Removing 1 subscription in the ActorEventBus stops the watch even when the subscriber has multiple classifiers
    Given subscriber 0 subscribes to classifier 1 and classifier 2
    When subscriber 0 is unsubscribed from classifier 1
    Then even though the pair for classifier 2 remains, the watch on subscriber 0 is removed
    And events of classifier 2 reach subscriber 0 until that pair is also unsubscribed

  @SCN-ES-018 @EARS-ES-018 @status:reverse-draft
  Scenario: Events delivered from the ActorEventBus to classifier subscribers have the sender Actor.noSender
    Given live subscribers are registered in classifier 1 and classifier 2
    When an event is published to classifier 1 and classifier 2
    Then the sender for every subscriber that received a delivery is Actor.noSender

  @SCN-ES-019 @EARS-ES-019 @status:reverse-draft
  Scenario: Dropping ownership of the ActorEventBus or EventStream releases the registration table and the strong reference to the forwarder
    Given the registrations of the ActorEventBus and the UnhandledMessageForwarder of the EventStream are active
    When the ActorEventBus itself is dropped and the system relinquishes ownership of the EventStream
    Then the registration table and the strong reference are released

  @SCN-ES-020 @EARS-ES-020 @status:reverse-draft
  Scenario: DeadLetterListener pauses at the count limit and reports the number of unlogged events when logging resumes on the first unsuppressed event after the pause expires
    Given DeadLetterListener is running with a count limit or in unlimited mode
    When it receives both unsuppressed and suppressed dead letters and the pause expires after the count reaches the limit
    Then it pauses at the limit, reports the number of unlogged events and resumes logging on the first unsuppressed event after the pause expires, and never pauses in unlimited mode

  @SCN-ES-021 @EARS-ES-021 @status:reverse-draft
  Scenario: Neither a stopped Info subscriber in unlimited mode nor a stale stop notice after listener replacement causes a loop or stops the wrong listener
    Given DeadLetterListener is running in unlimited mode or count-limited mode
    When a delivery goes to a stopped Info subscriber or the listener is replaced after reaching the limit and the old stop notice is processed
    Then no infinite cycle occurs and the new listener after the replacement stays alive

  @SCN-ES-022 @EARS-ES-022 @status:reverse-draft
  Scenario: Dead letter logging is suppressed during a terminating shutdown with log-dead-letters-during-shutdown off
    Given log-dead-letters-during-shutdown is off and DeadLetterListener is running
    When a dead letter is received after entering a shutdown that includes termination
    Then the listener writes no new log lines and treats the event as suppressed by shutdown

  @SCN-ES-023 @EARS-ES-023 @status:reverse-draft
  Scenario: With log-dead-letters-during-shutdown on, or during a non-terminating shutdown, dead letter logging continues
    Given DeadLetterListener is running
    When a dead letter arrives during a terminating shutdown with shutdown logging on or during a non-terminating shutdown, including one caused by a reason override
    Then the listener logs the dead letter without suppressing it

  @SCN-ES-024 @EARS-ES-024 @status:reverse-draft
  Scenario: TestEventListener warns about direct and routed DeadLetters while running, and unsubscribes after stopping
    Given a TestEventListener has started without an EventFilter
    When direct and routed DeadLetters of normal messages are sent while it is running, and then it is stopped and another DeadLetter is sent
    Then the listener emits warnings for the 2 events received while running, unsubscribes after stopping, and emits no further warnings

  @SCN-ES-025 @EARS-ES-025 @status:reverse-draft
  Scenario: Loggers that fail to answer InitializeLogger correctly do not start, and only a missing response triggers a warning
    Given the EventStream is running
    When startup is attempted for a logger that responds correctly, a logger that does not respond, and a logger that responds incorrectly
    Then only the logger that responds correctly starts, a missing response triggers a warning and leaves the log level unchanged, and an incorrect response results in neither startup nor a warning

  @SCN-ES-026 @EARS-ES-026 @status:reverse-draft
  Scenario: When a logger starts normally, Debug for logger started and Default Loggers started is emitted
    Given the EventStream is running
    When a normally responding logger is started at Debug level or Info level
    Then Debug events for logger started and Default Loggers started are published

  @SCN-ES-027 @EARS-ES-027 @status:reverse-draft
  Scenario: With debug disabled, the EventStream emits no Debug events for successful or rejected unsubscriber initialization
    Given debug is disabled and 1 existing subscriber is registered in an EventStream with a boundary
    When 3 callers race to initialize the unsubscriber
    Then exactly 1 caller succeeds, the first to arrive, and the winner registers the existing subscriber without any initialization or rejection Debug events

  @SCN-ES-028 @EARS-ES-028 @status:reverse-draft
  Scenario: The EventFilter in TestEventListener distinguishes matches from events that pass through based on errors, warnings, and cause types
    Given TestEventListener has started
    When each filter ClassicError, TypedAnError, NoCauseError, and ClassicWarning is configured and log events are sent
    Then the match count and the pass count are recorded according to the match rule of each filter

  @SCN-ES-029 @EARS-ES-029 @status:reverse-draft
  Scenario: subscribe with a null subscriber is rejected without changing the subscription table
    Given subscriber A1 subscribes to channel Cc in the EventStream
    When subscribe to channel Cc is called with a null subscriber
    Then subscribe is rejected, the subscription table is unchanged, and an event published to Cc reaches A1

  @SCN-ES-030 @EARS-ES-029 @status:reverse-draft
  Scenario: Individual unsubscribe and unsubscribe-all with a null subscriber are rejected without changing the subscription table
    Given subscriber A1 subscribes to channel Cc in the EventStream
    When unsubscribe of channel Cc and unsubscribe-all are called with a null subscriber
    Then both calls are rejected, the subscription table is unchanged, and events published to Cc and CcAtBt reach A1

  @SCN-ES-031 @EARS-ES-030 @status:reverse-draft
  Scenario: Unsubscribing from a parent channel also removes child subscriptions on that branch and preserves subscriptions through other parents
    Given subscribers A1, A2, A3, and A4 subscribe to At, Bt, Cc, and CcAtBt respectively
    When A3 is individually unsubscribed from Cc and an event is published to Cc and CcAtBt
    Then no one receives the event on Cc, and A1, A2, and A4 receive the event on CcAtBt

  @SCN-ES-032 @EARS-ES-030 @status:reverse-draft
  Scenario: Unsubscribe-all removes the subscriber from both the parent channel and its subchannels
    Given subscribers A1, A2, A3, and A4 subscribe to At, Bt, Cc, and CcAtBt respectively
    When unsubscribe-all is called for A3 and an event is published to Cc and CcAtBt
    Then no one receives the event on Cc, and A1, A2, and A4 receive the event on CcAtBt

  @SCN-ES-033 @EARS-ES-030 @status:reverse-draft
  Scenario: Unsubscribing only one parent branch or a child channel of a multiple-inheritance subchannel of classes and traits keeps the unrelated parent branches and the parent channel subscription
    Given A1, A2, and A3 subscribe in combinations of classes and traits to At, Bt, and Cc, all of which have the multiple-inheritance subchannel CcAtBt as a child
    When A2 is unsubscribed from Cc, A3 is unsubscribed from CcAtBt, and branch isolation is checked by requesting removal from a parent with no subscription and by resubscribing
    Then A2 continues to receive CcAtBt via Bt, A3 is removed from CcAtBt while keeping the Cc subscription, and other branches do not interfere

  @SCN-ES-034 @EARS-ES-031 @status:reverse-draft
  Scenario: The 1-argument unsubscribe of ManagedActorClassification removes both registrations from the subscription table and removes the watch according to the sequence number
    Given the bus has a subscriber to multiple classifiers and a subscriber that is also a classifier
    When the 1-argument unsubscribeAll is called for the target subscriber
    Then the target subscriber is removed from all classifiers and from its own classifier registration, the watch is removed only when Unregister is processed, and Debug is emitted if debug is enabled
    And when a sequence number is missing due to deletion of a classifier including an empty registration, subsequent Register and Unregister are held, and the watch state does not change

  @SCN-ES-035 @EARS-ES-032 @status:reverse-draft
  Scenario: Subscribe and unsubscribe return success only when the target pair is added or removed
    Given there are no subscriptions in the Lookup, Scanning, and ManagedActorClassification buses
    When multiple pairs are registered, and duplicate registration and per-pair unsubscription are tried
    Then a new registration and unsubscription of an existing pair return true, and a duplicate registration and unsubscription of an unregistered pair return false
    And dropping the test subscribers of Lookup and Scanning requires no individual termination operation

  @SCN-ES-036 @EARS-ES-033 @status:reverse-draft
  Scenario: Only matching subscription pairs receive a published event
    Given the Lookup, Scanning, and ManagedActorClassification buses have multiple classifiers and subscribers
    When the same event is published repeatedly, 1 subscription pair is unsubscribed, and the event is published again
    Then each publication reaches each matching pair exactly 1 time and reaches neither the removed pair nor any non-matching pair
    And no one receives the event if no pair matches

  @SCN-ES-037 @EARS-ES-034 @status:reverse-draft
  Scenario: The end of a subscriber and a change of the subscriptions on another thread both take effect
    Given one thread uses a ManagedActorClassification bus while a subscriber stops on another thread
    When both threads change the subscription table, in any order of their steps
    Then the subscribe or unsubscribe has done what it answers, the stopped subscriber is not in the table, and its end is logged once for each time that the bus watched it
    And a subscriber that the call starts to watch has its registration logged before its end, and one that was watched before stays watched
    And a thread that finds the table in use by the other one waits for it and does not fail

  @SCN-ES-038 @EARS-ES-034 @status:reverse-draft
  Scenario: An event reaches the subscribers of the current table and not a subscriber whose end was told before
    Given one thread uses a ManagedActorClassification bus while a subscriber stops on another thread
    When an event is published after the end of the subscriber was told
    Then the event reaches each remaining subscriber and does not reach the stopped one

  @SCN-ES-039 @EARS-ES-034 @status:reverse-draft
  Scenario: A stopped subscriber leaves the table one subscription at a time
    Given a ManagedActorClassification bus and a subscriber that has several subscriptions and may be a classifier too
    When the subscriber stops while another thread uses the bus
    Then it leaves the table first as a classifier with all its subscribers, and then one of its own subscriptions after the other
    And an event that is published in between is still sent to it through a subscription that is left
    And a subscription that another thread adds for it in between leaves the table too

  @SCN-ES-040 @EARS-ES-035 @status:reverse-draft
  Scenario: A real cause that is only called NoCause is kept, and Error.NoCause itself is not
    Given an application whose own cause is called NoCause
    When an error with that cause and an error with Error.NoCause are converted for the SLF4J logger
    Then the first keeps the cause and its message, and the second has no cause

  @SCN-ES-041 @EARS-ES-036 @status:reverse-draft
  Scenario: A missing message, an empty message and the text null stay apart
    Given a test kit that filters converted events by their message
    When events of each level arrive with a message, an empty one, the text null or none
    Then a message is kept, a missing one of an info or a debug event is the text null, and a missing one of a warning without a cause stays missing

  @SCN-ES-042 @EARS-ES-037 @status:reverse-draft
  Scenario: A typed subscriber receives the events of its class until it unsubscribes
    Given 1 typed actor is subscribed to AllDeadLetters and to DeadLetter, and another one to DeadLetter alone
    When a Dropped and a DeadLetter are published, the first actor unsubscribes, and a DeadLetter is published again
    Then the first actor has received each of the first 2 events exactly 1 time, and the other actor each DeadLetter
    And the first actor does not receive the last event
    And the same holds when an actor is subscribed to DeadLetter on the classic stream as well, before or after

  @SCN-ES-043 @EARS-ES-038 @status:reverse-draft
  Scenario: A typed subscriber receives the event that it was picked for before it unsubscribed
    Given another thread publishes a dead letter and has picked the typed actor that is subscribed to it
    When the actor unsubscribes, and may subscribe to another class, before that thread tells it
    Then the actor receives the event exactly 1 time, as the class that it was subscribed to when it was picked
    And an actor that subscribes in between does not receive the event

  @SCN-ES-044 @EARS-ES-039 @status:reverse-draft
  Scenario: A full mailbox makes a dead letter of a DeadLetter, and the one of a stopped actor drops it
    Given another thread publishes a DeadLetter and has picked 2 typed actors that are subscribed to it
    When both unsubscribe, the bounded mailbox of the first fills, and the second stops, before that thread tells them
    Then neither of them receives the DeadLetter, and the publisher goes on
    And exactly 1 dead letter follows, about the DeadLetter that the full mailbox turned away
    And the first actor receives the next DeadLetter once its mailbox has room again and it is subscribed again
