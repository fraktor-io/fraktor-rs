# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: DeathWatch registration, cancellation, termination notices, routing to closed actors, restart, and UID identification
  These acceptance examples are reverse-engineered from the invariants, transitions, and witnesses in death_watch.qnt (reverse-draft).
  Runs that violate an invariant in a broken model are negative controls. They link directly to EARS in negative_control_runs in links.yaml and have no scenarios.

  @SCN-DW-001 @EARS-DW-001 @status:reverse-draft
  Scenario: An actor cannot register a watch on itself
    Given the actor "w" is alive
    When "w" watches itself
    Then neither the watch list nor the list of watchers of "w" contains "w"

  @SCN-DW-002 @EARS-DW-002 @status:reverse-draft
  Scenario: Watching a live actor in another actor system yields a termination notice only after the stop
    Given the watcher "w" and a live actor "o" in another actor system are running
    When "w" watches "o" and "o" accepts the watch
    Then while "o" is alive, "w" receives no termination notice
    When "o" completes stopping and the termination notice is delivered to "w"
    Then "w" receives the termination notice for "o" exactly 1 time and no DeadLetter is emitted

  @SCN-DW-003 @EARS-DW-003 @status:reverse-draft
  Scenario: Unwatching a live actor removes the watcher from that actor's list of watchers
    Given the watcher "w" and the child actor "c" are alive
    When "w" watches "c" and "c" accepts, then "w" unwatches and "c" accepts the unwatch
    Then "c"'s list of watchers becomes empty

  @SCN-DW-004 @EARS-DW-016 @status:reverse-draft
  Scenario: Unwatching between receiving a termination notice and processing it discards the queued termination notice
    Given the watcher "w" is watching the closed actor "x" and the termination notice is queued in the normal queue
    When "w" unwatches "x" before normal processing and then processes the termination notice at the head of the queue
    Then "w" receives no termination notice for "x"

  @SCN-DW-005 @EARS-DW-004 @status:reverse-draft
  Scenario: A watcher that has entered the stop process empties its watch list and termination notice reservations
    Given the watcher "w" is watching the child actor "c"
    When "w" begins the stop process
    Then "w"'s watch list and termination notice reservations become empty

  @SCN-DW-006 @EARS-DW-005 @EARS-DW-008 @status:reverse-draft
  Scenario: A death notice for an unwatched child only removes the child from the parent's records and stays out of the normal queue
    Given the parent actor "p" is not watching the child actor "c"
    When "c" completes stopping and "p" receives the death notice
    Then the normal queue of "p" receives no termination notice for "c"
    And "p" removes "c" from its child records

  @SCN-DW-007 @EARS-DW-006 @EARS-DW-007 @EARS-DW-015 @EARS-DW-017 @status:reverse-draft
  Scenario: When a child watched by its parent and an external watcher stops, each receives 1 termination notice after the parent removes the child from its records
    Given the parent actor "p" and the external watcher "w" are watching the child actor "c"
    When "c" completes stopping and "p" and "w" each process their termination notice
    Then "p" receives the termination notice for "c" exactly 1 time after removing the child from its records
    And "w" also receives the termination notice for "c" exactly 1 time

  @SCN-DW-008 @EARS-DW-009 @status:reverse-draft
  Scenario: Before restarting, the parent by default unwatches the child before stopping it and receives no termination notice
    Given the parent actor "p" is watching the child actor "c"
    When "p" restarts and the default pre-restart processing unwatches and then stops "c"
    Then the restarted "p" receives no termination notice for "c"

  @SCN-DW-009 @EARS-DW-010 @status:reverse-draft
  Scenario: Watching an already closed actor returns a death notice and delivers 1 termination notice
    Given the actor "x" is already closed
    When the watcher "w" watches "x"
    Then a death notice that leaves the actor's existence unconfirmed is returned to "w"
    And "w" receives the termination notice for "x" exactly 1 time and no DeadLetter is emitted

  @SCN-DW-010 @EARS-DW-011 @status:reverse-draft
  Scenario: Unwatching a closed actor or deadLetters is discarded silently
    Given the watcher "w" is watching deadLetters
    When "w" unwatches deadLetters
    Then neither a DeadLetter nor a SuppressedDeadLetter is emitted

  @SCN-DW-011 @EARS-DW-012 @status:reverse-draft
  Scenario: Watching deadLetters emits neither a termination notice nor a DeadLetter
    Given the watcher "w" is alive
    When "w" watches deadLetters
    Then no death notice arrives at "w" and no DeadLetter is emitted

  @SCN-DW-012 @EARS-DW-013 @status:reverse-draft
  Scenario: A death notice that reaches a closed watcher is suppressed as a SuppressedDeadLetter
    Given the watcher "w" is watching the child actor "c"
    When "c" completes stopping and "w" completes stopping before processing the death notice
    Then the death notice to "w" is emitted as a SuppressedDeadLetter and does not become a DeadLetter

  @SCN-DW-013 @EARS-DW-014 @status:reverse-draft
  Scenario: A death notice for the old UID is discarded if it arrives after a watch starts on a child recreated with the same name
    Given the parent actor "p" and the watcher "w" are watching the child actor "c" (UID 1)
    When "p" restarts, stops "c", and recreates "c" with the same name (UID 2), and "p" and "w" watch it again
    And "w" receives a death notice for the old "c" (UID 1)
    Then neither "p" nor "w" receives a termination notice for the live "c"

  @SCN-DW-014 @EARS-DW-014 @status:reverse-draft
  Scenario: After the parent restarts, a same-name child recreated with a new UID can be watched
    Given the parent actor "p" is watching the child actor "c" (UID 1)
    When "p" restarts, processes the death notice for the old "c", and then recreates and watches "c" with the same name (UID 2)
    Then "p" is watching the new "c" with UID 2

  @SCN-DW-015 @EARS-DW-005 @status:reverse-draft
  Scenario: A death notice sent directly from outside to an actor that is not watching does not queue a termination notice
    Given the watcher "w" is not watching the stopped actor "x"
    When "w" receives a death notice for "x" directly from outside and "w" processes it
    Then the normal queue of "w" receives no termination notice for "x"
    And no DeadLetter is emitted

  @SCN-DW-016 @EARS-DW-005 @status:reverse-draft
  Scenario: An external death notice for the same actor does not add a second termination notice to the watcher's queue
    Given the watcher "w" watched the stopped actor "x" before, and processed "x"'s death notice, so it no longer watches "x"
    And the number of termination notices for "x" in "w"'s normal queue is 1
    When "w" receives a death notice for "x" directly from outside and "w" processes it
    Then in "w"'s normal queue the number of termination notices for "x" remains 1
    And "w" receives the termination notice for "x" exactly 1 time

  @SCN-DW-017 @EARS-DW-015 @EARS-DW-017 @EARS-DW-018 @status:reverse-draft
  Scenario: The watch survives restarts and the watcher receives exactly 1 notice when the child stops after exceeding its restart limit
    Given "w" is watching the child actor "c" and the restart limit for "c" is 2
    When "c" fails and restarts 2 times
    Then "w" keeps watching the same "c" and no termination notice arrives
    When "c" stops on its 3rd failure
    Then "w" receives the termination notice for "c" exactly 1 time

  @SCN-DW-018 @EARS-DW-015 @EARS-DW-017 @status:reverse-draft
  Scenario: The parent receives the termination notice for a child recreated with the same name as a stopped child
    Given the parent actor "p" has received the termination notice for the child actor "c" (UID 1)
    When "p" recreates and watches "c" (UID 2) with the same name, and that child also stops
    Then "p" receives the termination notice for UID 2 exactly 1 time

  @SCN-DW-019 @EARS-DW-015 @EARS-DW-017 @status:reverse-draft
  Scenario: The watcher receives both termination notices for 2 generations of a child with the same name
    Given "w" has a termination notice for "c" (UID 1) waiting in its normal queue
    When the parent recreates "c" (UID 2) and the child that "w" watches stops
    Then when "w" processes its normal queue, it receives the termination notices for UID 1 and UID 2 in that order, 1 per generation

  @SCN-DW-020 @EARS-DW-016 @EARS-DW-017 @status:reverse-draft
  Scenario: Unwatching an old generation does not cancel the new generation's termination notice
    Given "w"'s normal queue holds termination notices for "c" UID 1 and UID 2
    When "w" unwatches UID 1 and processes its normal queue
    Then "w" receives the termination notice for UID 2 exactly 1 time

  @SCN-DW-021 @EARS-DW-019 @status:reverse-draft
  Scenario: An unwatch and a watch requested from outside reach the target in the order they were requested
    Given the watcher "w" is watching the child actor "c"
    When an unwatch and then a watch of "c" are requested for "w" from outside, and "w" and "c" process their messages
    Then "c"'s list of watchers contains "w"
    When "c" completes stopping and "w" processes its termination notice
    Then "w" receives the termination notice for "c" exactly 1 time and the notice confirms that "c" existed

  @SCN-DW-022 @EARS-DW-020 @status:reverse-draft
  Scenario: A watch that waits behind the stop message of its target is answered without confirming that the target existed
    Given the child actor "c" has a stop message in its mailbox
    When a watch of "c" is requested for "w" from outside and "c" then processes its mailbox
    Then "w" receives the termination notice for "c" exactly 1 time and the notice does not confirm that "c" existed

  @SCN-DW-023 @EARS-DW-004 @status:reverse-draft
  Scenario: A parent that is asked to watch while it waits for its child to stop takes the watch back when it completes stopping
    Given the parent actor "p" has begun to stop and waits for its child actor "c"
    When a watch of "w" is requested for "p" from outside, and then "c" and "p" complete stopping
    Then the watch list of "p" and "w"'s list of watchers are empty
