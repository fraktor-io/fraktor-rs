# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Public contract of the BroadcastHub
  Acceptance scenarios derived from the code, documents, and tests of Apache Pekko v2.0.0 (reverse-draft).

  @SCN-SBH-001 @EARS-SBH-001 @EARS-SBH-003 @EARS-SBH-004 @status:reverse-draft
  Scenario: Every consumer of a BroadcastHub gets every element in order
    Given a BroadcastHub with a consumer
    When a second consumer joins and the producer gives more elements
    Then both consumers get every element when they ask for it

  @SCN-SBH-002 @EARS-SBH-005 @status:reverse-draft
  Scenario: A BroadcastHub starts with enough consumers and follows the slowest one
    Given a BroadcastHub with startAfterNrOfConsumers and a small buffer
    When consumers join, leave, and read at different speeds
    Then the producer is asked from the moment when enough are attached, and only while the slowest one leaves room

  @SCN-SBH-003 @EARS-SBH-002 @status:reverse-draft
  Scenario: A newcomer to a BroadcastHub starts at the oldest element that is kept
    Given a BroadcastHub that still keeps elements
    When a consumer joins while others are attached or after the last one has left
    Then it starts where the slowest one is or where the last one stopped

  @SCN-SBH-004 @EARS-SBH-003 @EARS-SBH-006 @status:reverse-draft
  Scenario: A consumer that is cancelled at once holds nobody back in a BroadcastHub
    Given a BroadcastHub that nobody has joined
    When a consumer cancels before the hub has answered it and another one joins
    Then both are attached together, the cancelled one is removed, and the other one gets the elements

  @SCN-SBH-005 @EARS-SBH-007 @status:reverse-draft
  Scenario: The end of a BroadcastHub reaches every consumer
    Given a BroadcastHub with consumers that have not read everything
    When the producer completes or fails or somebody stops the stream of the hub, and another consumer joins
    Then each consumer sees that end, after a completion only behind its last element, and what waits for nobody is lost
