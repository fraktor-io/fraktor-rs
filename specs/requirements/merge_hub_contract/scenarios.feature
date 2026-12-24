# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Public contract of the MergeHub
  Acceptance scenarios derived from the code, documents, and tests of Apache Pekko v2.0.0 (reverse-draft).

  @SCN-SMH-001 @EARS-SMH-001 @EARS-SMH-002 @status:reverse-draft
  Scenario: The consumer of a MergeHub gets what its producers give, first come first served
    Given a MergeHub whose consumer asks for elements
    When producers join, give elements, complete, and fail
    Then the consumer gets every element once, in the order in which the hub took it, and its stream stays open

  @SCN-SMH-002 @EARS-SMH-002 @EARS-SMH-003 @status:reverse-draft
  Scenario: A producer of a MergeHub is asked for half a buffer at a time
    Given a connected producer with a buffer of three elements
    When the producer fills its buffer and the consumer asks for one element after the other
    Then the producer is asked for two more elements after the second and the fourth delivery and not between

  @SCN-SMH-003 @EARS-SMH-004 @status:reverse-draft
  Scenario: A MergeHub that is full or drains refuses newcomers
    Given a MergeHub with a connected producer
    When another producer joins while maxTotalBufferSize elements wait or after the drain has begun
    Then the newcomer is cancelled and the connected producer goes on

  @SCN-SMH-004 @EARS-SMH-005 @EARS-SMH-006 @status:reverse-draft
  Scenario: A drain completes the consumer after everything has arrived
    Given a MergeHub that drains
    When the connected producers end and the consumer takes the rest and asks once more
    Then the consumer completes, and it completes at once when no producer has ever connected

  @SCN-SMH-005 @EARS-SMH-004 @EARS-SMH-005 @EARS-SMH-007 @status:reverse-draft
  Scenario: A producer that joins while a MergeHub ends is released
    Given a MergeHub whose consumer has left or whose drain has nothing more to wait for
    When a producer joins before the hub has ended
    Then the producer may be asked for elements and is cancelled when the hub ends

  @SCN-SMH-006 @EARS-SMH-007 @status:reverse-draft
  Scenario: The end of a MergeHub releases every producer
    Given a MergeHub with a connected producer
    When the consumer cancels or fails or somebody stops the stream of the hub
    Then the connected producer and every later one are cancelled
