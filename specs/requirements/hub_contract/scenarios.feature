# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Public contract of MergeHub, BroadcastHub, and PartitionHub
  Acceptance scenarios derived from the code, documents, and tests of Apache Pekko v2.0.0 (reverse-draft).

  @SCN-SHC-001 @EARS-SHC-001 @EARS-SHC-002 @status:reverse-draft
  Scenario: The consumer of a MergeHub gets what its producers give, first come first served
    Given a MergeHub whose consumer asks for elements
    When producers join, give elements, complete, and fail
    Then the consumer gets every element once, in the order in which the hub took it, and its stream stays open

  @SCN-SHC-002 @EARS-SHC-002 @EARS-SHC-003 @status:reverse-draft
  Scenario: A producer of a MergeHub is asked for half a buffer at a time
    Given a connected producer with a buffer of three elements
    When the producer fills its buffer and the consumer asks for one element after the other
    Then the producer is asked for two more elements after the second and the fourth delivery and not between

  @SCN-SHC-003 @EARS-SHC-004 @status:reverse-draft
  Scenario: A MergeHub that is full or drains refuses newcomers
    Given a MergeHub with a connected producer
    When another producer joins while maxTotalBufferSize elements wait or after the drain has begun
    Then the newcomer is cancelled and the connected producer goes on

  @SCN-SHC-004 @EARS-SHC-005 @EARS-SHC-006 @status:reverse-draft
  Scenario: A drain completes the consumer after everything has arrived
    Given a MergeHub that drains
    When the connected producers end and the consumer takes the rest and asks once more
    Then the consumer completes, and it completes at once when no producer has ever connected

  @SCN-SHC-005 @EARS-SHC-004 @EARS-SHC-005 @EARS-SHC-007 @status:reverse-draft
  Scenario: A producer that joins while a MergeHub ends is released
    Given a MergeHub whose consumer has left or whose drain has nothing more to wait for
    When a producer joins before the hub has ended
    Then the producer may be asked for elements and is cancelled when the hub ends

  @SCN-SHC-006 @EARS-SHC-007 @status:reverse-draft
  Scenario: The end of a MergeHub releases every producer
    Given a MergeHub with a connected producer
    When the consumer cancels or fails or somebody stops the stream of the hub
    Then the connected producer and every later one are cancelled

  @SCN-SHC-007 @EARS-SHC-008 @EARS-SHC-010 @EARS-SHC-011 @status:reverse-draft
  Scenario: Every consumer of a BroadcastHub gets every element in order
    Given a BroadcastHub with a consumer
    When a second consumer joins and the producer gives more elements
    Then both consumers get every element when they ask for it

  @SCN-SHC-008 @EARS-SHC-012 @status:reverse-draft
  Scenario: A BroadcastHub starts with enough consumers and follows the slowest one
    Given a BroadcastHub with startAfterNrOfConsumers and a small buffer
    When consumers join, leave, and read at different speeds
    Then the producer is asked from the moment when enough are attached, and only while the slowest one leaves room

  @SCN-SHC-009 @EARS-SHC-009 @status:reverse-draft
  Scenario: A newcomer to a BroadcastHub starts at the oldest element that is kept
    Given a BroadcastHub that still keeps elements
    When a consumer joins while others are attached or after the last one has left
    Then it starts where the slowest one is or where the last one stopped

  @SCN-SHC-010 @EARS-SHC-010 @EARS-SHC-013 @status:reverse-draft
  Scenario: A consumer that is cancelled at once holds nobody back in a BroadcastHub
    Given a BroadcastHub that nobody has joined
    When a consumer cancels before the hub has answered it and another one joins
    Then both are attached together, the cancelled one is removed, and the other one gets the elements

  @SCN-SHC-011 @EARS-SHC-014 @status:reverse-draft
  Scenario: The end of a BroadcastHub reaches every consumer
    Given a BroadcastHub with consumers that have not read everything
    When the producer completes or fails or somebody stops the stream of the hub, and another consumer joins
    Then each consumer sees that end, after a completion only behind its last element, and what waits for nobody is lost

  @SCN-SHC-012 @EARS-SHC-015 @EARS-SHC-016 @EARS-SHC-017 @status:reverse-draft
  Scenario: The partitioner of a PartitionHub decides who gets an element
    Given a PartitionHub with two consumers, or with none while elements wait
    When the partitioner names a consumer or drops the element
    Then it has been shown the consumers and what waits for them, and only the chosen one gets the element, in order

  @SCN-SHC-013 @EARS-SHC-018 @status:reverse-draft
  Scenario: One buffer limits the producer of a PartitionHub
    Given a PartitionHub with startAfterNrOfConsumers and a small buffer
    When consumers join, leave, and take elements at different speeds
    Then the producer is asked from the moment when enough are attached, and only while there is room

  @SCN-SHC-014 @EARS-SHC-019 @EARS-SHC-020 @status:reverse-draft
  Scenario: A PartitionHub attaches everybody who has joined and removes whoever leaves
    Given a PartitionHub that nobody has joined
    When a consumer cancels before the hub has answered it and others join and leave
    Then the cancelled one is attached with the next one and stays, and the others are removed when they leave

  @SCN-SHC-015 @EARS-SHC-021 @status:reverse-draft
  Scenario: The end of a PartitionHub reaches whoever is attached at that moment
    Given a PartitionHub with consumers that have not read everything
    When the producer completes or fails or somebody stops the stream of the hub, and another consumer joins
    Then the attached consumers see that end, a newcomer sees it only after the hub has ended, and what waits for nobody is lost

  @SCN-SHC-016 @EARS-SHC-022 @status:reverse-draft
  Scenario: A partitioner that fails ends its PartitionHub
    Given a PartitionHub with a consumer
    When the partitioner throws or names a consumer that is not attached
    Then the producer is cancelled and every consumer completes, also one that joins later
