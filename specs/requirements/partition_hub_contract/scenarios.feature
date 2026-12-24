# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Public contract of the PartitionHub
  Acceptance scenarios derived from the code, documents, and tests of Apache Pekko v2.0.0 (reverse-draft).

  @SCN-SPH-001 @EARS-SPH-001 @EARS-SPH-002 @EARS-SPH-003 @status:reverse-draft
  Scenario: The partitioner of a PartitionHub decides who gets an element
    Given a PartitionHub with two consumers, or with none while elements wait
    When the partitioner names a consumer or drops the element
    Then it has been shown the consumers and what waits for them, and only the chosen one gets the element, in order

  @SCN-SPH-002 @EARS-SPH-004 @status:reverse-draft
  Scenario: One buffer limits the producer of a PartitionHub
    Given a PartitionHub with startAfterNrOfConsumers and a small buffer
    When consumers join, leave, and take elements at different speeds
    Then the producer is asked from the moment when enough are attached, and only while there is room

  @SCN-SPH-003 @EARS-SPH-005 @EARS-SPH-006 @status:reverse-draft
  Scenario: A PartitionHub attaches everybody who has joined and removes whoever leaves
    Given a PartitionHub that nobody has joined
    When a consumer cancels before the hub has answered it and others join and leave
    Then the cancelled one is attached with the next one and stays, and the others are removed when they leave

  @SCN-SPH-004 @EARS-SPH-007 @status:reverse-draft
  Scenario: The end of a PartitionHub reaches whoever is attached at that moment
    Given a PartitionHub with consumers that have not read everything
    When the producer completes or fails or somebody stops the stream of the hub, and another consumer joins
    Then the attached consumers see that end, a newcomer sees it only after the hub has ended, and what waits for nobody is lost

  @SCN-SPH-005 @EARS-SPH-008 @status:reverse-draft
  Scenario: A partitioner that fails ends its PartitionHub
    Given a PartitionHub with a consumer
    When the partitioner throws or names a consumer that is not attached
    Then the producer is cancelled and every consumer completes, also one that joins later
