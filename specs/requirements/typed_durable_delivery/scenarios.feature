# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Typed delivery with a durable producer queue
  Acceptance scenarios derived from the tests and the code of Apache Pekko v2.0.0 (reverse-draft).
  Scenarios 001 to 006 are the six cases of DurableProducerControllerSpec in their order.

  @SCN-TDQ-001 @EARS-TDQ-001 @EARS-TDQ-002 @status:reverse-draft
  Scenario: A controller sends the unconfirmed messages of the queue again
    Given a durable queue with the current sequence number 5 and the unconfirmed messages 3 and 4
    When the producer and the consumer controller connect and the consumer controller confirms message 3
    Then the consumer controller gets message 3 marked as the first one and then message 4
    And only then the producer is asked for a message, which gets the sequence number 5

  @SCN-TDQ-002 @EARS-TDQ-004 @status:reverse-draft
  Scenario: A controller stores the confirmations
    Given a connected controller with an empty durable queue
    When message 1 is stored and confirmed by a request, and messages 2 to 4 are stored and confirmed up to 3 by an acknowledgement
    Then the queue holds first the confirmation of 1 without an unconfirmed message and then the confirmation of 3 with message 4 unconfirmed

  @SCN-TDQ-003 @EARS-TDQ-005 @status:reverse-draft
  Scenario: The reply to a MessageWithConfirmation follows the storage
    Given a connected controller with an empty durable queue
    When the producer asks the controller to send a MessageWithConfirmation
    Then the producer gets the sequence number as the reply when the queue has stored the message, before the consumer controller confirms it

  @SCN-TDQ-004 @EARS-TDQ-005 @status:reverse-draft
  Scenario: The chunks of a large message are stored one by one
    Given a connected controller with an empty durable queue that splits a message into three chunks
    When the consumer controller asks for more after the first chunk
    Then the queue stores each of the other two chunks before the consumer controller gets it
    And the queue holds three unconfirmed chunks and the current sequence number 4

  @SCN-TDQ-005 @EARS-TDQ-003 @status:reverse-draft
  Scenario: A message that was stored in part is not sent again
    Given a durable queue with the complete message 3 and the chunks 4 and 5 of a message without its last chunk
    When the producer and the consumer controller connect and the consumer controller asks for more
    Then the consumer controller gets message 3 and neither 4 nor 5
    And the next message of the producer gets the sequence number 4

  @SCN-TDQ-006 @EARS-TDQ-002 @status:reverse-draft
  Scenario: A controller goes on after a restart without unconfirmed messages
    Given a durable queue with the current sequence number 5 in which every message up to 4 is confirmed
    When the producer and the consumer controller connect
    Then the producer is asked for the message with the sequence number 5
    And the consumer controller gets this message marked as the first one

  @SCN-TDQ-007 @EARS-TDQ-001 @EARS-TDQ-003 @status:reverse-draft
  Scenario: Stored messages survive the controller
    Given a controller whose queue holds the unconfirmed message 1 and the first chunk of another message
    When the queue stops, the controller fails, and a new controller starts with the stored state
    Then the consumer controller gets message 1 marked as the first one
    And after its confirmation the producer is asked for the message with the sequence number 2

  @SCN-TDQ-008 @EARS-TDQ-006 @status:reverse-draft
  Scenario: A controller stores a message again when the queue does not answer
    Given a controller that waits until the queue has stored a message or a later chunk of it
    When the queue does not answer in time
    Then the controller stores the message again, beginning with its first chunk
    And the queue holds the message once and the producer gets one reply

  @SCN-TDQ-009 @EARS-TDQ-007 @status:reverse-draft
  Scenario: A controller gives up
    Given a controller that waits for the stored state or for the storage of a message
    When the queue leaves the last permitted attempt unanswered or the controller no longer has the first chunk
    Then the controller fails

  @SCN-TDQ-010 @EARS-TDQ-008 @status:reverse-draft
  Scenario: A new producer waits until the message of the old one is stored
    Given a controller that stores a message
    When a new producer starts
    Then the new producer is asked for the next message only when the queue has stored the current one

  @SCN-TDQ-011 @EARS-TDQ-008 @EARS-TDQ-009 @status:reverse-draft
  Scenario: A message without demand fails the controller after its storage
    Given a controller that has not asked the producer for another message
    When the producer sends a message and the consumer controller asks for more during its storage
    Then the producer is not asked for another message
    And the controller fails when the queue has stored the message, and the consumer controller does not get it

  @SCN-TDQ-012 @EARS-TDQ-010 @status:reverse-draft
  Scenario: A consumer controller that registers during storage gets the first mark
    Given a controller that stores the first chunk of a new message while no message is unconfirmed
    When a new consumer controller registers
    Then the first chunk is marked as the first one and the second chunk is not

  @SCN-TDQ-013 @EARS-TDQ-011 @status:reverse-draft
  Scenario: A late confirmation does not remove the messages held for the new consumer controller
    Given a controller that holds the unconfirmed messages 3 and 4 for a new consumer controller
    When the replaced consumer controller confirms message 4
    Then the queue keeps both messages and stores no confirmation until the new consumer controller confirms message 3
