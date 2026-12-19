# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Artery TCP connection header and frames

  @SCN-RFR-001 @EARS-RFR-001 @EARS-RFR-002 @status:reverse-draft
  Scenario: Accept configured connection magic values
    Given the default tcp-magic is PEKK and AKKA, and another connection is configured with TEST
    When PEKK or AKKA is received with the default configuration, and TEST or PEKK with the custom configuration
    Then the 3 connections with configured magic values accept the header, the custom connection receiving PEKK fails, and the sender's default magic is PEKK

  @SCN-RFR-002 @EARS-RFR-003 @EARS-RFR-004 @status:reverse-draft
  Scenario: Select a lane from the connection header
    Given the connection magic matches the configuration
    When the receiver reads streamId 1 followed by a frame of length 0 on that connection
    Then 1 empty frame is passed to the control lane, and subsequent frames on the same connection are also given the same streamId

  @SCN-RFR-003 @EARS-RFR-002 @EARS-RFR-003 @status:reverse-draft
  Scenario: Reject unknown magic and streamId
    Given a connection with an unconfigured magic value or streamId 4
    When processing TCP input
    Then an unconfigured magic value causes immediate failure when read. For streamId 4, EOF just after the header ends the connection normally, EOF during the body indicates a disconnect, and a complete frame is classified as an unknown lane. No lane receives a frame

  @SCN-RFR-004 @EARS-RFR-004 @status:reverse-draft
  Scenario: Apply lane-specific maximum lengths
    Given the ordinary lane and the large-message lane have different limits
    When the receiver reads a negative length, the exact limit, and a length 1 above the limit in the 4-byte length field
    Then negative lengths and lengths exceeding the relevant lane's maximum are rejected before the body, and a body exactly at the maximum is accepted

  @SCN-RFR-005 @EARS-RFR-003 @EARS-RFR-005 @status:reverse-draft
  Scenario: Pass frames in order from split input
    Given the large-message lane's length field and body are split across multiple chunks
    When a body of length 5 and a following body of length 1 become complete in order
    Then intermediate chunks are not passed, and the length-5 and length-1 frames are passed in order with the same streamId

  @SCN-RFR-006 @EARS-RFR-005 @EARS-RFR-006 @status:reverse-draft
  Scenario: Release incomplete input on connection termination
    Given an empty connection, a connection with only a complete magic value, and connections with a partial magic value, length field, or body
    When input completes or reception is cancelled partway
    Then the empty connection and the connection with only the magic value finish normally, EOF with partial data causes failure, and no connection retains an incomplete frame

  @SCN-RFR-008 @EARS-RFR-006 @status:reverse-draft
  Scenario: Pass complete frames received before EOF in receive order
    Given the same chunk contains all of frame A and either all or part of frame B
    When input ends before A is passed or during its handoff
    Then if B is complete, the receiver delivers A and B once each in order and finishes normally. If the length field or body of B is incomplete, the receiver delivers A before reporting truncation

  @SCN-RFR-007 @EARS-RFR-005 @EARS-RFR-007 @status:reverse-draft
  Scenario: Defer a read requested during handoff
    Given handoff of the first frame is in progress
    When the next read is requested from the handoff callback
    Then the next length field is not consumed until the handoff ends

  @SCN-RFR-009 @EARS-RFR-001 @EARS-RFR-008 @status:reverse-draft
  Scenario: Discard an envelope exceeding the lane limit and send the next envelope
    Given tcp-magic is configured in the order ["TEST", "PEKK"] and outbound connections are opened on the control, ordinary, and large-message lanes
    When an ordinary message over the limit and an ordinary message exactly at the limit are submitted in that order
    Then the sender counts the 1 oversized message, writes TEST and a 1-byte streamId as the connection header only immediately before the first envelope it sends, and sends accepted envelopes in order thereafter

  @SCN-RFR-010 @EARS-RFR-001 @EARS-RFR-009 @status:reverse-draft
  Scenario: Truncate tcp-magic and accept it in configuration order without duplicates
    Given tcp-magic is set to AKKA and PEKK, or PEKK and AKKA and PEKK, or PEKKO and PEKK and ÄÖ
    When loading the configuration
    Then the first 4 bytes of the first element become the sender's magic, and the receiver accepts each element's UTF-8 prefix of 4 bytes in configuration order, keeping only the first occurrence of each value

  @SCN-RFR-011 @EARS-RFR-010 @status:reverse-draft
  Scenario: Reject empty tcp-magic and values shorter than 4 bytes
    Given tcp-magic is empty or contains a value whose UTF-8 encoding is shorter than 4 bytes, such as PEK
    When loading the configuration
    Then loading fails, and for a value shorter than 4 bytes it shows that value and the actual byte count

  @SCN-RFR-012 @EARS-RFR-001 @EARS-RFR-009 @status:reverse-draft
  Scenario: The default tcp-magic is PEKK then AKKA
    Given tcp-magic is not configured
    When using the default configuration
    Then the sender's magic is PEKK, the accepted magic values are PEKK and AKKA in that order, and the result matches loading ["PEKK", "AKKA"]
