# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Artery envelopes and control messages

  @SCN-REN-001 @EARS-REN-001 @status:reverse-draft
  Scenario: Read 28 bytes back into the same fields
    Given a fixed header with different high and low halves of originUid and 2 compression table versions
    When the receiver reads the fixed header written by the sender
    Then the 64-bit UID, serializer ID, both versions, and 3 tags are recovered from the specified offsets

  @SCN-REN-002 @EARS-REN-001 @EARS-REN-003 @status:reverse-draft
  Scenario: Mix compression tags and literals
    Given sender, recipient, and manifest with compression IDs or literals, followed by a payload
    When the decoder reads the tags and advances through the variable part as needed
    Then compressed fields use the lower 16 bits as the ID, and the position after the literal is the start of the payload

  @SCN-REN-003 @EARS-REN-002 @status:reverse-draft
  Scenario: Reject a short fixed part and an unsupported version
    Given a 27-byte input and, with a maximum supported version of 0, a version 1 input
    When decoding each fixed part
    Then both fail and no envelope is passed

  @SCN-REN-004 @EARS-REN-004 @EARS-REN-005 @status:reverse-draft
  Scenario: Identify basic control payloads
    Given serializer ID 17 and a control manifest in the header
    When reading the Protobuf wire keys of HandshakeReq, HandshakeRsp, compression advertisement, and compression ACK
    Then the defined fields are accepted, and a HandshakeReq whose destination field has the wrong wire type is rejected
    And the decoder uses the low 32 bits of redundantly encoded HandshakeRsp tags and lengths and preserves all 64 bits of the peer's UID

  @SCN-REN-005 @EARS-REN-006 @status:reverse-draft
  Scenario: Envelope copying preserves the byte sequence and position
    Given a buffer with a fixed part followed by a literal and payload
    When copying the buffer
    Then the copy yields the same header and payload and retains the original buffer position

  @SCN-REN-006 @EARS-REN-007 @status:reverse-draft
  Scenario: Release the in-progress buffer on stop
    Given an envelope has been acquired and is being decoded or handed off
    When the stage processing the envelope stops
    Then the stage releases the buffer and ends the pending operation

  @SCN-REN-007 @EARS-REN-003 @EARS-REN-008 @status:reverse-draft
  Scenario: Do not replace the envelope being processed
    Given an envelope with metadata is being handed off
    When the next input is requested during the handoff
    Then the in-progress buffer is retained and released when the callback ends

  @SCN-REN-008 @EARS-REN-009 @status:reverse-draft
  Scenario: Reject a literal whose length cannot be read as a signed value
    Given an envelope with a literal of length 32767 and an envelope with a literal of length 32768
    When decoding them in order
    Then the decoder reads the literal of length 32767 and releases the buffer and rejects the envelope with the literal of length 32768

  @SCN-REN-009 @EARS-REN-010 @status:reverse-draft
  Scenario: Discard only undecodable envelopes and keep reading
    Given a connection has completed the handshake and receives a valid frame, a frame with a corrupt envelope, and another valid frame in that order
    When they are received in the same chunk or in separate chunks
    Then the receiver passes on the 2 valid messages, reports the 1 discarded message, and keeps the connection open
