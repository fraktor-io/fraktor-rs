# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Artery compression tables

  @SCN-RCP-001 @EARS-RCP-001 @status:reverse-draft
  Scenario: Invert the compression dictionary
    Given a dictionary with IDs 0, 1, and 2 assigned, and dictionaries missing the first or an intermediate ID
    When building a reverse lookup table from the compression dictionary
    Then forward and reverse lookups agree for consecutive IDs and dictionaries with missing IDs are rejected

  @SCN-RCP-002 @EARS-RCP-003 @EARS-RCP-005 @status:reverse-draft
  Scenario: Receive a frame of the new version before the ACK
    Given version 0 is active and the advertisement sent for version 1 is still unacknowledged
    When an ACK for a different version arrives, followed by a frame compressed with version 1 before the matching ACK
    Then the unrelated ACK leaves the pending advertisement unchanged and the receiver activates version 1 to decode the frame that arrived first

  @SCN-RCP-003 @EARS-RCP-002 @EARS-RCP-004 @status:reverse-draft
  Scenario: Decode the most recent 3 generations even when versions wrap around
    Given version 126 is in use, and advertisements for 127 and 0 are acknowledged in order
    When a compression tag with a version from before the switch or an unretained version is received
    Then the 3 retained generations are decoded with their respective dictionaries, and unretained versions, invalid versions, and out-of-range IDs are rejected

  @SCN-RCP-004 @EARS-RCP-003 @EARS-RCP-005 @status:reverse-draft
  Scenario: Resend an advertisement that receives no ACK
    Given the receiver is waiting for an ACK for the version 1 advertisement
    When there are 4 opportunities to resend the advertisement
    Then the receiver stops waiting for the ACK after 3 resends and switches to version 1

  @SCN-RCP-005 @EARS-RCP-006 @status:reverse-draft
  Scenario: Switch the sender's version and dictionary together
    Given the sender has received an advertisement for version 7 from its peer and dictionary installation is pending
    When the sender sends the same value before and after installation completes and also sends a value absent from the dictionary
    Then the sender uses the old dictionary before installation, sends an ACK and the new compression ID after installation, and sends unknown values as literals

  @SCN-RCP-006 @EARS-RCP-007 @status:reverse-draft
  Scenario: Recreate compression state when the UID switches
    Given a table for the previous peer is already configured, and another advertisement is in progress
    When a handshake with the new UID completes, and compressed frames with the same version and ID are received from the old UID and the new UID
    Then the old table and advertisement state are discarded, and only the new UID's frame is decoded with the new dictionary

  @SCN-RCP-007 @EARS-RCP-008 @status:reverse-draft
  Scenario: CountMinSketch indices fall within the bucket range
    Given a frequency counter with width 1024 and depth 16 and hash values that include negative numbers
    When computing the bucket for each row
    Then the indices fall within the range 0 to 1023
