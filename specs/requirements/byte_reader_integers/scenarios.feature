# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Fixed-width reads from a split ByteString

  @SCN-BRI-001 @EARS-BRI-001 @EARS-BRI-002 @status:reverse-draft
  Scenario: Consume only complete integers
    Given a prefix of a byte sequence split at any byte boundary
    When the reader requests big-endian shorts and ints or longs in either order
    Then each complete read returns the decoded value and advances by its width
    And each incomplete read reports NeedMoreData without changing the cursor or unread bytes
