# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Include path policy and include budgets
  Pure domain types IncludePathPolicy and IncludeBudget, applied before any include is read (#1019).

  @SCN-CINC-001 @EARS-CINC-001 @status:forward-draft
  Scenario: Reject an absolute target
    Given the default include path policy
    When a target starts with a slash, a backslash, or a drive
    Then the verdict is Absolute

  @SCN-CINC-002 @EARS-CINC-002 @status:forward-draft
  Scenario: Keep a relative target below the base root
    Given the default include path policy
    When a target contains parent segments at its start, in its middle, or at its end
    Then the verdict is AboveRoot exactly when the target climbs above the root on its way, with or without the backslash as a separator

  @SCN-CINC-003 @EARS-CINC-003 @EARS-CINC-004 @status:forward-draft
  Scenario: Opt in to targets outside the base root
    Given a policy that allows paths outside the root
    When a target is absolute, climbs above the root, is empty, or contains a NUL byte
    Then every valid target is accepted, and the empty target and the one with a NUL byte are invalid

  @SCN-CINC-004 @EARS-CINC-005 @EARS-CINC-007 @status:forward-draft
  Scenario: Bound the include depth
    Given an IncludeBudget with a maximum depth
    When documents are opened and closed in any order
    Then the depth never exceeds the maximum, a rejected call changes nothing, and closing a document restores the depth from before it opened

  @SCN-CINC-005 @EARS-CINC-006 @EARS-CINC-007 @status:forward-draft
  Scenario: Bound the total number of included bytes
    Given an IncludeBudget with a maximum number of bytes
    When several documents are read
    Then the bytes of all documents add up, never exceed the maximum, and do not wrap around at the largest numbers
