# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Includes, include path policy and include budgets
  IncludePathPolicy checks each target. IncludeBudget tracks depth and bytes across a load (#1019).
  Config::parse_source follows the statements through an IncludeResolver (#1020).
  Config::resolve reads the substitutions of the included documents (#1021).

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

  @SCN-CINC-006 @EARS-CINC-008 @EARS-CINC-009 @EARS-CINC-010 @status:forward-draft
  Scenario: Ask the resolver for the target of a statement
    Given a document with include statements in every form
    When Config::parse_source is invoked
    Then the resolver gets one request for each quoted name and each file(...), and the other forms, malformed statements, and substitutions inside a list are errors

  @SCN-CINC-007 @EARS-CINC-011 @status:forward-draft
  Scenario: Merge included fields in place
    Given a document with fields before and after an include statement
    When the target is found
    Then its fields override the ones before the statement and are overridden by the ones after it

  @SCN-CINC-008 @EARS-CINC-012 @EARS-CINC-013 @status:forward-draft
  Scenario: Miss a target
    Given a statement whose target does not exist
    When the document is loaded
    Then the statement stands for an empty object, or fails the load when it has required(...)

  @SCN-CINC-009 @EARS-CINC-005 @EARS-CINC-014 @status:forward-draft
  Scenario: Stop includes that do not end
    Given documents that include each other, or that are nested deeper than the maximum
    When the first one is loaded
    Then the load fails with the documents of the cycle, or with the limit

  @SCN-CINC-010 @EARS-CINC-015 @status:forward-draft
  Scenario: Keep the load below the base root
    Given a statement whose target is absolute or climbs above the base root
    When the document is loaded without and with the opt-in
    Then the load fails before the resolver is asked, or reads the target

  @SCN-CINC-011 @EARS-CINC-016 @EARS-CINC-017 @EARS-CINC-019 @status:forward-draft
  Scenario: Read a value beside the include statement before one at the root
    Given an include statement inside an object, and a substitution in the included document
    When the loaded configuration is resolved
    Then the substitution reads the value in that object, or without one the value at the root, and a cycle in that object is no reason to read the root

  @SCN-CINC-012 @EARS-CINC-018 @status:forward-draft
  Scenario: Read the environment last
    Given a substitution of an included document that has no value in the configuration
    When the configuration is resolved with the environment
    Then the variable has the name in the document, without the path of the include statement

  @SCN-CINC-013 @EARS-CINC-020 @status:forward-draft
  Scenario: Keep the object in the merge stack of a cycle
    Given an included document with "x = ${?y}" and then "x = { k = 1 }", and a reference from "y" to "x"
    When the loaded configuration is resolved
    Then both fields have the object when the reference is optional, and the resolution fails when it is required
