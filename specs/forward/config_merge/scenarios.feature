# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: HOCON with_fallback and recursive object merging
  Pure merge decision table and iterative with_fallback merging across Config, ConfigObject, and ConfigValue (#1011).

  @SCN-CMRG-001 @EARS-CMRG-001 @status:forward-draft
  Scenario: Merge two objects recursively with receiver winning
    Given two configurations with disjoint, overlapping, empty, and nested object keys
    When with_fallback merges the receiver with the fallback
    Then nested objects merge key by key with the receiver winning, absent keys take the fallback, and empty configs act as identity

  @SCN-CMRG-002 @EARS-CMRG-002 @EARS-CMRG-003 @status:forward-draft
  Scenario: Hide non-object fallbacks and seal objects across non-object barriers
    Given combinations of objects, scalars, nulls, and three-layer object-primitive-object sequences
    When with_fallback merges the values
    Then resolved non-objects ignore fallbacks and an object over a non-object ignores subsequent object fallbacks

  @SCN-CMRG-003 @EARS-CMRG-004 @status:forward-draft
  Scenario: Keep lists unchanged without merging across arrays
    Given list values and arrays containing objects with fallback lists or objects
    When with_fallback merges the receiver with the fallback
    Then receiver lists remain unchanged and array elements are not merged

  @SCN-CMRG-004 @EARS-CMRG-005 @status:forward-draft
  Scenario: Preserve associativity across three or more configurations
    Given any three configurations across empty, scalar, null, list, open object, nested object, and replaced object shapes
    When they are merged with left grouping and right grouping
    Then both groupings yield equal configurations and behave identically under further fallbacks
