# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: HOCON character classification, path expression scanning, and nesting budgets
  Pure domain rules for HOCON 1.0 character classes, zero-allocation path scanning, and parser resource budgets (#1004).

  @SCN-CDOC-001 @EARS-CDOC-001 @status:forward-draft
  Scenario: Classify HOCON whitespace, newline, and supplementary code points
    Given any Unicode scalar code point
    When CharClass classifies the code point
    Then line feed is Newline, HOCON whitespace code points are Whitespace, and supplementary code points are Ordinary

  @SCN-CDOC-002 @EARS-CDOC-002 @status:forward-draft
  Scenario: Reject forbidden characters in unquoted text
    Given any of the 19 HOCON forbidden-in-unquoted characters
    When CharClass classifies the code point and checks unquoted eligibility
    Then the class is ForbiddenInUnquoted and unquoted appearance is rejected

  @SCN-CDOC-003 @EARS-CDOC-003 @status:forward-draft
  Scenario: Scan multi-segment path expressions into ordered disjoint spans
    Given a dot-separated path expression within the depth bound
    When PathExpr scans the input into a caller-provided span buffer
    Then the returned spans are ordered, disjoint, inside the input, and bounded by dots plus one and MAX_DEPTH

  @SCN-CDOC-004 @EARS-CDOC-004 @status:forward-draft
  Scenario: Preserve dots inside double-quoted and triple-quoted path segments
    Given a path expression with dots and escapes inside double quotes or literal quotes, backslashes, and dots inside triple quotes
    When PathExpr scans the input
    Then dots inside double-quoted and triple-quoted segments do not split the segment

  @SCN-CDOC-005 @EARS-CDOC-005 @status:forward-draft
  Scenario: Reject empty segments, unclosed quotes, and excessive path depth
    Given an empty path, leading or trailing dot, consecutive dots, unclosed quote, or over-deep path
    When PathExpr scans the input
    Then PathExpr returns the matching PathError variant

  @SCN-CDOC-006 @EARS-CDOC-006 @EARS-CDOC-007 @status:forward-draft
  Scenario: Enforce nesting depth, byte, and token budgets
    Given a NestingBudget with configured depth, byte, and token maxima
    When enter, leave, and consume transitions are applied
    Then depth, bytes, and tokens never exceed their maxima, enter then leave restores state, and exhausted transitions return Err
