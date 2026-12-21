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

  @SCN-CDOC-007 @EARS-CDOC-008 @status:forward-draft
  Scenario: Scan JSON number shapes and reject leading zeros and bare dots
    Given a byte slice at a token boundary
    When NumberShape scans the leading bytes
    Then valid JSON integers and decimals are accepted within input length and leading zeros or bare dots are rejected

  @SCN-CDOC-008 @EARS-CDOC-009 @status:forward-draft
  Scenario: Decode JSON escapes and combine UTF-16 surrogate pairs
    Given a JSON escape sequence or UTF-16 code unit pair
    When EscapeDecoding decodes the sequence
    Then documented single-character escapes and valid surrogate pairs decode to Unicode scalar values and lone surrogates are rejected

  @SCN-CDOC-009 @EARS-CDOC-010 @status:forward-draft
  Scenario: Enforce HOCON keyword prefixes and unquoted string boundaries
    Given a byte slice at a token boundary
    When KeywordPrefix and UnquotedRule inspect the token
    Then true/false/null split only at token start, digits and minus never start unquoted text, and // always ends unquoted scanning

  @SCN-CDOC-010 @EARS-CDOC-011 @status:forward-draft
  Scenario: Parse valid JSON documents with line origins and reject invalid JSON with error lines
    Given valid, invalid, and over-budget RFC 8259 JSON documents
    When Config::parse_str parses each document
    Then valid documents round-trip through JSON rendering and invalid inputs return Parse errors carrying the error line

  @SCN-CDOC-011 @EARS-CDOC-012 @status:forward-draft
  Scenario: Parse, manipulate, and canonically render owned ConfigPath values
    Given valid and invalid path expressions
    When ConfigPath parses, inspects, prepends, and renders paths
    Then path operations match Lightbend PathTest semantics, rendered paths parse back identically, and invalid paths return BadPath

  @SCN-CDOC-012 @EARS-CDOC-013 @EARS-CDOC-014 @EARS-CDOC-015 @status:forward-draft
  Scenario: Read typed values by path with equality, integer ranges, and missing/null semantics
    Given empty and populated JSON configurations with scalars, nulls, lists, and nested objects
    When ConfigValue equality and Config path getters are evaluated
    Then equality ignores Origin with exact int/double comparison, range violations return BadValue, and missing/null/wrong-type rules match CFG-03
