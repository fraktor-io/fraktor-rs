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
  Scenario: Scan JSON number shapes and the other spellings of config 1.4.9
    Given a byte slice at a token boundary
    When NumberShape scans the leading bytes
    Then JSON numbers, `007`, `1.`, and `-.5` are accepted within input length, and a leading dot or a minus sign without digits is rejected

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

  @SCN-CDOC-013 @EARS-CDOC-016 @status:forward-draft
  Scenario: Skip hash and double-slash comments and reject unquoted reserved characters
    Given HOCON inputs containing # and // comments in all whitespace contexts and unquoted reserved characters
    When the tokenizer scans tokens under NestingBudget
    Then comments are skipped without crossing newlines, quoted comment markers survive, and reserved characters return Parse with the error line

  @SCN-CDOC-014 @EARS-CDOC-017 @status:forward-draft
  Scenario: Parse omitted root braces, key-value separators, implied braces, and optional commas
    Given HOCON documents with omitted root braces, root arrays, :, =, implied { separators, trailing commas, and newline separators
    When FieldSeparator classifies separators and the parser parses the documents
    Then valid documents parse cleanly and missing separators, duplicate commas, or stray closing braces fail with Parse errors

  @SCN-CDOC-015 @EARS-CDOC-018 @status:forward-draft
  Scenario: Override or recursively merge duplicate object keys
    Given HOCON documents with duplicate scalar, list, null, and nested object keys
    When the parser inserts duplicate keys into objects
    Then object pairs merge recursively and non-object values override and reset prior objects

  @SCN-CDOC-016 @EARS-CDOC-019 @status:forward-draft
  Scenario: Expand path-expression keys with slashes, numeric segments, and quoting helpers
    Given HOCON documents with dotted, slash, numeric, quoted, and unusual-whitespace path keys
    When the parser expands path keys and ConfigPath splits, joins, and quotes strings
    Then nested objects expand under NestingBudget and path helpers round-trip identically

  @SCN-CDOC-017 @EARS-CDOC-020 @status:forward-draft
  Scenario: Accept UTF-8 BOM and record accurate value and error line numbers
    Given HOCON inputs with UTF-8 BOM at start, in whitespace, and inside strings, plus multi-line separator values and errors
    When Config::parse_str and ConfigValue::parse_str parse the inputs
    Then BOM whitespace is skipped, string BOM is preserved, and value and error origins carry exact 1-based line numbers

  @SCN-CDOC-018 @EARS-CDOC-021 @status:forward-draft
  Scenario: Fuzz the HOCON parser and replay minimized regressions on stable Rust
    Given arbitrary byte sequences and committed files under tests/fuzz_regressions/
    When config_parse and fuzz_regressions_test parse each input under NestingBudget
    Then every parse finishes in Ok, ConfigError::Parse, or ConfigError::WrongType without panicking

  @SCN-CDOC-019 @EARS-CDOC-022 @status:forward-draft
  Scenario: Tokenize and parse unquoted strings with internal whitespace and keyword boundaries
    Given HOCON inputs containing unquoted strings with spaces, slashes, round braces, embedded keywords, and forbidden boundaries
    When the tokenizer and parser scan the inputs under NestingBudget
    Then leading keywords split at token start, internal horizontal whitespace is preserved, trailing whitespace is trimmed, and forbidden characters or // stop unquoted text

  @SCN-CDOC-020 @EARS-CDOC-023 @status:forward-draft
  Scenario: Tokenize and parse triple-quoted multi-line strings with accurate following origin lines
    Given HOCON inputs containing empty, single-line, multi-line, extra-quote, and unclosed triple-quoted strings followed by other fields
    When the tokenizer and parser parse each document
    Then triple-quoted content is taken literally across lines, extra trailing quotes stay in content, and values on subsequent lines receive exact 1-based origin lines

  @SCN-CDOC-021 @EARS-CDOC-024 @status:forward-draft
  Scenario: Apply HOCON automatic type conversions and lowercase BoolWord recognition
    Given configurations with quoted and unquoted boolean words, numeric strings, numbers, booleans, nulls, lists, and objects
    When BoolWord::parse and Config typed getters evaluate each path
    Then lowercase true/yes/on/false/no/off convert in get_bool, valid string-number-boolean conversions succeed, and disallowed or case-mismatched conversions return WrongType

  @SCN-CDOC-022 @EARS-CDOC-025 @status:forward-draft
  Scenario: Read nested objects and enumerate non-null leaf entries with canonical path quoting
    Given empty and populated configurations with nested objects, empty objects, null fields, and special-character keys
    When Config::get_object and Config::entries inspect the configuration
    Then get_object returns nested objects and entries enumerates all non-null leaves in deterministic order whose rendered paths resolve back via get_value

  @SCN-CDOC-023 @EARS-CDOC-026 @status:forward-draft
  Scenario: Join simple values on one line into a string
    Given fields, list elements, and keys holding several strings, numbers, booleans, and nulls on one line
    When the parser reads each document
    Then the values join with the whitespace between them, numbers stay as written, and a single value keeps its type

  @SCN-CDOC-024 @EARS-CDOC-027 @status:forward-draft
  Scenario: Append lists and merge objects on one line
    Given adjacent lists and adjacent objects separated by spaces or by newlines
    When the parser reads each document
    Then values on one line append or merge with the right side winning, and a newline between them ends the value

  @SCN-CDOC-025 @EARS-CDOC-028 @status:forward-draft
  Scenario: Reject concatenations that mix kinds
    Given fields that place a simple value, a list, or an object next to a value of another kind
    When the parser reads each document
    Then the parse fails with WrongType naming the path and both kinds, and list or object keys fail with a parse error

  @SCN-CDOC-026 @EARS-CDOC-029 @status:forward-draft
  Scenario: Read lists and numerically indexed objects
    Given lists, and objects whose integer keys are out of order, have gaps, or sit beside other keys
    When an application calls the list getters
    Then the elements return in order, integer keys sort by number, and other keys are ignored

  @SCN-CDOC-027 @EARS-CDOC-030 @status:forward-draft
  Scenario: Reject values that do not convert to a list
    Given scalars, empty objects, objects without an integer key, and lists with elements of another type
    When an application calls the list getters
    Then the getter returns WrongType naming the expected and the actual kind

  @SCN-CDOC-028 @EARS-CDOC-031 @status:forward-draft
  Scenario: Parse equivalent spellings to equal trees
    Given groups of documents that spell the same data in JSON and in several HOCON forms
    When the parser reads each document
    Then every tree in a group is equal

  @SCN-CDOC-029 @EARS-CDOC-032 @status:forward-draft
  Scenario: Render a config that parses back to an equal tree
    Given resolved and unresolved configs with special strings, numbers, keys, concatenations, and pending merges
    When Config::render writes each one with every combination of syntax, layout, and comment options
    Then the text parses back to an equal tree and resolves to an equal config

  @SCN-CDOC-030 @EARS-CDOC-033 @status:forward-draft
  Scenario: Name the origins of values and hide the environment
    Given values from files, resources, URLs, the environment, and merges of several sources
    When Config::render writes origin comments or hides environment values
    Then each comment names the source and the line of its value, and hidden values show a placeholder
