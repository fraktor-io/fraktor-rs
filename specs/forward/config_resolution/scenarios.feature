# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: HOCON substitution cycle detection, lookup verdicts, and expansion budgets
  Pure domain types VisitStack, ResolveVerdict, and ExpansionBudget for substitution resolution (#1012).

  @SCN-CRES-001 @EARS-CRES-001 @EARS-CRES-002 @status:forward-draft
  Scenario: Decide substitution lookup verdicts for required and optional references
    Given all combinations of optionality, tree presence, environment fallback flag, and environment presence
    When ResolveVerdict decides the lookup outcome
    Then optional lookups never error, required missing lookups never yield a value, and tree values block environment fallback

  @SCN-CRES-002 @EARS-CRES-003 @EARS-CRES-004 @status:forward-draft
  Scenario: Detect cycles and enforce capacity bounds on VisitStack
    Given a VisitStack with a configured capacity
    When nodes are pushed and popped across cycle, capacity-limit, and round-trip sequences
    Then push rejects with Cycle if and only if the node is already active, depth never exceeds capacity, and pop restores state after push

  @SCN-CRES-003 @EARS-CRES-005 @status:forward-draft
  Scenario: Bound expansion bytes and steps with sticky exhaustion
    Given an ExpansionBudget with configured byte and step maxima
    When consumption requests stay within or exceed remaining bytes or steps
    Then bytes and steps never exceed their maxima and exhaustion persists across all subsequent consume calls
