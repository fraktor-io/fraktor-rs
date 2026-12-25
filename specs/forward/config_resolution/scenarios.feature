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

  @SCN-CRES-004 @EARS-CRES-001 @EARS-CRES-002 @EARS-CRES-003 @EARS-CRES-005 @EARS-CRES-006 @status:forward-draft
  Scenario: Resolve required and optional substitutions lazily with cycle detection and partial reads
    Given a parsed HOCON Config containing required substitutions, optional substitutions, cycles, or independent values
    When Config::resolve or typed getters are invoked
    Then required missing substitutions fail naming the path, optional missing substitutions remove their field or array element, required cycles fail with their chain, expansion budgets hold, and unrelated values remain readable before resolution

  @SCN-CRES-005 @EARS-CRES-006 @EARS-CRES-007 @status:forward-draft
  Scenario: Resolve substitutions inside merge stacks and concatenations in definition order
    Given a parsed HOCON Config with delayed merge stacks and string, list, or object concatenations containing required or optional substitutions
    When Config::resolve or partial getters are invoked
    Then merge stacks resolve in definition order with winning layers first, concatenations preserve whitespace and optional-missing rules, and known non-object fields remain readable before resolution

  @SCN-CRES-006 @EARS-CRES-008 @status:forward-draft
  Scenario: Resolve self-referential substitutions against layers strictly below the current definition
    Given a parsed HOCON Config with direct, indirect, nested-path, or concatenated self-referential substitutions, or with references to a field inside its own array or object, in a merge stack
    When StackWindow selects layers below the current index and Config::resolve evaluates the stack
    Then each self-reference reads the prior definition strictly below its own layer, a reference inside an array or object never looks backward and is a cycle, child sibling references keep seeing the merged object, and shadowed substitutions are not evaluated
