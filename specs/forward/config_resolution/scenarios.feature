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

  @SCN-CRES-004 @EARS-CRES-001 @EARS-CRES-002 @EARS-CRES-003 @EARS-CRES-005 @EARS-CRES-006 @EARS-CRES-008 @status:forward-draft
  Scenario: Resolve required and optional substitutions lazily with cycle detection and partial reads
    Given a parsed HOCON Config containing required substitutions, optional substitutions, cycles, or independent values
    When Config::resolve or typed getters are invoked
    Then required missing substitutions fail naming the path, optional missing substitutions remove their field or array element, required cycles fail with their chain, expansion budgets hold, unrelated values remain readable before resolution, and a partial resolve keeps an unresolvable reference as written

  @SCN-CRES-005 @EARS-CRES-006 @EARS-CRES-007 @status:forward-draft
  Scenario: Resolve substitutions inside merge stacks and concatenations in definition order
    Given a parsed HOCON Config with delayed merge stacks and string, list, or object concatenations containing required or optional substitutions
    When Config::resolve or partial getters are invoked
    Then merge stacks resolve in definition order with winning layers first, concatenations preserve whitespace and optional-missing rules, and known non-object fields remain readable before resolution

  @SCN-CRES-006 @EARS-CRES-009 @EARS-CRES-010 @status:forward-draft
  Scenario: Resolve self-referential substitutions against the earlier definition
    Given a parsed HOCON Config with fields that refer to themselves directly, along a path, or through other fields
    When Config::resolve is invoked
    Then each self-reference reads the layers strictly below its own, references from child fields read the final value, hidden substitutions are never evaluated, and a required self-reference without an earlier definition fails with its cycle

  @SCN-CRES-007 @EARS-CRES-011 @status:forward-draft
  Scenario: Append elements to a list with the separator +=
    Given a parsed HOCON Config with fields that are defined once or several times with +=
    When Config::resolve is invoked
    Then each append adds its element behind the list defined below it, a missing list counts as empty, a list that a substitution brings from below is read, and a value that is no list fails with WrongType

  @SCN-CRES-008 @EARS-CRES-012 @EARS-CRES-013 @EARS-CRES-014 @status:forward-draft
  Scenario: Fall back to environment variables for substitutions that the tree does not define
    Given a parsed HOCON Config with substitutions, with and without the [] suffix, and an environment provider
    When Config::resolve_with_env is invoked
    Then a path that the tree does not define reads its variable or the object of the variables below it, a definition in the tree blocks the environment even when it is null, and a list ends at the first index that is not set
