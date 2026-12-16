# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Stream supervision directives, error recovery, error mapping, and wireTap fault isolation
  Acceptance scenarios derived from upstream Apache Pekko v2.0.0 source and specs (reverse-draft).

  @SCN-SSR-001 @EARS-SSR-001 @EARS-SSR-002 @EARS-SSR-003 @EARS-SSR-004 @EARS-SSR-009 @status:reverse-draft
  Scenario: Supervision directives Stop, Resume, Restart, and onErrorContinue match upstream behavior
    Given the stage is in its initial state
    When the transition sequence specified by upstream Pekko v2.0.0 is executed
    Then all invariants of the target domain hold

  @SCN-SSR-002 @EARS-SSR-005 @EARS-SSR-008 @status:reverse-draft
  Scenario: recover, onErrorComplete, and wireTap recover from or isolate failures
    Given the stage is in its initial state
    When the transition sequence specified by upstream Pekko v2.0.0 is executed
    Then all invariants of the target domain hold

  @SCN-SSR-003 @EARS-SSR-006 @EARS-SSR-007 @status:reverse-draft
  Scenario: recoverWithRetries retry limit and mapError error transformation are enforced
    Given the stage is in its initial state
    When the transition sequence specified by upstream Pekko v2.0.0 is executed
    Then all invariants of the target domain hold
