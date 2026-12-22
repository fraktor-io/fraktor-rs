# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Scheduling in the standard fork-join executor

  @SCN-FJE-001 @EARS-FJE-001 @EARS-FJE-002 @status:reverse-draft
  Scenario: A burst reaches sleeping workers
    Given sleeping workers
    When several tasks arrive before the first woken worker answers
    Then one signal is under way at a time and each woken worker hands it on
    And every worker claims the oldest task it can choose

  @SCN-FJE-002 @EARS-FJE-003 @status:reverse-draft
  Scenario: Self-submissions compete with other work
    Given two busy workers
    When a callback keeps resubmitting itself while a task waits elsewhere
    Then that worker claims the waiting task after at most three local claims

  @SCN-FJE-003 @EARS-FJE-004 @EARS-FJE-005 @status:reverse-draft
  Scenario: A worker panics with queued work
    Given a callback has submitted a continuation
    When the callback panics before or during shutdown
    Then a replacement claims the continuation
    And shutdown rejects new submissions and runs all accepted tasks
