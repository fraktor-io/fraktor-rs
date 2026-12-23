# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Scheduling in the standard fork-join executor

  @SCN-FJE-001 @EARS-FJE-001 @EARS-FJE-002 @status:reverse-draft
  Scenario: A burst reaches sleeping workers
    Given sleeping workers
    When several tasks arrive before a woken worker answers
    Then each waiting task has a signal of its own while a worker sleeps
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

  @SCN-FJE-004 @EARS-FJE-006 @status:reverse-draft
  Scenario: The pool tells whether it has a thread to spare
    Given a pool whose workers all have a task or are on their way to one
    Then the pool says that it is at full throttle
    When a worker finds no more work or ends after shutdown
    Then the pool says that it is not at full throttle
