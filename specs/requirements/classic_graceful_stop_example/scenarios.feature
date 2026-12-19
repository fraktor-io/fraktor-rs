# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Classic gracefulStop usage example

  @SCN-CGS-001 @EARS-CGS-001 @status:reverse-draft
  Scenario: Forward a job while running
    Given there is a running coordinator that watches a child worker
    When 1 job is sent with no messages pending
    Then the coordinator and the worker each receive 1 message, for a total of 2 messages

  @SCN-CGS-002 @EARS-CGS-002 @status:reverse-draft
  Scenario: Reject jobs after Shutdown and stop after waiting for the child
    Given there is a running coordinator that watches a child worker
    When Shutdown is sent via gracefulStop, then 1 job is sent, and then queued messages are delivered 1 at a time
    Then the worker stops, the job is rejected, and then the coordinator stops and gracefulStop completes with true
