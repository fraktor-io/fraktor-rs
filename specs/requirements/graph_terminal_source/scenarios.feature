# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Terminal publisher signals

  @SCN-GTS-001 @EARS-GTS-001 @EARS-GTS-002 @status:reverse-draft
  Scenario: Only lazy publishers wait for demand
    Given eager and lazy publishers for completion and failure
    When the interpreter drains before and after the first lazy request
    Then eager publishers signal at startup and lazy publishers signal on request
    And each graph closes with exactly one completion or its original failure and no elements

  @SCN-GTS-002 @EARS-GTS-003 @status:reverse-draft
  Scenario: Cancellation suppresses lazy signals
    Given lazy completion and failure publishers without demand
    When the subscriber cancels and the interpreter drains
    Then both graphs close without delivering any event
