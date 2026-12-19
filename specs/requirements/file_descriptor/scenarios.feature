# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: File descriptor metrics

  @SCN-FDG-001 @EARS-FDG-001 @status:reverse-draft
  Scenario: Read the descriptor gauges in registration order
    Given the open count and limit are available from the system
    When the caller reads the open, max and ratio gauges in order
    Then the first two gauges return exact counts and the last returns their ratio
    And a zero limit gives a NaN ratio
    And a failed read stops that gauge at the first error
