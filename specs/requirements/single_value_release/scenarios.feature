# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Release of the user values that a stage holds

  @SCN-SVR-001 @EARS-SVR-001 @status:reverse-draft
  Scenario: A stage releases every value alone
    Given a seq sink with three values or a stateful map with its last element and a failure
    When the stream fails, stops, completes unread or is cancelled
    Then every value is released and no two panics meet

  @SCN-SVR-002 @EARS-SVR-002 @status:reverse-draft
  Scenario: The failure passes a destructor that panics
    Given a detacher or a partition that holds an element whose destructor panics
    When the upstream or the function of the partition fails
    Then the neighbour gets that failure and not the panic

  @SCN-SVR-003 @EARS-SVR-003 @status:reverse-draft
  Scenario: The demand passes a destructor that panics
    Given a partition with an element for no open outlet
    When the partition drops the element
    Then the upstream is asked for the next element

  @SCN-SVR-004 @EARS-SVR-004 @status:reverse-draft
  Scenario: The result of a scan passes a destructor that panics
    Given a scan whose future and whose current value panic in their destructors
    When the future completes
    Then the neighbour gets the result and not the panic
