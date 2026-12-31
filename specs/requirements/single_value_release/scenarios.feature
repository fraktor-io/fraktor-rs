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
    Given a detacher, a partition, a throttle, a wire tap, a retry, an island or a virtual processor
    And a value whose destructor panics in it
    When the upstream fails, the stage fails or the stream is shut down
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

  @SCN-SVR-005 @EARS-SVR-005 @status:reverse-draft
  Scenario: The next signal of every other stage passes a destructor that panics
    Given a count sink, a throttle, a monitor, a retry, an island or another stage with a value whose destructor panics
    When the stage goes on without the value or its downstream cancels
    Then the neighbour gets the demand, the element or the cancellation and not the panic

  @SCN-SVR-006 @EARS-SVR-006 @status:reverse-draft
  Scenario: The caller of a stage gets no panic of a destructor
    Given a virtual processor without a subscriber or a fan-out publisher that is over
    When it lets go of a value whose destructor panics
    Then its caller gets no panic
