# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Collect hotel quotes

  @SCN-CAG-001 @EARS-CAG-001 @status:reverse-draft
  Scenario: Finish aggregation when quotes are all collected or the receive timeout expires
    Given quotes were requested from 2 hotels
    When both quotes arrive or no new quote arrives between the last receipt and the deadline
    Then return the received quotes in price order exactly once
    And do not resend the result even if a quote arrives later
