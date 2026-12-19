# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Start a child actor for each request to leave home

  @SCN-CPS-001 @EARS-CPS-001 @status:reverse-draft
  Scenario: Items for 2 people arrive in different orders
    Given Alice and Bobby each asked to leave home
    When Alice's keys and Bobby's wallet arrive and Alice's wait for a reply times out
    Then neither child replies and both wait for the remaining items
    And as each person's items are collected in full, only that person's child actor replies to the requester and stops
