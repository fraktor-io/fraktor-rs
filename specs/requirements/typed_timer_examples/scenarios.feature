# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Typed timer examples

  @SCN-TTE-001 @EARS-TTE-001 @status:reverse-draft
  Scenario: Buncher sends by deadline and item count
    Given there is a Buncher holding no items
    When items are sent in sequence and the clock is advanced
    Then the first input determines the deadline, and items arrive in input order when the upper limit is reached or the deadline arrives

  @SCN-TTE-002 @EARS-TTE-002 @status:reverse-draft
  Scenario: TailChopping backup send and first response
    Given there are a primary and a backup destination
    When we wait for the primary response or its deadline and then advance the clock until the backup responds or the final deadline arrives
    Then TailChopping returns the first response and stops. If neither side responds, it returns a timeout once at the deadline after the backup send

  @SCN-TTE-003 @EARS-TTE-003 @status:reverse-draft
  Scenario: Fixed-delay permits and waiting slots
    Given the two waiting slots of a rate limiter that passed the first permit are occupied
    When the next request is sent and the clock advances through two refills
    Then the next request is rejected, and the two waiting requests are permitted in arrival order, one per refill
