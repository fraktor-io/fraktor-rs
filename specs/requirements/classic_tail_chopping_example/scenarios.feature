# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Use a backup destination when a reply is slow

  @SCN-CTC-001 @EARS-CTC-001 @status:reverse-draft
  Scenario: Return the first reply or a final timeout exactly once
    Given a query to the primary has been started
    When no reply arrives from the primary by the initial deadline
    Then also query the backup and start the final timer
    And return the reply that arrives first, or return a final timeout if neither replies
    And subsequent replies do not reach the caller
