# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Return customer information update results to callers with a Classic actor

  @SCN-CPT-001 @EARS-CPT-001 @status:reverse-draft
  Scenario: Updates complete in the reverse order of the requests, with a concurrency limit
    Given updates arrive from different callers for each customer
    When the later update fails first and the earlier update succeeds
    Then each caller receives the result for its customer once
    And while 10 updates are in progress the repository rejects the next update, then sends only the next 1 update to storage when 1 update completes with success, failure, or an unexpected response

  @SCN-CPT-002 @EARS-CPT-002 @status:reverse-draft
  Scenario: Updates for the same customer use the same slot after restart
    Given the parent restarted the repository while waiting for a storage result
    When a stale completion notification arrives after new requests have filled all processing slots
    Then there is no reply to the old caller, and the new update's processing slot and reply destination remain unchanged
    And the next request is rejected because the slots are full
    And when the new update completes, reply only to its caller once and accept the next request
