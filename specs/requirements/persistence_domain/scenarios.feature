# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Pure persistence domain values

  @SCN-PDM-001 @EARS-PDM-001 @status:reverse-draft
  Scenario: Snapshot selection criteria match only within inclusive bounds
    Given criteria with sequence bounds 5 to 10 and timestamp bounds 100 to 200
    When snapshots at the bounds and one step outside each bound are checked
    Then only the snapshots within every bound match

  @SCN-PDM-002 @EARS-PDM-002 @EARS-PDM-003 @status:reverse-draft
  Scenario: Recovery never loads a snapshot beyond the replay bound
    Given a custom recovery from the latest snapshot up to sequence number 3 and a skipped recovery
    When the snapshot criteria for loading are computed
    Then the custom recovery matches a snapshot at 3 but not at 4, and the skipped recovery matches no saved snapshot

  @SCN-PDM-003 @EARS-PDM-004 @status:reverse-draft
  Scenario: Snapshot-count retention rejects zero counts
    Given an event count or a kept snapshot count of zero
    When snapshot-count retention is configured
    Then the configuration is rejected

  @SCN-PDM-004 @EARS-PDM-005 @EARS-PDM-006 @status:reverse-draft
  Scenario: Retention deletes nothing beyond the saved snapshot
    Given retention every 3 events keeping 2 snapshots, with and without event deletion
    When a snapshot at sequence number 12 is saved
    Then events up to 6 are deleted only with event deletion, and no event beyond 12 is selected

  @SCN-PDM-005 @EARS-PDM-007 @status:reverse-draft
  Scenario: Durable state accepts only the next revision
    Given a stored revision 4
    When writes name revisions 3, 4, 5 and 6
    Then only the write naming revision 5 is accepted

  @SCN-PDM-006 @EARS-PDM-008 @status:reverse-draft
  Scenario: Sequence numbers advance by one until the maximum
    Given the sequence number zero and the maximum sequence number
    When their successors are computed
    Then zero advances to one and the maximum has no successor

  @SCN-PDM-007 @EARS-PDM-009 @status:reverse-draft
  Scenario: Only the persisted mode writes the journal
    Given the persisted, ephemeral and deferred modes
    When their journal writes and retained writes are checked
    Then only the persisted mode writes the journal and the deferred mode retains nothing

  @SCN-PDM-008 @EARS-PDM-010 @EARS-PDM-011 @EARS-PDM-012 @status:reverse-draft
  Scenario: The delivery window issues consecutive ids under the cap
    Given a delivery window with a cap of 2
    When two deliveries are issued, a third is attempted, and ids are confirmed twice or unknown
    Then the ids are 1 and 2, the third is refused, and only the first confirm of an issued id counts

  @SCN-PDM-009 @EARS-PDM-013 @status:reverse-draft
  Scenario: Redelivery selects overdue deliveries up to the burst limit
    Given a redelivery interval of 5, a burst limit of 2 and a warning at attempt 3
    When deliveries sent at 10 and 11 are checked at 15
    Then only the delivery sent at 10 is overdue, a tick stops after 2, and only attempt 3 warns

  @SCN-PDM-010 @EARS-PDM-014 @EARS-PDM-015 @EARS-PDM-016 @status:reverse-draft
  Scenario: The effector gates commands by phase
    Given an effector in each phase and a stash with capacity 2
    When commands arrive and writes or stops are requested
    Then only the ready phase handles commands or starts a write, in-flight phases stash up to 2, and a stop discards commands
