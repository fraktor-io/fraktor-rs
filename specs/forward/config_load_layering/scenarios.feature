# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Layered loading of configurations
  Names of forced environment overrides (#1017).
  @SCN-CLOD-001 @EARS-CLOD-001 @status:forward-draft
  Scenario: Map runs of underscores in a forced name
    Given a name with the CONFIG_FORCE_ prefix and runs of one, two, and three underscores
    When the name is mangled
    Then the prefix is gone, the runs are a dot, a dash, and an underscore, and the key is no longer than the name
  @SCN-CLOD-002 @EARS-CLOD-002 @status:forward-draft
  Scenario: Leave other variables alone
    Given a name without the exact CONFIG_FORCE_ prefix
    When the name is mangled
    Then no key is produced
  @SCN-CLOD-003 @EARS-CLOD-003 @status:forward-draft
  Scenario: Reject a run of underscores without a meaning
    Given a name with the CONFIG_FORCE_ prefix and four or more underscores in a row after it
    When the name is mangled
    Then an error is reported
