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
  @SCN-CLOD-004 @EARS-CLOD-004 @status:forward-draft
  Scenario: Override the references with the application
    Given an application and two references that define the same setting
    When they are loaded
    Then the application wins, and the first reference wins without it
  @SCN-CLOD-005 @EARS-CLOD-005 @status:forward-draft
  Scenario: Override what a reference reads
    Given a reference with a setting and a substitution of it
    When the application overrides the setting
    Then the substitution has the overriding value
  @SCN-CLOD-006 @EARS-CLOD-006 @status:forward-draft
  Scenario: Refuse an incomplete reference
    Given a reference with a substitution that only the application or a forced variable defines
    When they are loaded
    Then the load fails and names the reference
  @SCN-CLOD-007 @EARS-CLOD-007 @status:forward-draft
  Scenario: Read a setting of another reference
    Given the references of Pekko Cluster Sharding, Cluster Tools, and Distributed Data
    When they are loaded together
    Then the settings that one reads from another have their values
  @SCN-CLOD-008 @EARS-CLOD-008 @EARS-CLOD-009 @status:forward-draft
  Scenario: Turn on the forced variables
    Given a CONFIG_FORCE_ variable for a setting of the application
    When the application is loaded with and without the opt-in
    Then the variable wins with the opt-in, and is ignored without it
  @SCN-CLOD-009 @EARS-CLOD-010 @status:forward-draft
  Scenario: Override the syntax of a filename or basename
    Given an exact file and an application with both JSON and HOCON files
    When the caller specifies HOCON for the exact file and JSON for the application
    Then the factory parses the exact path as HOCON and reads only the JSON application file
