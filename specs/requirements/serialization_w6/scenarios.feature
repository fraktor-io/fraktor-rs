# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Async serializers and synchronous calls

  @SCN-ASER-001 @EARS-ASER-001 @status:reverse-draft
  Scenario: Look up an async serializer and round-trip through the asynchronous entry points
    Given an async serializer is bound to a type
    When the serializer is looked up for a message of that type and serialization and deserialization are performed through the asynchronous entry points
    Then the same serializer is returned and a message equal to the original is obtained

  @SCN-ASER-002 @EARS-ASER-002 @status:reverse-draft
  Scenario: Calling through the synchronous entry points logs a warning
    Given an async serializer is bound to a type
    When serialization and deserialization are performed through the synchronous entry points
    Then exactly 1 warning is logged per call

  @SCN-ASER-003 @EARS-ASER-003 @status:reverse-draft
  Scenario: Wait for a pending future in a configuration that can wait
    Given a configuration with the blocking-api feature in which an asynchronous operation returns a pending future
    When a synchronous entry point is called and another thread completes the future
    Then the call waits for completion and returns the completed value or failure

  @SCN-ASER-004 @EARS-ASER-004 @status:reverse-draft
  Scenario: Drop a pending future in a configuration that cannot wait
    Given a configuration without the blocking-api feature in which an asynchronous operation returns a pending future
    When a synchronous entry point is called
    Then an IllegalState failure is returned and the future is dropped without completion
