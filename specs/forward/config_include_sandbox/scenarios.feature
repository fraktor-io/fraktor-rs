# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Included files and the process environment
  FsIncludeResolver reads documents below a root directory, and StdEnvProvider reads environment variables (#1022).

  @SCN-CSBX-001 @EARS-CSBX-001 @EARS-CSBX-002 @status:forward-draft
  Scenario: Follow a symbolic link out of the root
    Given a root directory with a link to a directory or to a document beside it
    When a document behind the link is included
    Then it is refused, and it is read when the caller has opted in

  @SCN-CSBX-002 @EARS-CSBX-001 @EARS-CSBX-002 @status:forward-draft
  Scenario: Leave the root with the text of a path
    Given a document in a directory whose name begins with the name of the root
    When its absolute path or a path with parent segments is included
    Then it is refused, and it is read when the caller has opted in

  @SCN-CSBX-003 @EARS-CSBX-003 @EARS-CSBX-004 @status:forward-draft
  Scenario: Choose the format by the extension
    Given documents with the extensions .conf, .json, another one, and none
    When each of them is included by its full name
    Then .conf is HOCON, .json is JSON, and the other names are basenames

  @SCN-CSBX-004 @EARS-CSBX-004 @status:forward-draft
  Scenario: Read every format of a basename
    Given name.json and name.conf
    When name is included
    Then both are found with name.conf last

  @SCN-CSBX-005 @EARS-CSBX-005 @status:forward-draft
  Scenario: Include from the directory of the includer
    Given documents that include names, over directories, parent segments, and a link to a document
    When the first one is loaded
    Then each name is looked up beside the path of its includer, and a cycle is reported as one

  @SCN-CSBX-006 @EARS-CSBX-006 @status:forward-draft
  Scenario: Fail to read a document that exists
    Given a directory in the place of a document, and a document that is not UTF-8
    When it is included without required(...)
    Then the include is an error, and a name with nothing behind it is missing

  @SCN-CSBX-007 @EARS-CSBX-007 @EARS-CSBX-008 @status:forward-draft
  Scenario: Look up an environment variable
    Given a process with variables in upper and mixed case and one that is no Unicode text
    When the variables are looked up by name and by prefix
    Then case matters, an empty value is a value, and only the text that is no Unicode and is asked for is an error
