# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Bidirectional flow BidiFlow, Flow.join, and CoupledTerminationFlow
  Acceptance scenarios derived forward from Pekko v2.0.0 source and specs (reverse-draft).

  @SCN-BCF-001 @EARS-BCF-001 @status:reverse-draft
  Scenario: The forward and reverse paths of standard BidiFlow terminate independently
    Given both channels of an uncoupled BidiFlow are open
    When the reverse path completes after the forward path completes, or the reverse path fails after the forward path is cancelled
    Then each path terminates independently without forcing the other to terminate

  @SCN-BCF-002 @EARS-BCF-002 @EARS-BCF-003 @status:reverse-draft
  Scenario: CoupledTerminationBidi propagates completion or failure on one side and completes the remaining output on normal downstream cancellation
    Given both channels of a CoupledTerminationBidi in coupled mode are open
    When one channel completes, fails, or is cancelled
    Then failure propagates to both channels, normal cancellation completes the remaining output, and the entire stage terminates
