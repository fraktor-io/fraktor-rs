# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: GraphDSL topology wiring, reverse arrows, partial graphs, and SourceSink
  Acceptance scenarios derived forward from Pekko v2.0.0 source and specs (reverse-draft).

  @SCN-GDT-001 @EARS-GDT-001 @EARS-GDT-002 @status:reverse-draft
  Scenario: The Builder connects internal ports to build a partial graph and rejects duplicate wiring
    Given the Builder holds unwired ports
    When internal ports are connected to complete construction or a duplicate connection is attempted
    Then no non-public unwired port remains and the duplicate connection is rejected
    And the Builder goes on with the ports and wires it had before the rejection

  @SCN-GDT-002 @EARS-GDT-003 @status:reverse-draft
  Scenario: Implicit wiring allocates unwired ports in order and rejects further connections when none remain
    Given UniformFanInShape has 2 unwired inputs
    When implicit wiring is performed 2 times and then attempted a 3rd time
    Then each allocation uses the lowest-numbered unwired port and the 3rd attempt is rejected

  @SCN-GDT-003 @EARS-GDT-004 @status:reverse-draft
  Scenario: SourceSink allows subscription after Warn and terminates on Cancel timeout
    Given SourceSink is waiting for a subscription
    When a subscription starts after the Warn timeout or the Cancel timeout expires
    Then SourceSink does not terminate on timeout after subscription and terminates when the Cancel timeout expires
