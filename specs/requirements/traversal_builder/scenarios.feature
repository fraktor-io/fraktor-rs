# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: TraversalBuilder wiring completion, materialized value composition, and nested async island construction
  Acceptance scenarios derived forward from the Pekko v2.0.0 TraversalBuilder, Materialization, and PhasedFusingActorMaterializer (reverse-draft).

  @SCN-STB-001 @EARS-STB-001 @EARS-STB-002 @EARS-STB-003 @EARS-STB-004 @EARS-STB-005 @status:reverse-draft
  Scenario: TraversalBuilder rejects traversal requests while outputs are unwired and Keep.left yields 1 value after wiring is complete
    Given TraversalBuilder has 2 unwired output ports
    When a caller requests a traversal with outputs still unwired, then wires all outputs and applies composite rewiring and Keep.left
    Then the initial request is rejected and exactly 1 materialized value from the left remains on top of the stack at completion

  @SCN-STB-002 @EARS-STB-004 @EARS-STB-005 @EARS-STB-006 @status:reverse-draft
  Scenario: Transform side effects are preserved through successive composition of Keep.right, Keep.both, and Keep.none
    Given all output ports are wired and TraversalBuilder is complete
    When a caller applies Transform, composes Keep.right, Keep.both, and Keep.none in order, and then completes materialize
    Then the Transform side-effect execution count is preserved even when the final value is replaced with NotUsed and the stack length ends at 1

  @SCN-STB-003 @EARS-STB-005 @EARS-STB-007 @status:reverse-draft
  Scenario: With the isAsync attribute, EnterIsland and ExitIsland fit inside PushAttributes and PopAttributes
    Given TraversalBuilder is complete
    When it enters an async island with the isAsync attribute, materializes the stage, and exits the island
    Then islandDepth <= attrDepth always holds and both depths return to 0 on completion

  @SCN-STB-004 @EARS-STB-005 @status:reverse-draft
  Scenario: Fraktor rejects a plan that leaves multiple uncomposed materialized values
    Given 2 stages push materialized values and there is no instruction to compose the values
    When the plan is materialized
    Then a stack length mismatch is returned as an error
