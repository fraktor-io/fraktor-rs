# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Attributes priority resolution, scope stack restoration, and fromMaterializer attribute inheritance
  Acceptance scenarios derived forward from the Pekko v2.0.0 Attributes, PhasedFusingActorMaterializer, and fromMaterializer (reverse-draft).

  @SCN-SAR-001 @EARS-SAR-001 @EARS-SAR-002 @EARS-SAR-004 @EARS-SAR-006 @EARS-SAR-007 @EARS-SAR-008 @status:reverse-draft
  Scenario: Nested pushes and pops preserve precedence and restore scopes for default, graph, stage, and inner fromMaterializer attributes
    Given the materializer's default Dispatcher and InputBuffer attributes are set
    When graph attributes, stage attributes, and inner fromMaterializer attributes are pushed in that order and then popped one at a time
    Then get always returns the innermost value, getFirst returns the default attribute, nameLifted preserves outer-first order, and pop returns to the parent scope

  @SCN-SAR-002 @EARS-SAR-003 @EARS-SAR-005 @status:reverse-draft
  Scenario: Even a section with only AsyncBoundary has isAsync true, and an unregistered mandatory attribute lookup fails without breaking defaults
    Given only materializer default attributes are stacked
    When an AsyncBoundary attribute without a Dispatcher is pushed and an unregistered mandatory attribute is looked up
    Then isAsync becomes true and the default InputBuffer mandatory attribute is preserved after the mandatory attribute lookup fails
