// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Boundary contract for a per-parent `ChildrenContainer` (`ChildrenHub`), replacing the
// system-wide actor/parent tables (#2440).
//
// Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:23-224`
//   (`EmptyChildrenContainer`, `NormalChildrenContainer`, `TerminatingChildrenContainer`,
//   `TerminatedChildrenContainer`, `reserve`, `unreserve`, `add`, `shallDie`, `remove`).
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:132-245`
//   (`reserveChild`, `unreserveChild`, `initChild`, `setChildrenTerminationReason`,
//   `setTerminated`, `getSingleChild`, `removeChildAndGetStateChange`).
//
// Deliberate differences:
// - Function references owned by a parent share the same `ChildrenHub` lock as its
//   children rather than a separate CAS field (`_functionRefsDoNotCallMeDirectly`), while
//   keeping separate namespaces and preferring visible cell children over same-named
//   function references in `getSingleChild`, matching Pekko (`Children.scala:230-243`).
// - A committed child that has not yet passed `initChild` is stored inside its slot
//   (`Noted`) so its handle stays owned by the parent while remaining hidden from
//   `children()` and `child(name)` until `initChild` promotes it to `Visible`.
module children_container_rules {
  type Contract = {
    duplicateReserve: bool,
    reserveWhileTerminating: bool,
    visibleWhileNotReady: bool,
    waitEndedWhileDyingLeft: bool,
    childLeftAfterTerminate: bool,
    fnRefShadowedCell: bool,
  }

  pure val fresh: Contract = {
    duplicateReserve: false,
    reserveWhileTerminating: false,
    visibleWhileNotReady: false,
    waitEndedWhileDyingLeft: false,
    childLeftAfterTerminate: false,
    fnRefShadowedCell: false,
  }

  pure def observe(
    c: Contract,
    duplicateReserve: bool,
    reserveWhileTerminating: bool,
    visibleWhileNotReady: bool,
    waitEndedWhileDyingLeft: bool,
    childLeftAfterTerminate: bool,
    fnRefShadowedCell: bool,
  ): Contract = {
    duplicateReserve: c.duplicateReserve or duplicateReserve,
    reserveWhileTerminating: c.reserveWhileTerminating or reserveWhileTerminating,
    visibleWhileNotReady: c.visibleWhileNotReady or visibleWhileNotReady,
    waitEndedWhileDyingLeft: c.waitEndedWhileDyingLeft or waitEndedWhileDyingLeft,
    childLeftAfterTerminate: c.childLeftAfterTerminate or childLeftAfterTerminate,
    fnRefShadowedCell: c.fnRefShadowedCell or fnRefShadowedCell,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.duplicateReserve),
    not(c.reserveWhileTerminating),
    not(c.visibleWhileNotReady),
    not(c.waitEndedWhileDyingLeft),
    not(c.childLeftAfterTerminate),
    not(c.fnRefShadowedCell),
  }
}
