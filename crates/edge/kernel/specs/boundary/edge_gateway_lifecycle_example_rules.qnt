// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the hub and the devices of the `edge_gateway_lifecycle` example promise to those who use them:
// no message disappears, and a device that waits to reconnect does not begin its delay again.
//
// Pekko: no counterpart.
module edge_gateway_lifecycle_example_rules {
  // fraktor-added: state of a session. `Stopped` is a hub that has ended, which has no sessions.
  type Phase = Disconnected | Handshaking | Active | Reconnecting | Stopped

  // fraktor-added: what a user sees of the display, the hub, and their messages. `inDevice` and `inHub` are
  // the messages that wait for a session, `atDisplay` and `atSensor` the ones that have been received, and
  // `undelivered` the ones that the stopped hub has returned. `rearmed` tells whether the last step has
  // moved the deadline of the display. `told` counts every message, and `restless` notes a broken promise.
  type Contract = {
    device: Phase,
    hub: Phase,
    inDevice: int,
    inHub: int,
    atDisplay: int,
    atSensor: int,
    undelivered: int,
    rearmed: bool,
    told: int,
    restless: bool,
  }

  // fraktor-added: a display that has not connected, and a hub that has registered it.
  pure val initial: Contract = {
    device: Disconnected,
    hub: Disconnected,
    inDevice: 0,
    inHub: 0,
    atDisplay: 0,
    atSensor: 0,
    undelivered: 0,
    rearmed: false,
    told: 0,
    restless: false,
  }

  // fraktor-added: the display is in `phase` after a step.
  pure def enters(c: Contract, phase: Phase, rearmed: bool): Contract = {
    ...c,
    device: phase,
    rearmed: rearmed,
    restless: c.restless or (rearmed and c.device == Reconnecting and phase == Reconnecting),
  }

  // fraktor-added: the display is left as it is.
  pure def rests(c: Contract): Contract = { ...c, rearmed: false }

  // fraktor-added: `onTheWay` counts the messages that a user does not see yet.
  pure def contractHolds(c: Contract, onTheWay: int): bool = and {
    c.told == c.inDevice + c.inHub + c.atDisplay + c.atSensor + c.undelivered + onTheWay,
    not(c.restless),
  }
}
