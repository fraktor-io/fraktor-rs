// SPDX-License-Identifier: Apache-2.0

//! Edge gateway walking skeleton: two devices register with one hub, exchange messages through it,
//! survive a lost connection, and shut down.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Hosting the sans-IO `EdgeClientBridge` and `EdgeGatewaySession` over a custom `EdgeLinkPort`
//! - Forwarding messages between devices by `EdgeActorId` in a hub-and-spoke layout
//! - Keeping messages on both ends while a device is offline, and sending them in order after the
//!   reconnect delay, which a virtual `EdgeClockPort` passes without real waiting
//! - Reporting the messages that were never delivered when the hub stops
//!
//! Run:
//! `cargo run -p fraktor-examples --example edge_gateway_lifecycle`

use std::io::{self, Write};

use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage, EdgeTellOutcome};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_examples::{
  edge_gateway_lifecycle::{EdgeDevice, EdgeHub, VirtualClock},
  run_example,
};

const SENSOR: EdgeActorId = EdgeActorId::new(1);
const DISPLAY: EdgeActorId = EdgeActorId::new(2);
const UNREGISTERED: EdgeActorId = EdgeActorId::new(99);
const PROFILE: EdgeProfile = EdgeProfile::constrained();
const POLICY: EdgeOfflinePolicy = EdgeOfflinePolicy::DropOldest;

fn tell(from: &mut EdgeDevice, target: EdgeActorId, text: &str) -> io::Result<EdgeTellOutcome> {
  from.tell(&EdgeMessage::new(target, text.as_bytes().to_vec())).map_err(io::Error::other)
}

/// Sends `text` over an active session.
fn send(from: &mut EdgeDevice, target: EdgeActorId, text: &str) -> io::Result<()> {
  match tell(from, target, text)? {
    | EdgeTellOutcome::Sent => Ok(()),
    | outcome => Err(io::Error::other(format!("{text} was not sent: {outcome:?}"))),
  }
}

fn texts(messages: &[EdgeMessage]) -> Vec<String> {
  messages.iter().map(|message| String::from_utf8_lossy(message.payload()).into_owned()).collect()
}

fn hub_state(hub: &EdgeHub, id: EdgeActorId) -> io::Result<EdgeSessionState> {
  hub.state(id).ok_or_else(|| io::ErrorKind::NotFound.into())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut clock = VirtualClock::default();
  let mut hub = EdgeHub::default();
  let mut sensor = EdgeDevice::new(PROFILE, POLICY);
  let mut display = EdgeDevice::new(PROFILE, POLICY);

  for (name, id, device) in [("sensor", SENSOR, &mut sensor), ("display", DISPLAY, &mut display)] {
    hub.register(id, PROFILE, POLICY);
    hub.accept(id, device.connect(&clock)?)?;
    device.poll(&clock)?;
    writeln!(out, "[register] {name} id={} device={:?} hub={:?}", id.value(), device.state(), hub_state(&hub, id)?)?;
  }

  let told = tell(&mut sensor, DISPLAY, "reading-1")?;
  let forwarded = hub.forward()?;
  writeln!(out, "[forward] sensor={told:?} hub={forwarded:?} display={:?}", texts(&display.poll(&clock)?))?;
  let told = tell(&mut display, SENSOR, "ack-1")?;
  let forwarded = hub.forward()?;
  writeln!(out, "[reply] display={told:?} hub={forwarded:?} sensor={:?}", texts(&sensor.poll(&clock)?))?;

  display.lose_link(&clock)?;
  let told = tell(&mut display, SENSOR, "ack-2")?;
  for reading in ["reading-2", "reading-3"] {
    send(&mut sensor, DISPLAY, reading)?;
  }
  let forwarded = hub.forward()?;
  writeln!(out, "[offline] display={:?} hub={:?}", display.state(), hub_state(&hub, DISPLAY)?)?;
  writeln!(out, "[offline] display_tell={told:?} waiting_in_device={}", display.queued_messages())?;
  writeln!(out, "[offline] forward={forwarded:?} waiting_in_hub={}", hub.queued_messages(DISPLAY))?;

  let deadline = display.deadline_millis();
  let early = display.reconnect(&clock)?.is_some();
  clock.set(deadline);
  let link = display.reconnect(&clock)?.ok_or(io::ErrorKind::NotConnected)?;
  hub.accept(DISPLAY, link)?;
  let readings = texts(&display.poll(&clock)?);
  hub.forward()?;
  let acks = texts(&sensor.poll(&clock)?);
  writeln!(out, "[reconnect] dialed_before_delay={early} dialed_at={deadline}ms display={:?}", display.state())?;
  writeln!(out, "[reconnect] display={readings:?} sensor={acks:?} waiting_in_hub={}", hub.queued_messages(DISPLAY))?;

  send(&mut sensor, UNREGISTERED, "lost-1")?;
  hub.forward()?;
  display.lose_link(&clock)?;
  send(&mut sensor, DISPLAY, "reading-4")?;
  hub.forward()?;
  let undelivered = hub.stop();
  sensor.poll(&clock)?;
  writeln!(out, "[shutdown] undelivered={:?} sensor={:?}", texts(&undelivered), sensor.state())
}

fn main() -> io::Result<()> {
  run_example(run)
}
