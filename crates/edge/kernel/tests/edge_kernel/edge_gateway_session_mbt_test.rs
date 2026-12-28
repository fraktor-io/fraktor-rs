// SPDX-License-Identifier: Apache-2.0

//! Replays `specs/interface/edge_gateway_session_contract.qnt` on `EdgeGatewaySession` over a link with bounded slots.

use std::{io, path::Path};

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewaySession,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  model_value::{integer_pick, policy_pick, state_name},
  replay::{
    agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS,
  },
  slot_link::{SlotLink, SlotTransport},
};

const SPEC: &str = "specs/interface/edge_gateway_session_contract.qnt";

/// Fields of the spec's state that the session and the device show.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  state: String,
  connected: bool,
  finishing: bool,
  credits: i64,
  queued: i64,
  received: i64,
  last_received: i64,
  pongs: i64,
  delivered: i64,
  replaced: i64,
  dropped: i64,
  dead_lettered: i64,
}

struct SessionDriver {
  session: EdgeGatewaySession<SlotLink>,
  transport: Option<SlotTransport>,
  /// Transport of the link that the current one has replaced.
  old: Option<SlotTransport>,
  /// Transport that still writes, although the device has ended its sending side.
  finishing: Option<SlotTransport>,
  replaced: i64,
  told: u32,
  received: i64,
  last_received: u32,
  pongs: i64,
  delivered: usize,
  dropped: i64,
  dead_lettered: usize,
}

/// Number of the handshake, which the session has accepted before any other frame.
const ACCEPTED: u32 = 1;
const MESSAGE: [u8; 5] = [0, 0, 0, 1, 7];

impl SessionDriver {
  fn new(policy: EdgeOfflinePolicy) -> Self {
    Self {
      session: EdgeGatewaySession::new(EdgeProfile::constrained(), policy),
      transport: None,
      old: None,
      finishing: None,
      replaced: 0,
      told: 0,
      received: 0,
      last_received: 0,
      pongs: 0,
      delivered: 0,
      dropped: 0,
      dead_lettered: 0,
    }
  }

  fn open(&mut self, kind: EdgeFrameKind, payload: &[u8]) {
    let (mut transport, link) = SlotTransport::open();
    transport.send(kind, payload);
    self.delivered += self.session.open(link).len();
    if transport.is_closed() {
      return;
    }
    if let Some(finishing) = self.finishing.take() {
      self.replaced += i64::from(finishing.is_closed());
    }
    if let Some(old) = self.transport.replace(transport) {
      self.replaced += i64::from(old.is_closed());
      self.old = Some(old);
    }
  }

  fn greet(&mut self, step: &dyn StepView) -> Result {
    let [high, low] = integer_pick(step, "credit")?.to_be_bytes();
    self.open(EdgeFrameKind::Handshake, &[0, 8, high, low]);
    Ok(())
  }

  /// Returns the transport that writes frames.
  fn writer(&mut self) -> Result<&mut SlotTransport> {
    let writer = self.transport.as_mut().or(self.finishing.as_mut());
    Ok(writer.ok_or_else(|| io::Error::other("no transport writes"))?)
  }

  fn transport(&mut self) -> Result<&mut SlotTransport> {
    Ok(self.transport.as_mut().ok_or_else(|| io::Error::other("no transport runs"))?)
  }

  /// Handles one wake-up. The transport ends when the session has given the link up.
  fn exchange(&mut self) {
    self.delivered += self.session.exchange().len();
    if !self.session.is_connected() {
      self.transport = None;
    }
  }

  fn tell(&mut self) -> Result {
    self.told += 1;
    let message = EdgeMessage::new(EdgeActorId::new(1), self.told.to_be_bytes().to_vec());
    match self.session.tell(&message)? {
      | EdgeTellOutcome::Sent | EdgeTellOutcome::Queued => {},
      | EdgeTellOutcome::QueuedAfterEviction(_) | EdgeTellOutcome::Dropped => self.dropped += 1,
    }
    Ok(())
  }

  /// Takes frames as a transport does, and lets the device receive them.
  fn write(&mut self, most: usize) -> Result {
    for _ in 0..most {
      let Some(frame) = self.writer()?.take() else { break };
      match (frame.kind(), frame.payload()) {
        | (EdgeFrameKind::Data, [_, _, _, _, number @ ..]) => {
          self.received += 1;
          self.last_received = u32::from_be_bytes(number.try_into()?);
        },
        | (EdgeFrameKind::Pong, _) => self.pongs += 1,
        | _ => {},
      }
    }
    if self.writer()?.is_idle() {
      self.finishing = None;
      self.exchange();
    }
    Ok(())
  }
}

impl ReplayDriver for SessionDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | init if init.starts_with("init") => {
        *self = Self::new(policy_pick(step)?);
        return Ok(());
      },
      | "connect" => {
        self.greet(step)?;
        return Ok(());
      },
      | "connectAgain" => {
        if let Some(old) = &mut self.transport {
          old.end_turn_after(1);
          for _ in 0..integer_pick(step, "left")? {
            old.send(EdgeFrameKind::Data, &MESSAGE);
          }
        }
        self.greet(step)?;
        return Ok(());
      },
      | "oldLinkEnds" => self.old.take().ok_or_else(|| io::Error::other("no link was replaced"))?.die(),
      | "openWithoutHandshake" => {
        self.open(EdgeFrameKind::Data, &MESSAGE);
        return Ok(());
      },
      | "leaveAtOnce" => {
        let (mut transport, link) = SlotTransport::open();
        transport.send(EdgeFrameKind::Handshake, &[0, 8, 0, 8]);
        if integer_pick(step, "left")? == 1 {
          transport.send(EdgeFrameKind::Data, &MESSAGE);
        }
        transport.end_side();
        self.delivered += self.session.open(link).len();
      },
      | "tellSome" => return (0..integer_pick(step, "n")?).try_for_each(|_| self.tell()),
      | "tellOnAFailedLink" => {
        self.transport()?.fail();
        self.tell()?;
        self.transport.take_if(|_| !self.session.is_connected());
        return Ok(());
      },
      | "writeOne" => return self.write(1),
      | "writeAll" => return self.write(usize::MAX),
      | "linkDies" => {
        if integer_pick(step, "left")? == 1 {
          self.transport()?.send(EdgeFrameKind::Data, &MESSAGE);
        }
        if let Some(transport) = self.transport.take() {
          transport.die();
        }
        return Ok(());
      },
      | "deviceEndsItsSide" => {
        if integer_pick(step, "left")? == 1 {
          self.transport()?.send(EdgeFrameKind::Data, &MESSAGE);
        }
        self.transport()?.end_side();
        self.finishing = self.transport.take();
        self.exchange();
        return Ok(());
      },
      | "closeLink" => {
        self.exchange();
        return Ok(());
      },
      | "stop" => {
        self.dead_lettered += self.session.stop().len();
        self.finishing.take_if(|transport| transport.is_closed());
        self.transport = None;
        return Ok(());
      },
      | "pingSome" => {
        for _ in 0..integer_pick(step, "n")? {
          self.transport()?.send(EdgeFrameKind::Ping, &[]);
        }
      },
      | "deviceTell" => self.transport()?.send(EdgeFrameKind::Data, &MESSAGE),
      | "grantSome" => {
        let credits = integer_pick(step, "n")?.to_be_bytes();
        self.transport()?.send(EdgeFrameKind::CreditGrant, &credits);
      },
      | "repeatFrame" => self.transport()?.send_as(ACCEPTED, EdgeFrameKind::Data, &MESSAGE),
      | "breakUnexpected" => self.transport()?.send(EdgeFrameKind::HandshakeAck, &[0, 8, 0, 8]),
      | "breakOversized" => self.transport()?.send(EdgeFrameKind::Data, &[0; 2049]),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.exchange();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let session = &self.session;
    Ok(Observed {
      state: state_name(session.state()),
      connected: self.transport.is_some(),
      finishing: self.finishing.is_some(),
      credits: session.credits().available().into(),
      queued: session.queued_messages().try_into()?,
      received: self.received,
      last_received: self.last_received.into(),
      pongs: self.pongs,
      delivered: self.delivered.try_into()?,
      replaced: self.replaced,
      dropped: self.dropped,
      dead_lettered: self.dead_lettered.try_into()?,
    })
  }
}

impl Driver for SessionDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SessionDriver> for Observed {
  fn from_driver(driver: &SessionDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec and go on with `step`, by default
/// with every action, using `FRAKTOR_MBT_MODE`.
fn replay(init: &str, step: Option<&str>) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(SessionDriver::new(EdgeOfflinePolicy::DropNewest), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = match step {
        | Some(step_name) => format!("edge_gateway_session_contract/{init}_{step_name}"),
        | None => format!("edge_gateway_session_contract/{init}"),
      };
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_gateway_session {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_string()),
          step: step.map(str::to_owned),
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_gateway_session_matches_quint_spec() {
  let (outcome, log) = replay("init", None);
  let expected = [
    "breakOversized",
    "breakUnexpected",
    "closeLink",
    "connect",
    "connectAgain",
    "deviceEndsItsSide",
    "deviceTell",
    "grantSome",
    "init",
    "leaveAtOnce",
    "linkDies",
    "oldLinkEnds",
    "openWithoutHandshake",
    "pingSome",
    "repeatFrame",
    "stop",
    "tellOnAFailedLink",
    "tellSome",
    "writeAll",
    "writeOne",
  ];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());

  let (outcome, log) = replay("init", Some("queueStep"));
  let expected = ["connect", "grantSome", "init", "tellSome", "writeAll", "writeOne"];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the session. Each walk that disagrees must first do so in one
/// of the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_gateway_session_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  // Both lose as many messages, but not the same ones. The next numbers to arrive show it.
  const OTHER_MESSAGES: [Way; 2] = [("writeAll", &["lastReceived"]), ("writeOne", &["lastReceived"])];

  let expected: [(&str, &[Way]); 24] = [
    // Control frames take the slots of the model, so it sends fewer of the messages that have credit.
    (
      "initSharesSlots",
      &[
        ("connect", &["credits", "queued"]),
        ("connectAgain", &["credits", "queued"]),
        ("tellSome", &["credits", "queued"]),
        ("grantSome", &["credits", "queued"]),
        // The same, when the transport has just freed a slot.
        ("deviceTell", &["credits", "queued"]),
        ("pingSome", &["credits", "queued"]),
        ("repeatFrame", &["credits", "queued"]),
        ("breakOversized", &["queued"]),
        ("breakUnexpected", &["queued"]),
      ],
    ),
    // The model sends messages that have credit but no slot.
    ("initSendsWithoutSlot", &[("tellSome", &["credits", "queued"]), ("grantSome", &["credits", "queued"])]),
    // The model drops the messages that the session queues, or that push others out of a full queue.
    ("initDropsWithoutSlot", &[("tellSome", &["dropped", "queued"]), OTHER_MESSAGES[0], OTHER_MESSAGES[1]]),
    ("initDropsWithoutCredit", &[("tellSome", &["dropped", "queued"]), OTHER_MESSAGES[0], OTHER_MESSAGES[1]]),
    // The model queues the messages that the session drops.
    ("initQueuesPastCapacity", &[("tellSome", &["dropped", "queued"]), ("tellOnAFailedLink", &["dropped", "queued"])]),
    // The model ends the connection for a pong without a slot. It loses the credit too, if any is left.
    (
      "initEndsOnAFullQueue",
      &[("pingSome", &["connected", "state"]), ("pingSome", &["connected", "credits", "state"])],
    ),
    // The same for a frame that arrives twice.
    (
      "initEndsOnARepeatedFrame",
      &[("repeatFrame", &["connected", "state"]), ("repeatFrame", &["connected", "credits", "state"])],
    ),
    // Only the session ends the connection. It loses the credit too, if any is left.
    (
      "initSurvivesABrokenProtocol",
      &[
        ("openWithoutHandshake", &["connected"]),
        ("breakOversized", &["connected", "state"]),
        ("breakOversized", &["connected", "credits", "state"]),
        ("breakUnexpected", &["connected", "state"]),
        ("breakUnexpected", &["connected", "credits", "state"]),
      ],
    ),
    // Only the session keeps the messages that wait, or returns them when it stops.
    (
      "initForgetsTheQueue",
      &[
        ("breakOversized", &["queued"]),
        ("breakUnexpected", &["queued"]),
        ("closeLink", &["queued"]),
        ("deviceEndsItsSide", &["queued"]),
        ("tellOnAFailedLink", &["queued"]),
        // The same, when the queue of the session was full.
        ("tellOnAFailedLink", &["dropped", "queued"]),
        ("stop", &["deadLettered"]),
        // The messages that wait go out over the new connection, as far as it has credit.
        ("connectAgain", &["credits"]),
        ("connectAgain", &["queued"]),
        ("connectAgain", &["credits", "queued"]),
      ],
    ),
    // Only the session handles the message that arrived before the end.
    (
      "initLosesUnreadFrames",
      &[
        ("closeLink", &["delivered"]),
        ("connectAgain", &["delivered"]),
        ("deviceEndsItsSide", &["delivered"]),
        ("leaveAtOnce", &["delivered"]),
      ],
    ),
    // Only the session hears a device whose connection has ended before its acknowledgement.
    (
      "initNeedsTheAcknowledgement",
      &[("leaveAtOnce", &["delivered"]), ("leaveAtOnce", &["state"]), ("leaveAtOnce", &["delivered", "state"])],
    ),
    // The model leaves messages behind that arrived beyond the turn of the host.
    ("initLeavesFramesBeyondTheTurn", &[("connectAgain", &["delivered"])]),
    // The model loses the frames that a finishing link still writes.
    ("initCutsOffTheRest", &[("deviceEndsItsSide", &["finishing"])]),
    ("initStopCutsOffTheRest", &[("stop", &["finishing"])]),
    // The model lets the finishing link go on beside the new one.
    ("initFinishesBesideTheNewLink", &[("connectAgain", &["replaced"])]),
    // The model sends its messages in another order.
    ("initPutsTheNewestFirst", &OTHER_MESSAGES),
    // Only the model keeps its credit.
    (
      "initKeepsCreditsOnClose",
      &[
        ("breakOversized", &["credits"]),
        ("breakUnexpected", &["credits"]),
        ("closeLink", &["credits"]),
        ("deviceEndsItsSide", &["credits"]),
        ("tellOnAFailedLink", &["credits"]),
        ("stop", &["credits"]),
      ],
    ),
    // The send queue has run empty, and only the session sends the messages that wait.
    ("initForgetsToWakeUp", &[("writeAll", &["credits", "queued"]), ("writeOne", &["credits", "queued"])]),
    // Only the session ends the connection and keeps the message, unless its queue is full.
    (
      "initKeepsAFailedLink",
      &[
        ("tellOnAFailedLink", &["connected", "credits", "dropped", "queued", "state"]),
        ("tellOnAFailedLink", &["connected", "credits", "state"]),
      ],
    ),
    // Only the session replaces the old connection, whatever else that changes.
    (
      "initWaitsForTheOldLink",
      &[
        ("connectAgain", &["replaced"]),
        ("connectAgain", &["credits", "replaced"]),
        ("connectAgain", &["delivered", "replaced"]),
        ("connectAgain", &["queued", "replaced"]),
        ("connectAgain", &["credits", "delivered", "replaced"]),
        ("connectAgain", &["credits", "queued", "replaced"]),
        ("connectAgain", &["delivered", "queued", "replaced"]),
        ("connectAgain", &["credits", "delivered", "queued", "replaced"]),
      ],
    ),
    // The model loses messages that wait with the old connection. The session sends them over the new one.
    (
      "initSendsOverTheOldLink",
      &[("connectAgain", &["credits"]), ("connectAgain", &["queued"]), ("connectAgain", &["credits", "queued"])],
    ),
    // Only the model adds the credit of the old connection to that of the new one.
    (
      "initAddsUpCredits",
      &[("connectAgain", &["credits"]), ("connectAgain", &["queued"]), ("connectAgain", &["credits", "queued"])],
    ),
    // Only the model lets the old connection end the new one. It loses the credit too, if any is left.
    (
      "initEndsWithTheOldLink",
      &[("oldLinkEnds", &["connected", "state"]), ("oldLinkEnds", &["connected", "credits", "state"])],
    ),
    // The same for a new connection that does not greet the session.
    (
      "initEndsForAStranger",
      &[
        ("openWithoutHandshake", &["connected", "state"]),
        ("openWithoutHandshake", &["connected", "credits", "state"]),
      ],
    ),
  ];
  for_each_mutant(&expected, |(mutant, ways)| {
    let step = (*mutant == "initForgetsToWakeUp").then_some("queueStep");
    let (outcome, log) = replay(mutant, step);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}
