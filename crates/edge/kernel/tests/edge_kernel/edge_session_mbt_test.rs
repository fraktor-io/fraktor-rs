// SPDX-License-Identifier: Apache-2.0

//! Replays `specs/interface/edge_session_contract.qnt` on `EdgeClientBridge` talking to `EdgeGatewayProxy`.

use std::path::Path;

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeClientBridge, EdgeGatewayProxy,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_port::{frame::EdgeFrameKind, EdgeLinkError, EdgeLinkPort};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  model_value::{check, integer_pick, message_number, policy_pick, repetition_outcome, state_name},
  replay::{agreed_actions, assert_every_divergence, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS},
  test_link::{exchange, TestLink},
  test_time::{TestClock, TestTimer},
};

const SPEC: &str = "specs/interface/edge_session_contract.qnt";
const TARGET: EdgeActorId = EdgeActorId::new(7);

/// Fields of the spec's state that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  state: String,
  credits: i64,
  queued: i64,
  delivered: i64,
  last_delivered: i64,
  dropped: i64,
  refused: i64,
  undelivered: i64,
  pongs: i64,
  armed_ms: i64,
  last_outcome: String,
}

struct SessionDriver {
  client: EdgeClientBridge,
  client_link: TestLink,
  gateway: EdgeGatewayProxy,
  gateway_link: TestLink,
  clock: TestClock,
  timer: TestTimer,
  told: u32,
  delivered: u64,
  seen_delivered: u32,
  last_delivered: u32,
  partial_flush: bool,
  dropped: u64,
  refused: u64,
  undelivered: u64,
  armed_ms: u64,
  last_outcome: &'static str,
}

impl SessionDriver {
  fn new(policy: EdgeOfflinePolicy) -> Self {
    let (client_link, gateway_link) = TestLink::pair();
    Self {
      client: EdgeClientBridge::new(EdgeProfile::constrained(), policy),
      client_link,
      gateway: EdgeGatewayProxy::new(EdgeProfile::constrained(), policy),
      gateway_link,
      clock: TestClock::default(),
      timer: TestTimer::default(),
      told: 0,
      delivered: 0,
      seen_delivered: 0,
      last_delivered: 0,
      partial_flush: false,
      dropped: 0,
      refused: 0,
      undelivered: 0,
      armed_ms: 0,
      last_outcome: "ok",
    }
  }

  /// Lets both ends handle the frames in flight without draining gateway deliveries.
  fn deliver(&mut self) -> Result {
    let queued_before = self.client.queued_messages();
    exchange(&mut self.client, &mut self.client_link, &mut self.gateway, &mut self.gateway_link)?;
    let queued_after = self.client.queued_messages();
    if queued_after < queued_before {
      self.partial_flush = queued_after > 0;
    }
    Ok(())
  }

  /// Drains buffered messages from the gateway and checks target and ordering.
  fn drain_delivered(&mut self) -> Result {
    for message in self.gateway.drain_delivered() {
      let number = message_number(&message)?;
      check(message.target() == TARGET, "a message reached the wrong actor")?;
      check(number > self.seen_delivered, "messages arrive once and in order")?;
      self.delivered += 1;
      self.seen_delivered = number;
    }
    if !self.partial_flush && self.seen_delivered > self.last_delivered {
      self.last_delivered = self.seen_delivered;
    }
    self.partial_flush = false;
    self.last_outcome = "drained";
    Ok(())
  }

  fn tell(&mut self) -> Result<&'static str> {
    self.told += 1;
    let message = EdgeMessage::new(TARGET, self.told.to_be_bytes().to_vec());
    let label = match self.client.tell(&message, &mut self.client_link) {
      | Ok(EdgeTellOutcome::Sent) => "ok",
      | Ok(EdgeTellOutcome::Queued) => "queued",
      | Ok(EdgeTellOutcome::QueuedAfterEviction(_) | EdgeTellOutcome::Dropped) => {
        self.dropped += 1;
        "dropped"
      },
      | Err(EdgeLinkError::Backpressure) => {
        self.refused += 1;
        "backpressure"
      },
      | Err(error) => return Err(error.into()),
    };
    Ok(label)
  }

  fn close_link(&mut self) -> Result {
    self.client.on_link_closed(&self.clock, &mut self.timer)?;
    if self.gateway.state() == EdgeSessionState::Active {
      self.gateway.on_peer_disconnected()?;
    }
    (self.client_link, self.gateway_link) = TestLink::pair();
    self.last_outcome = "closed";
    Ok(())
  }

  fn fire_deadline(&mut self, at: u64) -> Result {
    let attempt_expires =
      matches!(self.client.state(), EdgeSessionState::Connecting | EdgeSessionState::Handshaking) && at >= self.timer.0;
    self.clock.0 = self.clock.0.max(at);
    let state = self.client.on_deadline(&self.clock, &mut self.timer, &mut self.client_link)?;
    check(state == self.client.state(), "on_deadline returns the state it leaves")?;
    check(self.client_link.closed == attempt_expires, "only an expired attempt closes the link")?;
    if attempt_expires {
      (self.client_link, self.gateway_link) = TestLink::pair();
    }
    Ok(())
  }

  fn take(&mut self, step: &dyn StepView) -> Result {
    self.last_outcome = "ok";
    match step.action_taken() {
      | init if init.starts_with("init") => *self = Self::new(policy_pick(step)?),
      | "connect" => self.client.connect(&self.clock, &mut self.timer)?,
      | "openLink" => {
        (self.client_link, self.gateway_link) = TestLink::pair();
        self.client.on_link_opened(&mut self.client_link)?;
      },
      | "handshakeAccept" => self.deliver()?,
      | "handshakeReject" => {
        self.gateway_link.try_recv_frame()?;
        self.gateway.reject_handshake(&mut self.gateway_link)?;
        self.client.poll_link(&mut self.client_link)?;
        self.last_outcome = "rejected";
      },
      | "ping" => {
        self.client.send_ping(vec![1, 2, 3], &mut self.client_link)?;
        self.deliver()?;
      },
      | "tellSome" => {
        for _ in 0..integer_pick(step, "n")? {
          self.last_outcome = self.tell()?;
          if self.client.state() == EdgeSessionState::Active {
            self.deliver()?;
          }
        }
      },
      | "drainDelivered" => self.drain_delivered()?,
      | "loseInFlight" => {
        let outcome = self.tell()?;
        check(outcome == "ok", "a session with credit sends")?;
        self.close_link()?;
      },
      | "grantSome" => {
        self.gateway.grant_credits(integer_pick(step, "n")?, &mut self.gateway_link)?;
        self.deliver()?;
      },
      | "redeliverData" => {
        let frame = self.gateway_link.last_received(EdgeFrameKind::Data).ok_or(EdgeLinkError::Closed)?;
        self.last_outcome = repetition_outcome(self.gateway.on_inbound(&frame, &mut self.gateway_link));
        self.deliver()?;
      },
      | "closeLink" => self.close_link()?,
      | "deadlineElapsed" => {
        self.fire_deadline(self.timer.0)?;
        self.last_outcome = "deadline";
      },
      | "earlyDeadline" => {
        self.fire_deadline(self.timer.0 - 1)?;
        self.last_outcome = "early";
      },
      | "stopBridge" => {
        self.undelivered += u64::try_from(self.client.drain_queued().len())?;
        self.last_outcome = "stopped";
      },
      | other => return check(false, &format!("the driver does not know the action `{other}`")),
    }
    Ok(())
  }
}

impl ReplayDriver for SessionDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let armed = self.timer.0;
    self.take(step)?;
    if self.timer.0 != armed {
      self.armed_ms = self.timer.0 - self.clock.0;
    }
    check(
      self.client.credits().available() == self.gateway.inbound_window().available(),
      "both ends count the same credits",
    )
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Observed {
      state: state_name(self.client.state()),
      credits: i64::from(self.client.credits().available()),
      queued: i64::try_from(self.client.queued_messages())?,
      delivered: i64::try_from(self.delivered)?,
      last_delivered: i64::from(self.last_delivered),
      dropped: i64::try_from(self.dropped)?,
      refused: i64::try_from(self.refused)?,
      undelivered: i64::try_from(self.undelivered)?,
      pongs: i64::from(self.client.pong_count()),
      armed_ms: i64::try_from(self.armed_ms)?,
      last_outcome: self.last_outcome.to_owned(),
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

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(SessionDriver::new(EdgeOfflinePolicy::DropNewest), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_session_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_session {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_string()),
          step: None,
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
fn edge_session_matches_quint_spec() {
  let (outcome, log) = replay("init");
  let actions = agreed_actions(outcome, log);
  let expected = [
    "closeLink",
    "connect",
    "deadlineElapsed",
    "drainDelivered",
    "earlyDeadline",
    "grantSome",
    "handshakeAccept",
    "handshakeReject",
    "init",
    "loseInFlight",
    "openLink",
    "ping",
    "redeliverData",
    "stopBridge",
    "tellSome",
  ];
  assert_eq!(actions, expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the protocol. Each walk that disagrees must first do so in
/// one of the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_session_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  // A window of another size leaves other credit. If messages wait, it lets another number of them
  // through, with or without credit to spare.
  const OTHER_GRANT: &[Way] =
    &[("grantSome", &["credits"]), ("grantSome", &["queued"]), ("grantSome", &["credits", "queued"])];
  const OTHER_WINDOW: &[Way] =
    &[("handshakeAccept", &["credits"]), ("handshakeAccept", &["queued"]), ("handshakeAccept", &["credits", "queued"])];

  let expected: [(&str, &[Way]); 11] = [
    // Only the model keeps its credit.
    ("initKeepsCreditsOnClose", &[("closeLink", &["credits"])]),
    // The model grants more than the gateway.
    ("initGrantsPastCapacity", OTHER_GRANT),
    ("initGrantsPastBufferRoom", OTHER_GRANT),
    // The model opens with a larger window than the gateway.
    ("initIgnoresBufferedOnReconnect", OTHER_WINDOW),
    // The model sends the messages that the bridge refuses.
    ("initSendsWithoutCredit", &[("tellSome", &["credits", "lastOutcome", "refused"])]),
    // The model queues the messages that the bridge drops.
    ("initQueuesPastCapacity", &[("tellSome", &["dropped", "lastOutcome", "queued"])]),
    // The queue has kept another message as its newest one, which shows when it has arrived.
    ("initEvictsTheNewMessage", &[("drainDelivered", &["lastDelivered"])]),
    // Only the bridge removes the messages that it has sent.
    ("initKeepsTheFlushedQueue", &[("handshakeAccept", &["queued"])]),
    // The model buffers a message twice. That shows when it is drained, or before that in the smaller
    // window that the buffer leaves: less credit, more messages that wait, or both.
    (
      "initDeliversADuplicate",
      &[
        ("drainDelivered", &["delivered"]),
        ("grantSome", &["credits"]),
        ("grantSome", &["queued"]),
        ("grantSome", &["credits", "queued"]),
        ("handshakeAccept", &["credits"]),
        ("handshakeAccept", &["queued"]),
        ("handshakeAccept", &["credits", "queued"]),
      ],
    ),
    // Only the bridge returns the messages that it never sent.
    ("initForgetsUndeliveredMessages", &[("stopBridge", &["undelivered"])]),
    // The delay of the model grows past the limit, which shows when it is next armed. A session that
    // was active starts again from the shortest delay, so `loseInFlight` cannot show it.
    ("initNeverCapsTheBackoff", &[("closeLink", &["armedMs"]), ("deadlineElapsed", &["armedMs"])]),
  ];
  for (mutant, ways) in expected {
    let (outcome, log) = replay(mutant);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  }
}
