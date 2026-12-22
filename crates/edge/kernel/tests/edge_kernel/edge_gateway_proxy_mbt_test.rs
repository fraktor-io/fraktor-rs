// SPDX-License-Identifier: Apache-2.0

//! Replays `specs/edge_gateway_proxy.qnt` on `EdgeGatewayProxy` talking to `EdgeClientBridge`.

use fraktor_edge_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeClientBridge, EdgeGatewayProxy,
};
use fraktor_edge_port::{frame::EdgeFrameKind, EdgeLinkError, EdgeLinkPort};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  model_value::{check, integer_pick, message_number, policy_pick, repetition_outcome, state_name},
  replay::{agreed_actions, first_divergence, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS},
  test_link::{exchange, TestLink},
  test_time::{TestClock, TestTimer},
};

const SPEC: &str = "specs/edge_gateway_proxy.qnt";

/// Fields of the spec's state that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  state: String,
  credits: i64,
  queued: i64,
  received: i64,
  last_received: i64,
  last_target: i64,
  dropped: i64,
  dead_lettered: i64,
  last_outcome: String,
}

struct ProxyDriver {
  policy: EdgeOfflinePolicy,
  client: EdgeClientBridge,
  client_link: TestLink,
  gateway: EdgeGatewayProxy,
  gateway_link: TestLink,
  clock: TestClock,
  timer: TestTimer,
  told: u32,
  received: u64,
  last_received: u32,
  last_target: u32,
  dropped: u64,
  dead_lettered: u64,
  last_outcome: &'static str,
}

impl ProxyDriver {
  fn new(policy: EdgeOfflinePolicy) -> Self {
    let (client_link, gateway_link) = TestLink::pair();
    Self {
      policy,
      client: EdgeClientBridge::new(EdgeProfile::constrained(), policy),
      client_link,
      gateway: EdgeGatewayProxy::new(EdgeProfile::constrained(), policy),
      gateway_link,
      clock: TestClock::default(),
      timer: TestTimer::default(),
      told: 0,
      received: 0,
      last_received: 0,
      last_target: 0,
      dropped: 0,
      dead_lettered: 0,
      last_outcome: "ok",
    }
  }

  /// Lets both ends handle the frames in flight, and checks what the edge device receives.
  fn deliver(&mut self) -> Result {
    exchange(&mut self.client, &mut self.client_link, &mut self.gateway, &mut self.gateway_link)?;
    for message in self.client.drain_received() {
      let number = message_number(&message)?;
      check(number > self.last_received, "messages arrive once and in order")?;
      self.received += 1;
      self.last_received = number;
      self.last_target = message.target().value();
    }
    Ok(())
  }

  /// Opens a new link on which the client has sent its handshake.
  fn dial(&mut self) -> Result {
    if self.client.state() == EdgeSessionState::Reconnecting {
      self.clock.0 = self.timer.0;
      self.client.on_deadline(&self.clock, &mut self.timer, &mut self.client_link)?;
    } else {
      self.client.connect(&self.clock, &mut self.timer)?;
    }
    (self.client_link, self.gateway_link) = TestLink::pair();
    self.client.on_link_opened(&mut self.client_link)?;
    Ok(())
  }

  fn tell(&mut self, target: u16) -> Result<&'static str> {
    self.told += 1;
    let message = EdgeMessage::new(EdgeActorId::new(u32::from(target)), self.told.to_be_bytes().to_vec());
    let label = match self.gateway.tell(&message, &mut self.gateway_link) {
      | Ok(EdgeTellOutcome::Sent) => "ok",
      | Ok(EdgeTellOutcome::Queued) => "queued",
      | Ok(EdgeTellOutcome::QueuedAfterEviction(_) | EdgeTellOutcome::Dropped) => {
        self.dropped += 1;
        "dropped"
      },
      | Err(error) => return Err(error.into()),
    };
    Ok(label)
  }

  fn close_link(&mut self) -> Result {
    self.gateway.on_peer_disconnected()?;
    self.client.on_link_closed(&self.clock, &mut self.timer)?;
    (self.client_link, self.gateway_link) = TestLink::pair();
    self.last_outcome = "closed";
    Ok(())
  }
}

impl Driver for ProxyDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    self.last_outcome = "ok";
    match step.action_taken.as_str() {
      | init if init.starts_with("init") => *self = Self::new(policy_pick(step)?),
      | "attach" => {
        self.dial()?;
        self.deliver()?;
        self.last_outcome = "attached";
      },
      | "attachRebooted" => {
        self.client = EdgeClientBridge::new(EdgeProfile::constrained(), self.policy);
        self.dial()?;
        self.deliver()?;
        self.last_outcome = "rebooted";
      },
      | "rejectEdge" => {
        self.dial()?;
        self.gateway_link.try_recv_frame()?;
        self.gateway.reject_handshake(&mut self.gateway_link)?;
        self.client.poll_link(&mut self.client_link)?;
        check(self.client.state() == EdgeSessionState::Disconnected, "a rejected device disconnects")?;
        self.last_outcome = "rejected";
      },
      | "tellSome" => {
        for _ in 0..integer_pick(step, "n")? {
          self.last_outcome = self.tell(integer_pick(step, "target")?)?;
          self.deliver()?;
        }
      },
      | "loseInFlight" => {
        let outcome = self.tell(1)?;
        check(outcome == "ok", "a session with credit sends")?;
        self.close_link()?;
      },
      | "grantSome" => {
        self.client.grant_credits(integer_pick(step, "n")?, &mut self.client_link)?;
        self.deliver()?;
      },
      | "redeliverHandshake" => {
        let frame = self.gateway_link.last_received(EdgeFrameKind::Handshake).ok_or(EdgeLinkError::Closed)?;
        self.last_outcome = repetition_outcome(self.gateway.on_inbound(&frame, &mut self.gateway_link));
        self.deliver()?;
      },
      | "redeliverData" => {
        let frame = self.client_link.last_received(EdgeFrameKind::Data).ok_or(EdgeLinkError::Closed)?;
        self.last_outcome = repetition_outcome(self.client.on_inbound(&frame, &mut self.client_link));
        self.deliver()?;
      },
      | "detach" => self.close_link()?,
      | "stopProxy" => {
        self.dead_lettered += u64::try_from(self.gateway.drain_queued().len())?;
        self.last_outcome = "stopped";
      },
      | other => return check(false, &format!("the driver does not know the action `{other}`")),
    }
    check(
      self.gateway.credits().available() == self.client.inbound_window().available(),
      "both ends count the same credits",
    )
  }
}

impl State<ProxyDriver> for Observed {
  fn from_driver(driver: &ProxyDriver) -> Result<Self> {
    Ok(Self {
      state: state_name(driver.gateway.state()),
      credits: i64::from(driver.gateway.credits().available()),
      queued: i64::try_from(driver.gateway.queued_messages())?,
      received: i64::try_from(driver.received)?,
      last_received: i64::from(driver.last_received),
      last_target: i64::from(driver.last_target),
      dropped: i64::try_from(driver.dropped)?,
      dead_lettered: i64::try_from(driver.dead_lettered)?,
      last_outcome: driver.last_outcome.to_owned(),
    })
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::new(ProxyDriver::new(EdgeOfflinePolicy::DropNewest), &log);
  let config = Config {
    test_name: format!("edge_gateway_proxy {init}"),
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
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_gateway_proxy_matches_quint_spec() {
  let (outcome, log) = replay("init");
  let actions = agreed_actions(outcome, log);
  let expected = [
    "attach",
    "attachRebooted",
    "detach",
    "grantSome",
    "init",
    "loseInFlight",
    "redeliverData",
    "redeliverHandshake",
    "rejectEdge",
    "stopProxy",
    "tellSome",
  ];
  assert_eq!(actions, expected.map(str::to_owned).into());
}

struct ExpectedDivergence {
  actions: &'static [&'static str],
  required_fields: &'static [&'static str],
  optional_fields: &'static [&'static str],
}

impl ExpectedDivergence {
  const fn exact(actions: &'static [&'static str], required_fields: &'static [&'static str]) -> Self {
    Self { actions, required_fields, optional_fields: &[] }
  }

  fn assert_matches(&self, mutant: &str, found: &Divergence) {
    assert!(
      self.actions.contains(&found.action.as_str()),
      "`{mutant}` diverged on unexpected action `{}` (expected one of {:?})",
      found.action,
      self.actions
    );
    for field in self.required_fields {
      assert!(
        found.fields.iter().any(|actual| actual == field),
        "`{mutant}` at `{}` missed required field `{field}` (got {:?})",
        found.action,
        found.fields
      );
    }
    for field in &found.fields {
      assert!(
        self.required_fields.contains(&field.as_str()) || self.optional_fields.contains(&field.as_str()),
        "`{mutant}` at `{}` diverged on unexpected field `{field}` (required {:?}, optional {:?})",
        found.action,
        self.required_fields,
        self.optional_fields
      );
    }
  }
}

/// Every walk below breaks one rule of the protocol, and the replay must stop at the action and on
/// the fields that the rule is about.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_gateway_proxy_rejects_each_mutant() {
  let expected = [
    (
      "initSendsWithoutCredit",
      ExpectedDivergence {
        actions: &["tellSome"],
        required_fields: &["credits", "lastReceived", "received"],
        optional_fields: &["dropped", "lastOutcome", "lastTarget", "queued"],
      },
    ),
    ("initForgetsItsQueueOnReject", ExpectedDivergence::exact(&["rejectEdge"], &["queued"])),
    ("initDeliversToTheWrongActor", ExpectedDivergence::exact(&["attach", "attachRebooted"], &["lastTarget"])),
    ("initGrantsAgainOnARepeatedHandshake", ExpectedDivergence::exact(&["redeliverHandshake"], &["credits"])),
    ("initLosesDeadLetters", ExpectedDivergence::exact(&["stopProxy"], &["deadLettered"])),
    ("initKeepsCreditsOnDetach", ExpectedDivergence::exact(&["detach"], &["credits"])),
    ("initReportsALostMessageAsDropped", ExpectedDivergence::exact(&["loseInFlight"], &["dropped"])),
    ("initQueuesPastCapacity", ExpectedDivergence::exact(&["tellSome"], &["dropped", "lastOutcome", "queued"])),
    ("initDropsWithoutCredit", ExpectedDivergence::exact(&["tellSome"], &["dropped", "lastOutcome", "queued"])),
    (
      "initLeavesTheQueueOnGrant",
      ExpectedDivergence {
        actions: &["grantSome"],
        required_fields: &["credits", "lastReceived", "queued", "received"],
        optional_fields: &["lastTarget"],
      },
    ),
    ("initKeepsTheFlushedQueue", ExpectedDivergence::exact(&["attach", "attachRebooted"], &["queued"])),
  ];
  for (mutant, rule) in expected {
    let (outcome, log) = replay(mutant);
    let found = first_divergence(mutant, outcome, log);
    rule.assert_matches(mutant, &found);
  }
}
