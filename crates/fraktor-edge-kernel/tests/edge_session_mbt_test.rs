// SPDX-License-Identifier: Apache-2.0

//! Real-path MBT replay of `edge_session.qnt` against `EdgeClientBridge` and `EdgeGatewayProxy`.

use std::collections::{BTreeMap, VecDeque};

use fraktor_edge_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeClientBridge, EdgeGatewayProxy,
};
use fraktor_edge_port::{frame::EdgeFrame, EdgeClockPort, EdgeLinkError, EdgeLinkPort, EdgeTimerPort};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  #[serde(flatten)]
  output: Output,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  state: String,
  credits: i64,
  delivered: i64,
  pongs: i64,
  last_outcome: String,
}

#[derive(Default)]
struct InMemoryLink {
  outbound: VecDeque<EdgeFrame>,
}

impl InMemoryLink {
  fn pop(&mut self) -> Option<EdgeFrame> {
    self.outbound.pop_front()
  }
}

impl EdgeLinkPort for InMemoryLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.outbound.push_back(frame.clone());
    Ok(())
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    Ok(None)
  }

  fn close(&mut self) {
    self.outbound.clear();
  }

  fn queued_outbound_frames(&self) -> usize {
    self.outbound.len()
  }
}

#[derive(Default)]
struct TestClock {
  now: u64,
}

impl EdgeClockPort for TestClock {
  fn now_millis(&self) -> u64 {
    self.now
  }
}

#[derive(Default)]
struct TestTimer {
  deadline: u64,
}

impl EdgeTimerPort for TestTimer {
  fn arm(&mut self, deadline_millis: u64) {
    self.deadline = deadline_millis;
  }
}

struct SessionHarness {
  client: EdgeClientBridge,
  gateway: EdgeGatewayProxy,
  c2g: InMemoryLink,
  g2c: InMemoryLink,
  clock: TestClock,
  timer: TestTimer,
  delivered_count: usize,
  last_outcome: &'static str,
}

impl SessionHarness {
  fn new() -> Self {
    let profile = EdgeProfile::constrained();
    Self {
      client: EdgeClientBridge::new(profile, EdgeOfflinePolicy::DropNewest),
      gateway: EdgeGatewayProxy::new(profile, EdgeOfflinePolicy::DropNewest),
      c2g: InMemoryLink::default(),
      g2c: InMemoryLink::default(),
      clock: TestClock::default(),
      timer: TestTimer::default(),
      delivered_count: 0,
      last_outcome: "ok",
    }
  }

  fn observe(&self) -> Output {
    let state = match self.client.state() {
      | EdgeSessionState::Disconnected => "disconnected",
      | EdgeSessionState::Connecting => "connecting",
      | EdgeSessionState::Handshaking => "handshaking",
      | EdgeSessionState::Active => "active",
      | EdgeSessionState::Reconnecting => "reconnecting",
    };
    Output {
      state: state.into(),
      credits: i64::from(self.client.credits().available()),
      delivered: i64::try_from(self.delivered_count).unwrap(),
      pongs: i64::from(self.client.pong_count()),
      last_outcome: self.last_outcome.into(),
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "connect" => {
        self.client.connect(&self.clock, &mut self.timer).unwrap();
        self.last_outcome = "ok";
      },
      | "openLink" => {
        self.client.on_link_opened(&mut self.c2g).unwrap();
        self.last_outcome = "ok";
      },
      | "handshakeAccept" => {
        self.pump_both();
        self.last_outcome = "ok";
      },
      | "handshakeReject" => {
        self.c2g.close();
        self.gateway.reject_handshake(&mut self.g2c).unwrap();
        self.pump_both();
        self.last_outcome = "rejected";
      },
      | "ping" => {
        self.client.send_ping(b"ping".to_vec(), &mut self.c2g).unwrap();
        self.pump_both();
        self.last_outcome = "ok";
      },
      | "sendData" => {
        let message = EdgeMessage::new(EdgeActorId::new(1), b"payload".to_vec());
        match self.client.tell(&message, &mut self.c2g) {
          | Ok(_) => {
            self.pump_both();
            self.last_outcome = "ok";
          },
          | Err(EdgeLinkError::Backpressure) => {
            self.last_outcome = "backpressure";
          },
          | Err(other) => panic!("unexpected tell error: {other}"),
        }
      },
      | other if other.starts_with("sendBurst(") && other.ends_with(')') => {
        let count: usize = other.strip_prefix("sendBurst(").and_then(|s| s.strip_suffix(')')).unwrap().parse().unwrap();
        let message = EdgeMessage::new(EdgeActorId::new(1), b"payload".to_vec());
        for _ in 0..count {
          assert_eq!(self.client.tell(&message, &mut self.c2g).unwrap(), EdgeTellOutcome::Sent);
          self.pump_both();
        }
        self.last_outcome = "ok";
      },
      | "closeLink" => {
        self.c2g.close();
        self.g2c.close();
        self.client.on_link_closed(&self.clock, &mut self.timer).unwrap();
        if self.gateway.state() == EdgeSessionState::Active {
          self.gateway.on_peer_disconnected().unwrap();
        }
        self.last_outcome = "closed";
      },
      | "backoffElapsed" => {
        self.clock.now = self.timer.deadline;
        self.client.on_deadline(&self.clock, &mut self.timer, &mut self.c2g).unwrap();
        self.last_outcome = "ok";
      },
      | other if other.starts_with("grantCredits(") && other.ends_with(')') => {
        let count: u16 =
          other.strip_prefix("grantCredits(").and_then(|s| s.strip_suffix(')')).unwrap().parse().unwrap();
        self.gateway.grant_credits(count, &mut self.g2c).unwrap();
        self.pump_both();
        self.last_outcome = "ok";
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn pump_both(&mut self) {
    while let Some(frame) = self.c2g.pop() {
      self.gateway.on_inbound(&frame, &mut self.g2c).unwrap();
    }
    self.delivered_count += self.gateway.drain_delivered().len();
    while let Some(frame) = self.g2c.pop() {
      self.client.on_inbound(&frame, &mut self.c2g).unwrap();
    }
  }
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    let mut harness = SessionHarness::new();
    for (index, step) in steps.iter().enumerate() {
      harness.apply(&step.action);
      let actual = serde_json::to_value(harness.observe()).unwrap();
      let expected = serde_json::to_value(&step.output).unwrap();
      for (field, want) in expected.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          let action = step.action.split('(').next().unwrap();
          return Err(format!("{name} step {index} {action}.{field}: expected {want}, got {got}"));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn edge_session_replays_all_runs() {
  let traces = include_str!("edge_session_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 4);
  assert_eq!(replay(traces), Ok(()));
}

#[test]
fn edge_session_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("edge_session_BugKeepCreditsOnClose_traces.json")),
    Err("fullLifecycleTest step 7 closeLink.credits: expected 8, got 0".into())
  );
  assert_eq!(
    replay(include_str!("edge_session_BugUnboundedCreditGrant_traces.json")),
    Err("fullLifecycleTest step 6 grantCredits.credits: expected 15, got 8".into())
  );
  assert_eq!(
    replay(include_str!("edge_session_BugSendWithoutCredit_traces.json")),
    Err("backpressureAndGrantTest step 6 sendData.credits: expected -1, got 0".into())
  );
  assert_eq!(
    replay(include_str!("edge_session_BugInvalidStateOnConnect_traces.json")),
    Err("connectTest step 1 connect.state: expected \"unknown\", got \"connecting\"".into())
  );
  assert_eq!(
    replay(include_str!("edge_session_BugNegativeDeliveredOnSend_traces.json")),
    Err("fullLifecycleTest step 5 sendData.delivered: expected -1, got 1".into())
  );
  assert_eq!(
    replay(include_str!("edge_session_BugInvalidOutcomeOnReject_traces.json")),
    Err("handshakeRejectTest step 3 handshakeReject.lastOutcome: expected \"invalid\", got \"rejected\"".into())
  );
}
