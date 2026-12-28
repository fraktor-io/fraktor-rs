// SPDX-License-Identifier: Apache-2.0

//! Replays the session spec of the kernel through the gateway actor and real TCP connections.
//!
//! The walks take `socketStep`, in which the transport writes every frame before anything else
//! happens. The device cannot see the queue, the credit, or the state of the gateway, so they are not
//! compared here. `EdgeGatewaySession` is compared with the same spec in full by its own replay.

use std::{io, mem, path::Path};

use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage};
use fraktor_edge_kernel_domain::offline::EdgeOfflinePolicy;
use fraktor_edge_port::frame::{EdgeFrame, EdgeFrameKind};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::runtime::Runtime;

use crate::{
  host::Host,
  raw_device::RawDevice,
  replay::{
    agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS,
  },
};

const SPEC: &str = "../kernel/specs/interface/edge_gateway_session_contract.qnt";
const MESSAGE: [u8; 5] = [0, 0, 0, 1, 7];

/// What arrives at the two ends of the gateway, named as in the spec.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  connected: bool,
  received: usize,
  last_received: u32,
  pongs: usize,
  delivered: usize,
  replaced: usize,
  dropped: usize,
  dead_lettered: usize,
}

struct SocketDriver {
  host: Option<Host>,
  device: Option<RawDevice>,
  policy: EdgeOfflinePolicy,
  told: u32,
  /// Whether the device sends a message before it leaves.
  last_words: bool,
  /// Frames that have arrived, although the transport of the spec has yet to write them.
  arrived: Vec<EdgeFrame>,
  observed: Observed,
  runtime: Runtime,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

impl SocketDriver {
  fn new() -> Self {
    Self {
      runtime: Runtime::new().expect("a runtime"),
      host: None,
      device: None,
      policy: EdgeOfflinePolicy::DropNewest,
      told: 0,
      last_words: false,
      arrived: Vec::new(),
      observed: Observed::default(),
    }
  }

  /// Starts a gateway in place of the current one, if any.
  async fn restart(&mut self) {
    self.device = None;
    if let Some(host) = self.host.replace(Host::start("edge-session", self.policy).await) {
      host.shutdown().await;
    }
  }

  /// Counts what the transport of the spec writes now.
  fn count_written(&mut self) -> Result {
    for frame in mem::take(&mut self.arrived) {
      match (frame.kind(), frame.payload()) {
        | (EdgeFrameKind::Data, [_, _, _, _, number @ ..]) => {
          self.observed.received += 1;
          self.observed.last_received = u32::from_be_bytes(number.try_into()?);
        },
        | (EdgeFrameKind::Pong, _) => self.observed.pongs += 1,
        | _ => {},
      }
    }
    Ok(())
  }

  /// Lets one side act, waits until the gateway is done, and counts what arrived.
  async fn act(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let host = self.host.as_mut().ok_or_else(|| io::Error::other("no gateway runs"))?;
    if action == "connect" {
      self.device = Some(RawDevice::new(host.raw_connection().await));
    }
    if action == "connectOverTheOld" {
      let mut device = RawDevice::new(host.raw_connection().await);
      device.greet(pick(step, "credit")?).await;
      let mut old = self.device.replace(device).ok_or_else(|| io::Error::other("no device is connected"))?;
      self.arrived.extend(old.read_to_end().await);
      self.observed.replaced += 1;
    }
    if action == "openWithoutHandshake" {
      let mut stranger = RawDevice::new(host.raw_connection().await);
      stranger.send(EdgeFrameKind::Data, &MESSAGE).await;
      self.arrived.extend(stranger.read_to_end().await);
    }
    if action == "leaveAtOnce" {
      let mut device = RawDevice::new(host.raw_connection().await);
      let messages: &[_] = if pick::<u32>(step, "left")? == 1 { &[MESSAGE] } else { &[] };
      device.greet_and_leave(messages).await;
      self.arrived.extend(device.read_to_end().await);
    }
    if action == "stop" {
      host.stop_gateway().await;
    }
    if action == "tellSome" {
      for _ in 0..pick::<u32>(step, "n")? {
        self.told += 1;
        host.tell(EdgeMessage::new(EdgeActorId::new(1), self.told.to_be_bytes().to_vec()));
      }
      // A wake-up that is already in the mailbox may read a later frame before the last of these.
      self.count_settled(false).await?;
    }
    if let Some(device) = self.device.take() {
      self.device = self.act_on(device, step).await?;
    }
    self.observed.connected = self.device.is_some();
    self.count_settled(action == "stop").await
  }

  /// Lets the device act and read. Returns it if the connection goes on.
  async fn act_on(&mut self, mut device: RawDevice, step: &dyn StepView) -> Result<Option<RawDevice>> {
    match step.action_taken() {
      | "connect" => device.greet(pick(step, "credit")?).await,
      | "deviceTell" => device.send(EdgeFrameKind::Data, &MESSAGE).await,
      | "pingFew" => {
        for _ in 0..pick::<u32>(step, "n")? {
          device.send(EdgeFrameKind::Ping, &[]).await;
        }
      },
      | "grantSome" => device.send(EdgeFrameKind::CreditGrant, &pick::<u16>(step, "n")?.to_be_bytes()).await,
      | "repeatFrame" => device.repeat_a_number(&MESSAGE).await,
      | "breakUnexpected" => device.send(EdgeFrameKind::HandshakeAck, &[0, 8, 0, 8]).await,
      | "breakOversized" => device.send_oversized().await,
      | "closeLink" => {
        if self.last_words {
          device.send(EdgeFrameKind::Data, &MESSAGE).await;
        }
        device.leave().await;
      },
      | "tellSome" | "stop" | "connectOverTheOld" | "openWithoutHandshake" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    let ends = ["breakUnexpected", "breakOversized", "closeLink", "stop"];
    if ends.contains(&step.action_taken()) {
      self.arrived.extend(device.read_to_end().await);
      return Ok(None);
    }
    self.arrived.extend(device.settle().await);
    Ok(Some(device))
  }

  async fn count_settled(&mut self, stopped: bool) -> Result {
    let host = self.host.as_mut().ok_or_else(|| io::Error::other("no gateway runs"))?;
    let (delivered, lost) = host.settle().await;
    self.observed.delivered += delivered;
    if stopped {
      self.observed.dead_lettered += lost;
      self.restart().await;
    } else {
      self.observed.dropped += lost;
    }
    Ok(())
  }
}

impl Drop for SocketDriver {
  fn drop(&mut self) {
    if let Some(host) = self.host.take() {
      self.runtime.block_on(host.shutdown());
    }
  }
}

impl ReplayDriver for SocketDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let runtime = self.runtime.handle().clone();
    match step.action_taken() {
      | init if init.starts_with("init") => {
        self.policy = match pick::<String>(step, "chosen")?.as_str() {
          | "dropOldest" => EdgeOfflinePolicy::DropOldest,
          | _ => EdgeOfflinePolicy::DropNewest,
        };
        runtime.block_on(self.restart());
        self.told = 0;
        self.arrived.clear();
        self.observed = Observed::default();
        Ok(())
      },
      | "writeAll" => self.count_written(),
      // The device leaves in `closeLink`, which is the only action that may follow.
      | "linkDies" => {
        self.last_words = pick::<u32>(step, "left")? == 1;
        self.observed.connected = false;
        Ok(())
      },
      // `act_on` refuses a name that it does not know. Only these may run without a device.
      | "tellSome" | "stop" => runtime.block_on(self.act(step)),
      | "connect" | "openWithoutHandshake" | "leaveAtOnce" => runtime.block_on(self.act(step)),
      | _ if self.device.is_some() => runtime.block_on(self.act(step)),
      | other => Err(io::Error::other(format!("the action `{other}` needs a device")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.observed.clone())
  }
}

impl Driver for SocketDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SocketDriver> for Observed {
  fn from_driver(driver: &SocketDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(SocketDriver::new(), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_gateway_session_socket/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_gateway_session over sockets {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_string()),
          step: Some("socketStep".to_string()),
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
fn tcp_gateway_matches_the_session_spec() {
  let (outcome, log) = replay("init");
  let expected = [
    "breakOversized",
    "breakUnexpected",
    "closeLink",
    "connect",
    "connectOverTheOld",
    "deviceTell",
    "grantSome",
    "init",
    "leaveAtOnce",
    "linkDies",
    "openWithoutHandshake",
    "pingFew",
    "repeatFrame",
    "stop",
    "tellSome",
    "writeAll",
  ];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the session that shows at the ends of the gateway. Each walk
/// that disagrees must first do so in one of the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_gateway_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  const OTHER_MESSAGE: Way = ("writeAll", &["lastReceived"]);
  const OTHER_MESSAGES: Way = ("writeAll", &["lastReceived", "received"]);

  let expected: [(&str, &[Way]); 12] = [
    // The acknowledgement takes a slot of the model, so one of eight waiting messages follows later.
    ("initSharesSlots", &[OTHER_MESSAGES]),
    // The model drops the messages that the gateway queues, or that push others out of a full queue.
    ("initDropsWithoutCredit", &[("tellSome", &["dropped"]), OTHER_MESSAGE]),
    // The model queues the messages that the gateway drops.
    ("initQueuesPastCapacity", &[("tellSome", &["dropped"])]),
    // Only the model ends the connection for a frame that arrives twice.
    ("initEndsOnARepeatedFrame", &[("repeatFrame", &["connected"])]),
    // Only the gateway ends the connection.
    (
      "initSurvivesABrokenProtocol",
      &[
        ("openWithoutHandshake", &["connected"]),
        ("breakOversized", &["connected"]),
        ("breakUnexpected", &["connected"]),
      ],
    ),
    // Only the gateway keeps the messages that wait. They arrive later, leave no room for others, or
    // come back when it stops.
    (
      "initForgetsTheQueue",
      &[
        OTHER_MESSAGE,
        OTHER_MESSAGES,
        ("writeAll", &["received"]),
        ("tellSome", &["dropped"]),
        ("stop", &["deadLettered"]),
      ],
    ),
    // Only the gateway hands over the message that arrived before the end.
    ("initLosesUnreadFrames", &[("closeLink", &["delivered"]), ("leaveAtOnce", &["delivered"])]),
    // Only the gateway hears a device that leaves right after its handshake.
    ("initNeedsTheAcknowledgement", &[("leaveAtOnce", &["delivered"])]),
    // The model sends its messages in another order.
    ("initPutsTheNewestFirst", &[OTHER_MESSAGE]),
    // Only the gateway serves a device that comes back before its old connection has ended.
    ("initWaitsForTheOldLink", &[("connectOverTheOld", &["replaced"])]),
    // Only the model adds the credit of the old connection to that of the new one.
    ("initAddsUpCredits", &[OTHER_MESSAGES, ("tellSome", &["dropped"])]),
    // Only the model lets another connection end the current one.
    ("initEndsForAStranger", &[("openWithoutHandshake", &["connected"])]),
  ];
  for_each_mutant(&expected, |(mutant, ways)| {
    let (outcome, log) = replay(mutant);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}
