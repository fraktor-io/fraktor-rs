// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/edge/kernel/specs/impl/edge_gateway_lifecycle_example_impl.qnt` on the hub and the
//! devices of the `edge_gateway_lifecycle` example.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult, thread};

// Link the default std execution host: the examples library also uses the actor and stream kernels.
use fraktor_actor as _;
use fraktor_edge::EdgeConfig;
use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage, EdgeTellOutcome};
use fraktor_edge_port::EdgeLinkError;
use fraktor_examples::edge_gateway_lifecycle::{EdgeDevice, EdgeHub, MemoryLink, VirtualClock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const SENSOR: EdgeActorId = EdgeActorId::new(1);
const DISPLAY: EdgeActorId = EdgeActorId::new(2);
const UNREGISTERED: EdgeActorId = EdgeActorId::new(99);
/// The sensor may send more bytes than the display can take.
const SENSOR_CONFIG: EdgeConfig = EdgeConfig::standard();
const DISPLAY_CONFIG: EdgeConfig = EdgeConfig::constrained();
/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (80, 12);
const MUTANT_WALKS: (usize, usize) = (40, 8);

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What a user can see, as the contract of the model names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  #[serde(deserialize_with = "tag")]
  device: String,
  #[serde(deserialize_with = "tag")]
  hub: String,
  in_device: usize,
  in_hub: usize,
  at_display: usize,
  at_sensor: usize,
  undelivered: usize,
  rearmed: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("device", self.device.clone()),
      ("hub", self.hub.clone()),
      ("inDevice", self.in_device.to_string()),
      ("inHub", self.in_hub.to_string()),
      ("atDisplay", self.at_display.to_string()),
      ("atSensor", self.at_sensor.to_string()),
      ("undelivered", self.undelivered.to_string()),
      ("rearmed", self.rearmed.to_string()),
    ]
  }
}

/// Messages from one device to the other, which carry their number.
#[derive(Default)]
struct Course {
  told: u8,
  received: u8,
}

impl Course {
  fn next(&self, target: EdgeActorId) -> EdgeMessage {
    EdgeMessage::new(target, vec![self.told + 1])
  }

  /// Fails unless `messages` are the next ones in the order in which they were told.
  fn receive(&mut self, messages: &[EdgeMessage]) -> io::Result<()> {
    for message in messages {
      self.received += 1;
      if message.payload() != [self.received] {
        let payload = message.payload();
        return Err(io::Error::other(format!("message {} was due, but {payload:?} came", self.received)));
      }
    }
    Ok(())
  }
}

struct Scene {
  now: u64,
  clock: VirtualClock,
  /// `None` once it has stopped.
  hub: Option<EdgeHub>,
  sensor: EdgeDevice,
  display: EdgeDevice,
  /// Gateway's end of a link that the hub has not accepted.
  offer: Option<MemoryLink>,
  to_display: Course,
  to_sensor: Course,
  undelivered: usize,
  rearmed: bool,
}

impl Scene {
  fn new() -> io::Result<Self> {
    let clock = VirtualClock::default();
    let mut hub = EdgeHub::default();
    hub.register(SENSOR, SENSOR_CONFIG);
    hub.register(DISPLAY, DISPLAY_CONFIG);
    let mut sensor = EdgeDevice::new(SENSOR_CONFIG);
    hub.accept(SENSOR, sensor.connect(&clock)?)?;
    sensor.poll(&clock)?;
    Ok(Self {
      now: 0,
      clock,
      hub: Some(hub),
      sensor,
      display: EdgeDevice::new(DISPLAY_CONFIG),
      offer: None,
      to_display: Course::default(),
      to_sensor: Course::default(),
      undelivered: 0,
      rearmed: false,
    })
  }

  /// Takes `action` one millisecond after the last one, so that every new deadline differs from the last.
  fn act(&mut self, action: &str, step: &dyn StepView) -> Result {
    let deadline = self.display.deadline_millis();
    self.now += 1;
    if matches!(action, "deadline" | "mutantDeadlineIgnoresAnswer") {
      self.now = self.now.max(deadline);
    }
    self.clock.set(self.now);
    match action {
      | "connect" => self.offer = Some(self.display.connect(&self.clock)?),
      | "accept" | "mutantAcceptKeepsQueue" => {
        let link = self.offer.take().ok_or_else(|| io::Error::other("no link waits for the hub"))?;
        self.hub()?.accept(DISPLAY, link)?;
        self.poll_sensor()?;
      },
      | "dropOffer" => self.offer = None,
      | "poll" | "mutantPollReportsEndAgain" | "mutantAnswerKeepsQueue" => self.poll_display()?,
      | "reconnectEarly" => {
        if self.display.reconnect(&self.clock)?.is_some() {
          return Err(io::Error::other("the display dials before its deadline").into());
        }
      },
      | "deadline" | "mutantDeadlineIgnoresAnswer" => {
        if let Some(link) = self.display.reconnect(&self.clock)? {
          self.offer = Some(link);
        }
      },
      | "loseLink" => self.display.lose_link(&self.clock)?,
      | "mutantLoseLinkForgetsArrived" => {
        self.display.lose_link(&self.clock)?;
        self.poll_display()?;
      },
      | "tellSensor" => match self.display.tell(&self.to_sensor.next(SENSOR)) {
        | Ok(EdgeTellOutcome::Sent | EdgeTellOutcome::Queued) => self.to_sensor.told += 1,
        | Err(EdgeLinkError::Backpressure) => {},
        | other => return Err(io::Error::other(format!("the display's message ended as {other:?}")).into()),
      },
      | "sendBatch" => {
        let pick = step.nondet_pick("stray").ok_or_else(|| io::Error::other("the step picks no `stray`"))?;
        self.send_batch(&Tag::deserialize(pick.clone())?.tag)?;
      },
      | "forward" | "mutantForwardStopsAtStray" => {
        self.hub()?.forward();
        self.poll_sensor()?;
      },
      | "stop" | "mutantStopForgetsUnread" => {
        let hub = self.hub.take().ok_or_else(|| io::Error::other("the hub has stopped"))?;
        self.undelivered = hub.stop().len();
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    // The display has given up a link that the hub never accepted.
    self.offer.take_if(|link| !link.is_open());
    self.rearmed = self.display.deadline_millis() != deadline;
    Ok(())
  }

  fn hub(&mut self) -> io::Result<&mut EdgeHub> {
    self.hub.as_mut().ok_or_else(|| io::Error::other("the hub has stopped"))
  }

  fn poll_display(&mut self) -> io::Result<()> {
    self.to_display.receive(&self.display.poll(&self.clock)?)
  }

  fn poll_sensor(&mut self) -> io::Result<()> {
    self.to_sensor.receive(&self.sensor.poll(&self.clock)?)
  }

  /// Tells the display, a stray, and the display again.
  fn send_batch(&mut self, stray: &str) -> io::Result<()> {
    let stray = match stray {
      | "Unregistered" => EdgeMessage::new(UNREGISTERED, vec![0]),
      | "Oversized" => EdgeMessage::new(DISPLAY, vec![0; usize::from(DISPLAY_CONFIG.profile().max_frame_bytes())]),
      | other => return Err(io::Error::other(format!("the driver does not know the stray `{other}`"))),
    };
    self.tell_display()?;
    self.tell_from_sensor(&stray)?;
    self.tell_display()
  }

  fn tell_display(&mut self) -> io::Result<()> {
    let message = self.to_display.next(DISPLAY);
    self.to_display.told += 1;
    self.tell_from_sensor(&message)
  }

  fn tell_from_sensor(&mut self, message: &EdgeMessage) -> io::Result<()> {
    match self.sensor.tell(message) {
      | Ok(EdgeTellOutcome::Sent) => Ok(()),
      | other => Err(io::Error::other(format!("the sensor's message ended as {other:?}"))),
    }
  }

  fn seen(&self) -> Seen {
    let hub = self.hub.as_ref();
    Seen {
      device: self.display.state(),
      hub: hub.and_then(|hub| hub.state(DISPLAY)).unwrap_or_else(|| "Stopped".to_owned()),
      in_device: self.display.queued_messages(),
      in_hub: hub.map_or(0, |hub| hub.queued_messages(DISPLAY)),
      at_display: self.to_display.received.into(),
      at_sensor: self.to_sensor.received.into(),
      undelivered: self.undelivered,
      rearmed: self.rearmed,
    }
  }
}

#[derive(Default)]
struct LifecycleDriver {
  scene: Option<Scene>,
  log: SharedLog,
}

impl ReplayDriver for LifecycleDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The example gets the call of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new()?);
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.act(action, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.log))
  }
}

impl Driver for LifecycleDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<LifecycleDriver> for Compared<Seen> {
  fn from_driver(driver: &LifecycleDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = LifecycleDriver::default();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("edge_gateway_lifecycle_example_impl/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_gateway_lifecycle {step}"),
        gen_config: RunConfig {
          spec: "../crates/edge/kernel/specs/impl/edge_gateway_lifecycle_example_impl.qnt".to_owned(),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3413".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_hub_and_its_devices_follow_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model");
  let every_action = [
    "init",
    "connect",
    "accept",
    "dropOffer",
    "poll",
    "reconnectEarly",
    "deadline",
    "loseLink",
    "tellSensor",
    "sendBatch",
    "forward",
    "stop",
  ];
  assert_eq!(actions, every_action.map(String::from).into());

  let (_, differences) = replay("comeAndGoStep", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model when links come and go");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_example_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the example.
  let faults: [Fault; 7] = [
    ("mutantDeadlineIgnoresAnswer", &[("device", "Reconnecting", "Active"), ("rearmed", "true", "false")]),
    ("mutantPollReportsEndAgain", &[("rearmed", "true", "false")]),
    ("mutantForwardStopsAtStray", &[("inHub", "1", "2")]),
    ("mutantStopForgetsUnread", &[("undelivered", "0", "3")]),
    ("mutantLoseLinkForgetsArrived", &[("atDisplay", "0", "2")]),
    ("mutantAcceptKeepsQueue", &[("inHub", "2", "0")]),
    ("mutantAnswerKeepsQueue", &[("inDevice", "1", "0")]),
  ];
  thread::scope(|scope| {
    for (mutant, fields) in faults {
      scope.spawn(move || {
        let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
        assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
      });
    }
  });
}
