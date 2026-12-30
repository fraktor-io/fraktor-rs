// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream-typed/kernel/specs/impl/stream_typed_row_writer_example_impl.qnt` on the actor
//! `row_writer` of the `stream_typed_actor_sink_ack` example, which a real stream feeds through `row_sink`.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult, thread};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  stream_typed_actor_sink_ack::{row_sink, row_writer, RowEvent},
  stream_typed_actor_source_backpressure::{every_reading, SensorEvent},
};
use fraktor_stream_kernel::kernel::{dsl::Flow, error::StreamError};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const MODEL: &str = "stream_typed_row_writer_example_impl";
/// `BATCH_SIZE` of the model.
const BATCH_SIZE: usize = 2;

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 12);
const MUTANT_WALKS: (usize, usize) = (40, 6);

/// The test sends it to the output itself, behind everything that the writer has reported before.
const END: &str = "end of the reports";
const FAILURE: &str = "connection lost";

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the writer has reported, and whether it has stopped, as the contract of the model names it.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  opened: bool,
  rows: usize,
  waits: usize,
  stored: usize,
  dropped: usize,
  #[serde(deserialize_with = "tag")]
  end: String,
  stopped: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("opened", self.opened.to_string()),
      ("rows", self.rows.to_string()),
      ("waits", self.waits.to_string()),
      ("stored", self.stored.to_string()),
      ("dropped", self.dropped.to_string()),
      ("end", self.end.clone()),
      ("stopped", self.stopped.to_string()),
    ]
  }
}

impl Seen {
  /// Adds a line of the output. Returns `None` for a line that the writer must not send now.
  fn read(&mut self, line: &str) -> Option<()> {
    if self.end != "Working" {
      return None;
    }
    if line == "opened" && !self.opened {
      self.opened = true;
    } else if line == "batch is full, waiting for the disk" {
      self.waits += 1;
    } else if let Some(row) = line.strip_prefix("row ") {
      self.rows += 1;
      return (row == self.rows.to_string()).then_some(());
    } else if let Some(stored) = line.strip_suffix(" rows are stored") {
      self.stored = stored.parse().ok()?;
    } else if let Some(stored) = line.strip_prefix("completed with ").and_then(|rest| rest.strip_suffix(" rows stored"))
    {
      self.stored = stored.parse().ok()?;
      "Completed".clone_into(&mut self.end);
    } else {
      let counts = line.strip_prefix("failed with ")?.strip_suffix(FAILURE)?.strip_suffix(" dropped: ")?;
      let (stored, dropped) = counts.split_once(" rows stored and ")?;
      self.stored = stored.parse().ok()?;
      self.dropped = dropped.parse().ok()?;
      "Failed".clone_into(&mut self.end);
    }
    Some(())
  }
}

/// The writer of a walk with its stream, and an output that no other walk uses.
struct Scene {
  writer: ActorRef<RowEvent>,
  output: TestProbe<String>,
  /// `None` until the stream runs.
  source: Option<ActorRef<SensorEvent>>,
  offered: i32,
  seen: Seen,
}

impl Scene {
  fn new(kit: &ActorTestKit) -> Self {
    let output = kit.create_test_probe::<String>();
    let seen = Seen { opened: false, rows: 0, waits: 0, stored: 0, dropped: 0, end: "Working".into(), stopped: false };
    Self {
      writer: kit.spawn(row_writer(BATCH_SIZE, output.actor_ref().clone())),
      output,
      source: None,
      offered: 0,
      seen,
    }
  }

  /// A mutant changes what the walk expects. The stream or the writer gets the message of the rule that it breaks.
  fn act(&mut self, action: &str, materializer: &TypedMaterializer) -> Result {
    match action {
      | "open" => {
        let rows = Flow::from_function(|number: i32| number.to_string());
        let graph = every_reading(8).via(rows).to(row_sink(self.writer.clone()));
        self.source = Some(graph.run(materializer.stream_materializer())?);
      },
      | "offerRow" | "mutantAcceptsFullBatch" => {
        self.offered += 1;
        self.source()?.tell(SensorEvent::Reading(self.offered));
      },
      | "completeSource" | "completeWhileHeld" | "mutantCompletesWhileHeld" | "mutantCompletionLosesRows" => {
        self.source()?.tell(SensorEvent::SwitchedOff);
      },
      | "failSource"
      | "failWhileHeld"
      | "mutantFailureWaitsForDisk"
      | "mutantFailureStoresBatch"
      | "mutantFailureWaitsForBuffer"
      | "mutantOutlivesFailure" => {
        self.source()?.tell(SensorEvent::Broken(StreamError::from_message(FAILURE)));
      },
      | "store"
      | "storeHeldBatch"
      | "lateStore"
      | "mutantForgetsCompletion"
      | "mutantCompletionSkipsBuffer"
      | "mutantStoresAfterFailure"
      | "mutantKeepsAcknowledgement" => self.writer.tell(RowEvent::Stored),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.look(materializer)
  }

  fn source(&self) -> io::Result<&ActorRef<SensorEvent>> {
    self.source.as_ref().ok_or_else(|| io::Error::other("the stream does not run yet"))
  }

  /// Runs the actors on this thread until they have no more work, and reads what the writer has reported.
  fn look(&mut self, materializer: &TypedMaterializer) -> Result {
    let supervisor = materializer.stream_materializer().supervisor();
    let system = supervisor.ok_or_else(|| io::Error::other("the materializer has stopped"))?.system();
    system.run_until_idle();
    self.output.actor_ref().tell(END.to_owned());
    loop {
      let line = self.output.receive_message();
      if line == END {
        break;
      }
      let before = self.seen.clone();
      self.seen.read(&line).ok_or_else(|| io::Error::other(format!("the writer reports `{line}` after {before:?}")))?;
    }
    let writer = self.writer.classic_ref().ok_or_else(|| io::Error::other("the writer has no actor"))?;
    self.seen.stopped = system.is_actor_terminated(&writer);
    Ok(())
  }
}

struct WriterDriver {
  kit: ActorTestKit,
  materializer: TypedMaterializer,
  scene: Option<Scene>,
  log: SharedLog,
}

impl WriterDriver {
  fn new() -> Self {
    let quiet = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("RowWriterReplay", quiet);
    let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("the materializer starts");
    Self { kit, materializer, scene: None, log: SharedLog::default() }
  }
}

impl Drop for WriterDriver {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.materializer.shutdown();
      self.kit.shutdown_test_kit();
    }
  }
}

impl ReplayDriver for WriterDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new(&self.kit));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    scene.act(action, &self.materializer)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen.clone(), &self.log))
  }
}

impl Driver for WriterDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<WriterDriver> for Compared<Seen> {
  fn from_driver(driver: &WriterDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = WriterDriver::new();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{MODEL}/{step}"), driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{MODEL} {step}"),
        gen_config: RunConfig {
          spec: format!("../crates/stream-typed/kernel/specs/impl/{MODEL}.qnt"),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3711".to_owned(),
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
fn the_writer_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the writer leaves the model");
  let every_action = [
    "init",
    "open",
    "offerRow",
    "completeSource",
    "completeWhileHeld",
    "failSource",
    "failWhileHeld",
    "store",
    "storeHeldBatch",
    "lateStore",
  ];
  assert_eq!(actions, every_action.map(String::from).into());

  let (_, differences) = replay("heldStep", WALKS);
  assert_eq!(differences, Differences::new(), "the writer leaves the model while it holds an acknowledgement");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_writer_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the writer.
  let faults: [Fault; 11] = [
    (
      "mutantCompletesWhileHeld",
      &[("end", "Completed", "Working"), ("stored", "2", "0"), ("stopped", "true", "false")],
    ),
    ("mutantForgetsCompletion", &[("end", "Working", "Completed"), ("stopped", "false", "true")]),
    ("mutantCompletionSkipsBuffer", &[("rows", "2", "3"), ("stored", "2", "3")]),
    ("mutantCompletionLosesRows", &[("stored", "0", "1"), ("dropped", "1", "0")]),
    ("mutantFailureWaitsForDisk", &[("end", "Working", "Failed"), ("dropped", "0", "2"), ("stopped", "false", "true")]),
    ("mutantFailureStoresBatch", &[("stored", "2", "0"), ("dropped", "0", "2")]),
    ("mutantFailureWaitsForBuffer", &[("rows", "3", "2"), ("dropped", "3", "2")]),
    ("mutantOutlivesFailure", &[("stopped", "false", "true")]),
    ("mutantStoresAfterFailure", &[("stored", "2", "0"), ("dropped", "0", "2")]),
    ("mutantAcceptsFullBatch", &[("rows", "3", "2")]),
    ("mutantKeepsAcknowledgement", &[("rows", "2", "3")]),
  ];
  for (mutant, fields) in faults {
    let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
  }
}
