// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream-typed/kernel/specs/impl/stream_typed_job_feeder_example_impl.qnt` on the actor
//! `job_feeder` of the `stream_typed_actor_source_backpressure` example, which runs its real stream.

mod support {
  mod replay_log;
  mod stream_scene;
  pub(super) use replay_log::{differences_after, Differences, Fields};
  pub(super) use stream_scene::{live_config, Scene, SceneDriver, Streams};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult, sync::Arc};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_typed_actor_source_backpressure::{job_feeder, FeederCommand},
};
use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
  graph_ops::GraphFlow,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use fraktor_testkit_typed::test_probe::TestProbe;
use quint_connect::{runner::run_test, Result};
use serde::{Deserialize, Deserializer};

use support::{differences_after, live_config, Differences, Fields, Scene, SceneDriver, Streams};

const MODEL: &str = "stream_typed_job_feeder_example_impl";
/// `JOBS` of the model.
const JOBS: usize = 3;

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 8);
const MUTANT_WALKS: (usize, usize) = (40, 6);

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the feeder has reported, what the consumer has, and whether the feeder has stopped.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  sent: usize,
  received: usize,
  finished: bool,
  unsent: usize,
  #[serde(deserialize_with = "tag")]
  consumer: String,
  stopped: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("sent", self.sent.to_string()),
      ("received", self.received.to_string()),
      ("finished", self.finished.to_string()),
      ("unsent", self.unsent.to_string()),
      ("consumer", self.consumer.clone()),
      ("stopped", self.stopped.to_string()),
    ]
  }
}

impl Seen {
  /// Adds a line of the output. Returns `None` for a line that the feeder must not send now.
  fn read(&mut self, line: &str) -> Option<()> {
    if self.stopped {
      return None;
    }
    if let Some(job) = line.strip_prefix("feeder sends ") {
      self.sent += 1;
      return (job == self.sent.to_string()).then_some(());
    }
    if line == "feeder has no more jobs" && !self.finished {
      self.finished = true;
      return Some(());
    }
    self.unsent = line.strip_prefix("feeder stops with ")?.strip_suffix(" unsent jobs")?.parse().ok()?;
    self.stopped = true;
    Some(())
  }
}

struct FeederScene {
  output: TestProbe<String>,
  done: Arc<CollectingSubscriber<String>>,
  /// Cancels the stream in front of the consumer.
  switch: SharedKillSwitch,
  cancelled: bool,
  /// `None` until the feeder runs.
  feeder: Option<ActorRef<FeederCommand>>,
  seen: Seen,
}

impl FeederScene {
  fn start(&mut self, jobs: usize, streams: &Streams) {
    let switch = Flow::from_graph(GraphFlow::from_flow_stage(self.switch.flow::<String>()));
    let workers = switch.to_mat(self.done.sink(), Keep::right);
    let jobs = (1..=jobs).map(|job| job.to_string()).collect();
    let feeder = job_feeder(streams.materializer().clone(), workers, jobs, self.output.actor_ref().clone());
    self.feeder = Some(streams.kit.spawn(feeder));
  }

  fn feeder(&self) -> io::Result<&ActorRef<FeederCommand>> {
    self.feeder.as_ref().ok_or_else(|| io::Error::other("the feeder does not run yet"))
  }

  /// The kill switch completes the consumer, so only `cancelled` tells its end from the one of the feeder.
  fn consumer(&self) -> &'static str {
    match self.done.end() {
      | None => "Open",
      | Some(Ok(())) if self.cancelled => "Cancelled",
      | Some(Ok(())) => "Completed",
      | Some(Err(_)) => "Failed",
    }
  }
}

impl Scene for FeederScene {
  type Seen = Seen;

  fn new(streams: &Streams) -> Self {
    let consumer = "Open".to_owned();
    Self {
      output: streams.kit.create_test_probe::<String>(),
      done: CollectingSubscriber::new(),
      switch: KillSwitches::shared("consumer"),
      cancelled: false,
      feeder: None,
      seen: Seen { sent: 0, received: 0, finished: false, unsent: 0, consumer, stopped: false },
    }
  }

  fn act(&mut self, action: &str, streams: &Streams) -> Result {
    match action {
      | "startWithJobs" | "mutantSendsAhead" => self.start(JOBS, streams),
      | "startWithoutJobs" | "mutantWaitsWithoutJobs" => self.start(0, streams),
      | "requestOne" | "mutantIgnoresTaken" | "mutantDropsLastJob" | "mutantForgetsTheEnd" => self.done.request(1)?,
      | "requestTwo" => self.done.request(2)?,
      | "cancel" | "mutantOutlivesCancellation" | "mutantCountsWaitingJob" => {
        self.cancelled = true;
        self.switch.shutdown();
      },
      | "strayTaken"
      | "lateTaken"
      | "mutantSendsAfterCancellation"
      | "mutantQueuesSecondJob"
      | "mutantOutlivesFailure" => self.feeder()?.tell(FeederCommand::JobTaken),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    for line in streams.settle(&self.output)? {
      let before = self.seen.clone();
      self.seen.read(&line).ok_or_else(|| io::Error::other(format!("the feeder reports `{line}` after {before:?}")))?;
    }
    let items = self.done.items();
    if !items.iter().map(String::as_str).eq((1..=items.len()).map(|job| job.to_string())) {
      return Err(io::Error::other(format!("the consumer gets the jobs {items:?}")).into());
    }
    self.seen.received = items.len();
    self.consumer().clone_into(&mut self.seen.consumer);
    self.seen.stopped = streams.has_stopped(self.feeder()?)?;
    Ok(())
  }

  fn seen(&self) -> Seen {
    self.seen.clone()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = SceneDriver::<FeederScene>::new("JobFeederReplay");
  let log = driver.log();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{MODEL}/{step}"), driver)
    },
    | ReplayMode::Live => run_test(driver, live_config(MODEL, step, walks)),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_feeder_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the feeder leaves the model");
  let every_action =
    ["init", "startWithJobs", "startWithoutJobs", "requestOne", "requestTwo", "cancel", "strayTaken", "lateTaken"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_feeder_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the feeder.
  let faults: [Fault; 10] = [
    ("mutantSendsAhead", &[("sent", "2", "1")]),
    (
      "mutantWaitsWithoutJobs",
      &[("finished", "false", "true"), ("consumer", "Open", "Completed"), ("stopped", "false", "true")],
    ),
    ("mutantIgnoresTaken", &[("sent", "1", "2")]),
    (
      "mutantDropsLastJob",
      &[
        ("sent", "2", "3"),
        ("finished", "true", "false"),
        ("consumer", "Completed", "Open"),
        ("stopped", "true", "false"),
      ],
    ),
    (
      "mutantForgetsTheEnd",
      &[("finished", "false", "true"), ("consumer", "Open", "Completed"), ("stopped", "false", "true")],
    ),
    ("mutantOutlivesCancellation", &[("unsent", "0", "1"), ("stopped", "false", "true")]),
    ("mutantCountsWaitingJob", &[("unsent", "2", "1")]),
    ("mutantSendsAfterCancellation", &[("sent", "3", "2")]),
    ("mutantQueuesSecondJob", &[("unsent", "0", "1"), ("consumer", "Open", "Failed"), ("stopped", "false", "true")]),
    ("mutantOutlivesFailure", &[("unsent", "0", "1"), ("stopped", "false", "true")]),
  ];
  for (mutant, fields) in faults {
    let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
  }
}
