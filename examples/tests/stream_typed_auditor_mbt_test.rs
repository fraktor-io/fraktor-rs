// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream-typed/kernel/specs/impl/stream_typed_auditor_example_impl.qnt` on the actor
//! `auditor` of the `stream_typed_actor_sink_ack` example, which a real stream feeds through `audit_sink`.

mod support {
  mod replay_log;
  mod stream_scene;
  pub(super) use replay_log::{differences_after, Differences, Fields};
  pub(super) use stream_scene::{live_config, Scene, SceneDriver, Streams};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  stream_typed_actor_sink_ack::{audit_sink, auditor, AuditEvent},
  stream_typed_actor_source_backpressure::{every_reading, SensorEvent},
};
use fraktor_stream_kernel::kernel::{dsl::Flow, error::StreamError};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use fraktor_testkit_typed::test_probe::TestProbe;
use quint_connect::{runner::run_test, Result};
use serde::{Deserialize, Deserializer};

use support::{differences_after, live_config, Differences, Fields, Scene, SceneDriver, Streams};

const MODEL: &str = "stream_typed_auditor_example_impl";

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 8);
const MUTANT_WALKS: (usize, usize) = (40, 4);

const FAILURE: &str = "connection lost";

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the auditor has reported, and whether it and the source of its stream have stopped.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  entries: usize,
  #[serde(deserialize_with = "tag")]
  end: String,
  stopped: bool,
  stream_ended: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("entries", self.entries.to_string()),
      ("end", self.end.clone()),
      ("stopped", self.stopped.to_string()),
      ("streamEnded", self.stream_ended.to_string()),
    ]
  }
}

impl Seen {
  /// Adds a line of the output. Returns `None` for a line that the auditor must not send now.
  fn read(&mut self, line: &str) -> Option<()> {
    if self.end != "Listening" {
      return None;
    }
    if let Some(entry) = line.strip_prefix("entry: ") {
      self.entries += 1;
      return (entry == self.entries.to_string()).then_some(());
    }
    let end = if line == "completed" { "Completed" } else { "Failed" };
    end.clone_into(&mut self.end);
    (line == "completed" || line.strip_prefix("failed: ") == Some(FAILURE)).then_some(())
  }
}

struct AuditScene {
  auditor: ActorRef<AuditEvent>,
  output: TestProbe<String>,
  /// `None` until the stream runs.
  source: Option<ActorRef<SensorEvent>>,
  offered: i32,
  seen: Seen,
}

impl AuditScene {
  fn source(&self) -> io::Result<&ActorRef<SensorEvent>> {
    self.source.as_ref().ok_or_else(|| io::Error::other("the stream does not run yet"))
  }
}

impl Scene for AuditScene {
  type Seen = Seen;

  fn new(streams: &Streams) -> Self {
    let output = streams.kit.create_test_probe::<String>();
    Self {
      auditor: streams.kit.spawn(auditor(output.actor_ref().clone())),
      output,
      source: None,
      offered: 0,
      seen: Seen { entries: 0, end: "Listening".to_owned(), stopped: false, stream_ended: false },
    }
  }

  fn act(&mut self, action: &str, streams: &Streams) -> Result {
    match action {
      | "open" => {
        let entries = every_reading(8).via(Flow::from_function(|number: i32| number.to_string()));
        self.source = Some(entries.to(audit_sink(self.auditor.clone())).run(streams.materializer())?);
      },
      | "offerEntry" | "mutantSkipsEntry" => {
        self.offered += 1;
        self.source()?.tell(SensorEvent::Reading(self.offered));
      },
      | "completeSource" | "mutantOutlivesCompletion" => self.source()?.tell(SensorEvent::SwitchedOff),
      | "failSource" | "mutantOutlivesFailure" | "mutantHidesFailure" => {
        self.source()?.tell(SensorEvent::Broken(StreamError::from_message(FAILURE)));
      },
      | "endFromOutside" | "mutantStreamOutlivesAuditor" => self.auditor.tell(AuditEvent::Completed),
      | "lateEntry" | "mutantReportsLateEntry" => self.auditor.tell(AuditEvent::Entry("too late".to_owned())),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    for line in streams.settle(&self.output)? {
      let before = self.seen.clone();
      self
        .seen
        .read(&line)
        .ok_or_else(|| io::Error::other(format!("the auditor reports `{line}` after {before:?}")))?;
    }
    self.seen.stopped = streams.has_stopped(&self.auditor)?;
    self.seen.stream_ended = streams.has_stopped(self.source()?)?;
    Ok(())
  }

  fn seen(&self) -> Seen {
    self.seen.clone()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = SceneDriver::<AuditScene>::new("AuditorReplay");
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
fn the_auditor_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the auditor leaves the model");
  let every_action = ["init", "open", "offerEntry", "completeSource", "failSource", "endFromOutside", "lateEntry"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_auditor_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the auditor.
  let faults: [Fault; 6] = [
    ("mutantSkipsEntry", &[("entries", "0", "1")]),
    ("mutantOutlivesCompletion", &[("stopped", "false", "true")]),
    ("mutantOutlivesFailure", &[("stopped", "false", "true")]),
    ("mutantHidesFailure", &[("end", "Completed", "Failed")]),
    ("mutantStreamOutlivesAuditor", &[("streamEnded", "false", "true")]),
    ("mutantReportsLateEntry", &[("entries", "1", "0")]),
  ];
  for (mutant, fields) in faults {
    let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
  }
}
