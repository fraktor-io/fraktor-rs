// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream-typed/kernel/specs/impl/stream_typed_news_desk_example_impl.qnt` on the actor
//! `news_desk` of the `stream_typed_pubsub_materializer` example, which reads a real topic next to a stream of the system.

mod support {
  mod replay_log;
  mod stream_scene;
  pub(super) use replay_log::{differences_after, Differences, Fields};
  pub(super) use stream_scene::{live_config, Scene, SceneDriver, Streams};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult, sync::Arc};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  context::ActorContext,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_typed_pubsub_materializer::{headlines, news_desk, publish_to, subscriber_counter, CloseDesk},
};
use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::{AbruptTerminationError, StreamError},
};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use fraktor_testkit_typed::test_probe::TestProbe;
use quint_connect::{runner::run_test, Result};
use serde::{Deserialize, Deserializer};

use support::{differences_after, live_config, Differences, Fields, Scene, SceneDriver, Streams};

const MODEL: &str = "stream_typed_news_desk_example_impl";

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 10);
const MUTANT_WALKS: (usize, usize) = (40, 6);

type MaterializerOf = fn(&mut dyn ActorContext<CloseDesk>) -> StdResult<TypedMaterializer, StreamError>;

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the desk has reported, what the readers have, and what the topic tells about its subscribers.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  #[serde(deserialize_with = "tag")]
  desk: String,
  stopped: bool,
  #[serde(deserialize_with = "tag")]
  desk_stream: String,
  desk_reads: usize,
  #[serde(deserialize_with = "tag")]
  archive_stream: String,
  archive_reads: usize,
  subscribers: usize,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("desk", self.desk.clone()),
      ("stopped", self.stopped.to_string()),
      ("deskStream", self.desk_stream.clone()),
      ("deskReads", self.desk_reads.to_string()),
      ("archiveStream", self.archive_stream.clone()),
      ("archiveReads", self.archive_reads.to_string()),
      ("subscribers", self.subscribers.to_string()),
    ]
  }
}

impl Seen {
  /// Adds a line of the output. Returns `None` for a line that the desk must not send now.
  fn read(&mut self, line: &str) -> Option<()> {
    let desk = match (self.desk.as_str(), line) {
      | ("Absent", "the desk is open") => "Open",
      | ("Absent", _) if line.starts_with("the desk did not open: ") => "Refused",
      | ("Open", "the desk closes") => "Closed",
      | _ => return None,
    };
    desk.clone_into(&mut self.desk);
    Some(())
  }
}

/// A consumer that wants every headline as soon as its stream runs.
struct Reader {
  headlines: Arc<CollectingSubscriber<String>>,
  runs: bool,
}

impl Reader {
  fn new() -> Self {
    Self { headlines: CollectingSubscriber::new(), runs: false }
  }

  /// Asks for the headlines once. The request fails while no stream has subscribed.
  fn ask(&mut self) {
    self.runs = self.runs || self.headlines.request(i64::MAX).is_ok();
  }

  fn stream(&self) -> &'static str {
    match self.headlines.end() {
      | None if self.runs => "Running",
      | None => "NotRun",
      | Some(Ok(())) => "Completed",
      | Some(Err(error)) if error.downcast_ref::<AbruptTerminationError>().is_some() => "Aborted",
      | Some(Err(_)) => "Failed",
    }
  }

  /// Counts the headlines, which are numbers without a gap.
  fn count(&self) -> Result<usize> {
    let numbers = self.headlines.items().iter().map(|text| text.parse()).collect::<StdResult<Vec<usize>, _>>()?;
    if numbers.windows(2).any(|pair| pair[1] != pair[0] + 1) {
      return Err(io::Error::other(format!("a reader gets the headlines {numbers:?}")).into());
    }
    Ok(numbers.len())
  }
}

struct DeskScene {
  topic: ActorRef<TopicCommand<String>>,
  counter: ActorRef<TopicStats>,
  counts: TestProbe<String>,
  output: TestProbe<String>,
  /// `None` until the desk is spawned.
  desk: Option<ActorRef<CloseDesk>>,
  desk_reader: Reader,
  archive: Reader,
  published: usize,
  seen: Seen,
}

impl DeskScene {
  fn open(&mut self, materializer_of: MaterializerOf, streams: &Streams) {
    let reader = self.desk_reader.headlines.sink();
    let desk = news_desk(self.topic.clone(), reader, materializer_of, self.output.actor_ref().clone());
    self.desk = Some(streams.kit.spawn(desk));
  }

  fn publish(&mut self, streams: &Streams) -> Result {
    self.published += 1;
    let news = Source::single(self.published.to_string());
    news.run_with(&publish_to(self.topic.clone()), streams.materializer())?;
    Ok(())
  }

  fn close(&self) -> Result {
    self.desk.as_ref().ok_or_else(|| io::Error::other("there is no desk yet"))?.tell(CloseDesk);
    Ok(())
  }

  /// Asks the topic for its subscribers through the counter of the example.
  fn count_subscribers(&self, streams: &Streams) -> Result<usize> {
    self.topic.tell(Topic::get_topic_stats(self.counter.clone()));
    let lines = streams.settle(&self.counts)?;
    let count = lines.first().and_then(|line| line.strip_prefix("subscribers: "));
    Ok(count.ok_or_else(|| io::Error::other(format!("the counter reports {lines:?}")))?.parse()?)
  }
}

impl Scene for DeskScene {
  type Seen = Seen;

  fn new(streams: &Streams) -> Self {
    let output = streams.kit.create_test_probe::<String>();
    let counts = streams.kit.create_test_probe::<String>();
    // Topics of one name share their messages, so each walk has a name of its own.
    let name = format!("headlines-{}", output.actor_ref().path());
    let not_run = || "NotRun".to_owned();
    Self {
      topic: streams.kit.spawn(Topic::create::<String>(name)),
      counter: streams.kit.spawn(subscriber_counter(counts.actor_ref().clone())),
      counts,
      output,
      desk: None,
      desk_reader: Reader::new(),
      archive: Reader::new(),
      published: 0,
      seen: Seen {
        desk: "Absent".to_owned(),
        stopped: false,
        desk_stream: not_run(),
        desk_reads: 0,
        archive_stream: not_run(),
        archive_reads: 0,
        subscribers: 0,
      },
    }
  }

  fn act(&mut self, action: &str, streams: &Streams) -> Result {
    match action {
      | "openArchive" => {
        headlines(self.topic.clone()).run_with(&self.archive.headlines.sink(), streams.materializer())?;
      },
      | "openDesk" => self.open(StreamTypedBundle::actor_materializer, streams),
      | "refuseDesk" | "mutantRefusedDeskLives" | "mutantRefusedDeskOpens" => {
        self.open(|_| Err(StreamError::from_message("no materializer")), streams);
      },
      | "openOnStoppedMaterializer" | "mutantRefusedDeskSubscribes" => {
        let stopped: MaterializerOf = |ctx| {
          let materializer = StreamTypedBundle::actor_materializer(ctx)?;
          materializer.shutdown();
          Ok(materializer)
        };
        self.open(stopped, streams);
      },
      | "publish" | "mutantClosedDeskReads" | "mutantArchiveMissesHeadline" => self.publish(streams)?,
      | "closeDesk"
      | "closeAgain"
      | "mutantStreamOutlivesDesk"
      | "mutantCloseKeepsSubscription"
      | "mutantCloseCompletesStream"
      | "mutantCloseAbortsArchive"
      | "mutantOutlivesClose" => self.close()?,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    for line in streams.settle(&self.output)? {
      let before = self.seen.clone();
      self.seen.read(&line).ok_or_else(|| io::Error::other(format!("the desk reports `{line}` after {before:?}")))?;
    }
    self.desk_reader.ask();
    self.archive.ask();
    self.seen.subscribers = self.count_subscribers(streams)?;
    self.desk_reader.stream().clone_into(&mut self.seen.desk_stream);
    self.archive.stream().clone_into(&mut self.seen.archive_stream);
    self.seen.desk_reads = self.desk_reader.count()?;
    self.seen.archive_reads = self.archive.count()?;
    if let Some(desk) = &self.desk {
      self.seen.stopped = streams.has_stopped(desk)?;
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    self.seen.clone()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = SceneDriver::<DeskScene>::new("NewsDeskReplay");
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
fn the_desk_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the desk leaves the model");
  let every_action = [
    "init",
    "openArchive",
    "openDesk",
    "refuseDesk",
    "openOnStoppedMaterializer",
    "publish",
    "closeDesk",
    "closeAgain",
  ];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_desk_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the desk.
  let faults: [Fault; 10] = [
    ("mutantRefusedDeskLives", &[("stopped", "false", "true")]),
    (
      "mutantRefusedDeskOpens",
      &[
        ("desk", "Open", "Refused"),
        ("stopped", "false", "true"),
        ("deskStream", "Running", "NotRun"),
        ("subscribers", "1", "0"),
      ],
    ),
    ("mutantRefusedDeskSubscribes", &[("subscribers", "1", "0")]),
    ("mutantStreamOutlivesDesk", &[("deskStream", "Running", "Aborted"), ("subscribers", "2", "1")]),
    ("mutantCloseKeepsSubscription", &[("subscribers", "2", "1")]),
    ("mutantCloseCompletesStream", &[("deskStream", "Completed", "Aborted")]),
    ("mutantCloseAbortsArchive", &[("archiveStream", "Aborted", "Running"), ("subscribers", "0", "1")]),
    ("mutantOutlivesClose", &[("stopped", "false", "true")]),
    ("mutantClosedDeskReads", &[("deskReads", "1", "0")]),
    ("mutantArchiveMissesHeadline", &[("archiveReads", "0", "1")]),
  ];
  for (mutant, fields) in faults {
    let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
  }
}
