// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream-typed/kernel/specs/impl/stream_typed_price_desk_example_impl.qnt` on the actor
//! `price_desk` of the `stream_typed_actor_flow_ask` example, which a real stream asks through `quote_flow`.

mod support {
  mod replay_log;
  mod stream_scene;
  pub(super) use replay_log::{differences_after, Differences, Fields};
  pub(super) use stream_scene::{live_config, Scene, SceneDriver, Streams};
}

use std::{collections::BTreeSet, io, path::Path, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_typed_actor_flow_ask::{price_desk, quote_flow, Price, Quote},
  stream_typed_actor_source_backpressure::{every_reading, SensorEvent},
};
use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::Keep};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use fraktor_testkit_typed::test_probe::TestProbe;
use quint_connect::{runner::run_test, Result};
use serde::Deserialize;

use support::{differences_after, live_config, Differences, Fields, Scene, SceneDriver, Streams};

const MODEL: &str = "stream_typed_price_desk_example_impl";
/// `BATCH_SIZE` of the model.
const BATCH_SIZE: usize = 3;
/// `PARALLELISM` of the model.
const PARALLELISM: i32 = 2;
/// `OUTSIDE` of the model.
const OUTSIDE: usize = 0;

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 12);
const MUTANT_WALKS: (usize, usize) = (40, 8);

/// No walk takes that long, so the desk alone decides when the flow gets its answers.
const ASK_TIMEOUT: Duration = Duration::from_secs(600);

/// What the desk has reported, and what the consumer has.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  asked: usize,
  answered: usize,
  /// The items of the last full batch, in the order of the answers.
  first_answer: usize,
  second_answer: usize,
  third_answer: usize,
  prices: usize,
  /// The item of the last price.
  last_price: usize,
  completed: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("asked", self.asked.to_string()),
      ("answered", self.answered.to_string()),
      ("firstAnswer", self.first_answer.to_string()),
      ("secondAnswer", self.second_answer.to_string()),
      ("thirdAnswer", self.third_answer.to_string()),
      ("prices", self.prices.to_string()),
      ("lastPrice", self.last_price.to_string()),
      ("completed", self.completed.to_string()),
    ]
  }
}

impl Seen {
  /// Adds a line of the output. Returns `None` for a line that the desk must not send.
  fn read(&mut self, line: &str) -> Option<()> {
    if let Some(item) = line.strip_prefix("desk answers ") {
      let item = item.parse().ok()?;
      match self.answered % BATCH_SIZE {
        | 0 => self.first_answer = item,
        | 1 => self.second_answer = item,
        | _ => self.third_answer = item,
      }
      self.answered += 1;
      return Some(());
    }
    line.strip_prefix("desk is asked about ")?;
    self.asked += 1;
    Some(())
  }
}

struct DeskScene {
  desk: ActorRef<Quote>,
  output: TestProbe<String>,
  /// Asks the desk without the flow.
  outside: TestProbe<Price>,
  consumer: Arc<CollectingSubscriber<Price>>,
  /// `None` until the stream runs.
  source: Option<ActorRef<SensorEvent>>,
  offered: i32,
  seen: Seen,
}

impl DeskScene {
  fn open(&mut self, streams: &Streams) -> Result {
    let timeout = Timeout::new(streams.kit.test_kit_settings().dilated(ASK_TIMEOUT));
    let items = every_reading(8).via(Flow::from_function(|number: i32| number.to_string()));
    let prices = items.via(quote_flow(PARALLELISM, &self.desk, timeout)?);
    self.source = Some(prices.to_mat(self.consumer.sink(), Keep::left).run(streams.materializer())?);
    streams.settle(&self.output)?;
    self.consumer.request(i64::MAX)?;
    Ok(())
  }

  fn source(&self) -> io::Result<&ActorRef<SensorEvent>> {
    self.source.as_ref().ok_or_else(|| io::Error::other("the stream does not run yet"))
  }
}

impl Scene for DeskScene {
  type Seen = Seen;

  fn new(streams: &Streams) -> Self {
    let output = streams.kit.create_test_probe::<String>();
    Self {
      desk: streams.kit.spawn(price_desk(BATCH_SIZE, output.actor_ref().clone())),
      output,
      outside: streams.kit.create_test_probe::<Price>(),
      consumer: CollectingSubscriber::new(),
      source: None,
      offered: 0,
      seen: Seen::default(),
    }
  }

  fn act(&mut self, action: &str, streams: &Streams) -> Result {
    match action {
      | "open" => self.open(streams)?,
      | "offerItem" | "mutantAsksTooMuch" => {
        self.offered += 1;
        self.source()?.tell(SensorEvent::Reading(self.offered));
      },
      | "askFromOutside"
      | "fillFromOutside"
      | "mutantAnswersOldestFirst"
      | "mutantEmitsInAnswerOrder"
      | "mutantNeverAnswers"
      | "mutantForgetsNextItem"
      | "mutantKeepsBatchFull"
      | "mutantForgetsTheEnd" => {
        self.desk.tell(Quote { item: OUTSIDE.to_string(), reply_to: self.outside.actor_ref().clone() });
      },
      | "completeSource" | "completeWhileAsked" | "mutantCompletesEarly" => {
        self.source()?.tell(SensorEvent::SwitchedOff);
      },
      // The desk gets no message: it must still wait for the rest of the batch.
      | "mutantAnswersEarly" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    for line in streams.settle(&self.output)? {
      self.seen.read(&line).ok_or_else(|| io::Error::other(format!("the desk reports `{line}`")))?;
    }
    if streams.has_stopped(&self.desk)? {
      return Err(io::Error::other("the desk stops").into());
    }
    let prices = self.consumer.items();
    self.seen.prices = prices.len();
    self.seen.last_price = prices.last().map_or(Ok(0), |price| price.item.parse())?;
    self.seen.completed = matches!(self.consumer.end(), Some(Ok(())));
    Ok(())
  }

  fn seen(&self) -> Seen {
    self.seen.clone()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = SceneDriver::<DeskScene>::new("PriceDeskReplay");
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
  assert_eq!(differences, Differences::new(), "the desk or its flow leaves the model");
  let every_action =
    ["init", "open", "offerItem", "askFromOutside", "fillFromOutside", "completeSource", "completeWhileAsked"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_desk_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the example.
  let faults: [Fault; 9] = [
    (
      "mutantAnswersEarly",
      &[
        ("answered", "2", "0"),
        ("firstAnswer", "2", "0"),
        ("secondAnswer", "1", "0"),
        ("prices", "2", "0"),
        ("lastPrice", "2", "0"),
      ],
    ),
    ("mutantAsksTooMuch", &[("asked", "3", "2")]),
    ("mutantAnswersOldestFirst", &[("firstAnswer", "1", "0"), ("thirdAnswer", "0", "1")]),
    ("mutantEmitsInAnswerOrder", &[("lastPrice", "1", "2")]),
    (
      "mutantNeverAnswers",
      &[
        ("answered", "0", "3"),
        ("secondAnswer", "0", "2"),
        ("thirdAnswer", "0", "1"),
        ("prices", "0", "2"),
        ("lastPrice", "0", "2"),
      ],
    ),
    ("mutantForgetsNextItem", &[("asked", "3", "4")]),
    ("mutantKeepsBatchFull", &[("answered", "4", "3")]),
    ("mutantCompletesEarly", &[("completed", "true", "false")]),
    ("mutantForgetsTheEnd", &[("completed", "false", "true")]),
  ];
  for (mutant, fields) in faults {
    let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
  }
}
