// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/actor-typed/kernel/specs/boundary/typed_hotswap_example_boundary.qnt` on the actors
//! `hot_swap` and `swapper` of the `typed_hotswap_become` example.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{collections::BTreeSet, io, path::Path, result::Result as StdResult, thread};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_hotswap_become::{hot_swap, swapper, MoodCommand, Swap};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use support::{differences_after, Compared, Differences, Fields, SharedLog};

const MODEL: &str = "typed_hotswap_example_boundary";

/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 12);
const MUTANT_WALKS: (usize, usize) = (40, 6);

/// The test sends it to a probe itself, behind everything that an actor has sent before.
const END: &str = "end of the replies";

type Command = fn(ActorRef<&'static str>) -> MoodCommand;

const FOO: Command = |reply_to| MoodCommand::Foo { reply_to };
const BAR: Command = |reply_to| MoodCommand::Bar { reply_to };

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

#[derive(Clone, Debug, Deserialize)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
  #[serde(deserialize_with = "tag")]
  word: String,
}

/// The mood of `hot_swap`, its answer to the last step, and the last word of `swapper`.
#[derive(Clone, Debug, Deserialize)]
struct Actors {
  #[serde(deserialize_with = "tag")]
  mood: String,
  seen: Seen,
}

impl Fields for Actors {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("mood", self.mood.clone()), ("answer", self.seen.answer.clone()), ("word", self.seen.word.clone())]
  }
}

/// The two actors of a walk, with probes that no other walk uses.
struct Scene {
  hot: ActorRef<MoodCommand>,
  swapper: ActorRef<Swap>,
  replies: TestProbe<&'static str>,
  moods: TestProbe<&'static str>,
  words: TestProbe<&'static str>,
  seen: Actors,
}

impl Scene {
  fn new(kit: &ActorTestKit) -> Self {
    let words = kit.create_test_probe();
    Self {
      hot: kit.spawn(hot_swap()),
      swapper: kit.spawn(swapper(words.actor_ref().clone())),
      replies: kit.create_test_probe(),
      moods: kit.create_test_probe(),
      words,
      seen: Actors { mood: "Undecided".into(), seen: Seen { answer: "Silent".into(), word: "NoWord".into() } },
    }
  }

  /// Sends `command`, and then the same command for another probe.
  ///
  /// The actor has the mood of the command by then, so the second one is always answered and leaves the mood
  /// as it is. Its answer names the mood, and shows that the actor is done with the first command.
  fn tell(&mut self, command: Command) {
    self.hot.tell(command(self.replies.actor_ref().clone()));
    self.hot.tell(command(self.moods.actor_ref().clone()));
    self.seen.mood = match self.moods.receive_message() {
      | "I am already angry?" => "Angry".into(),
      | "I am already happy :-)" => "Happy".into(),
      | other => format!("the mood of `{other}`"),
    };
  }

  fn swap(&mut self) {
    self.swapper.tell(Swap);
    self.seen.seen.word = self.words.receive_message().to_owned();
  }

  /// Everything that `hot_swap` has sent since the last step.
  fn take_answer(&mut self) {
    self.replies.actor_ref().tell(END);
    let mut answers = Vec::new();
    loop {
      match self.replies.receive_message() {
        | END => break,
        | "I am already angry?" => answers.push("AlreadyAngry"),
        | "I am already happy :-)" => answers.push("AlreadyHappy"),
        | other => answers.push(other),
      }
    }
    self.seen.seen.answer = if answers.is_empty() { "Silent".into() } else { answers.join(" and ") };
  }

  /// A mutant changes what the walk expects. The actors get the message of the rule that it breaks.
  fn act(&mut self, action: &str) -> Result {
    match action {
      | "foo" | "mutantFirstCommandAnswers" | "mutantHappyIgnoresFoo" | "mutantAngryKeepsSilent" => self.tell(FOO),
      | "bar" | "mutantAngryIgnoresBar" | "mutantChangeAnswers" | "mutantHappyAnswersAngrily" => self.tell(BAR),
      | "swap" | "mutantSwapperKeepsHi" | "mutantSwapperKeepsHo" => self.swap(),
      | "idle" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.take_answer();
    Ok(())
  }
}

struct HotSwapDriver {
  kit: ActorTestKit,
  scene: Option<Scene>,
  log: SharedLog,
}

impl HotSwapDriver {
  fn new() -> Self {
    let quiet = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("TypedHotSwapReplay", quiet);
    Self { kit, scene: None, log: SharedLog::default() }
  }
}

impl Drop for HotSwapDriver {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.kit.shutdown_test_kit();
    }
  }
}

fn no_walk() -> io::Error {
  io::Error::other("a walk starts with `init`")
}

impl ReplayDriver for HotSwapDriver {
  type State = Compared<Actors>;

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
    self.scene.as_mut().ok_or_else(no_walk)?.act(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(no_walk)?;
    Ok(Compared::observed(scene.seen.clone(), &self.log))
  }
}

impl Driver for HotSwapDriver {
  type State = Compared<Actors>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<HotSwapDriver> for Compared<Actors> {
  fn from_driver(driver: &HotSwapDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = HotSwapDriver::new();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{MODEL}/{step}"), driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("{MODEL} {step}"),
        gen_config: RunConfig {
          spec: format!("../crates/actor-typed/kernel/specs/boundary/{MODEL}.qnt"),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x3610".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

/// Expects the actors to leave the broken model right after `mutant`, in exactly `field`, which has the value
/// `model` in the model and `real` in the example.
fn assert_rejected(mutant: &str, field: &'static str, model: &str, real: &str) {
  let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
  assert_eq!(differences, differences_after(mutant, &[(field, model, real)]), "`{mutant}` shows another fault");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_actors_follow_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the example leaves the model");
  assert_eq!(actions, ["init", "foo", "bar", "swap", "idle"].map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_actors_reject_each_mutant() {
  assert_rejected("mutantFirstCommandAnswers", "answer", "AlreadyAngry", "Silent");
  assert_rejected("mutantAngryIgnoresBar", "mood", "Angry", "Happy");
  assert_rejected("mutantHappyIgnoresFoo", "mood", "Happy", "Angry");
  assert_rejected("mutantChangeAnswers", "answer", "AlreadyHappy", "Silent");
  assert_rejected("mutantAngryKeepsSilent", "answer", "Silent", "AlreadyAngry");
  assert_rejected("mutantHappyAnswersAngrily", "answer", "AlreadyAngry", "AlreadyHappy");
  assert_rejected("mutantSwapperKeepsHi", "word", "Hi", "Ho");
  assert_rejected("mutantSwapperKeepsHo", "word", "Ho", "Hi");
}
