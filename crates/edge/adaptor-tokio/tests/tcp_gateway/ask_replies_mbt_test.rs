// SPDX-License-Identifier: Apache-2.0

//! Replays the spec of the ask replies on the gateway and on the proxy of a hub, over real TCP
//! connections.
//!
//! Both sides take every step. The device answers with the number of the ask that it has got, so an
//! answer that reaches another ask shows. It works from the frames that arrive, not from the spec.

use std::{
  collections::BTreeMap,
  future::{poll_fn, Future},
  io, mem,
  path::Path,
  pin::Pin,
  task::Poll,
};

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
  replay::{agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SEED},
};

const SPEC: &str = "specs/interface/edge_ask_replies_contract.qnt";
/// Every ask that times out costs real time.
const SAMPLES: usize = 60;
const STEPS: usize = 25;
const ASKS: i64 = 4;
/// Content of a message that is no ask and answers none.
const NO_ASK: u8 = 0;
/// Actor of the device that is never asked.
const UNASKED: u32 = 9;

/// What the asking actors, the receiver, and dead letters get, named as in the spec.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  answers: BTreeMap<i64, i64>,
  strays: usize,
  lost: usize,
}

type Reply = Pin<Box<dyn Future<Output = EdgeMessage>>>;

/// A gateway or a hub, with its device.
struct Side {
  host: Host,
  device: RawDevice,
  asked: i64,
  replies: BTreeMap<i64, Reply>,
  /// Actor and ask of each message that the device has yet to answer.
  owed: Vec<(u8, u8)>,
  observed: Observed,
}

impl Side {
  async fn new(mut host: Host, credit: u8, is_hub: bool) -> Self {
    let mut device = RawDevice::new(host.raw_connection().await);
    device.greet(credit).await;
    if is_hub {
      host.use_proxy().await;
    }
    let answers = (1..=ASKS).map(|ask| (ask, 0)).collect();
    let observed = Observed { answers, strays: 0, lost: 0 };
    Self { host, device, asked: 0, replies: BTreeMap::new(), owed: Vec::new(), observed }
  }

  async fn act(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | action @ ("ask" | "askInVain") => {
        self.asked += 1;
        let question = EdgeMessage::new(EdgeActorId::new(pick(step, "actor")?), vec![self.asked.try_into()?]);
        if action == "ask" {
          self.replies.insert(self.asked, Box::pin(self.host.ask(question)));
        } else {
          self.host.ask_in_vain(question).await;
        }
      },
      | "tellSome" => {
        for _ in 0..pick::<u32>(step, "n")? {
          self.host.tell(EdgeMessage::new(EdgeActorId::new(UNASKED), vec![NO_ASK]));
        }
      },
      | "grantSome" => self.device.send(EdgeFrameKind::CreditGrant, &pick::<u16>(step, "n")?.to_be_bytes()).await,
      | "answerNext" => {
        let actor = pick(step, "actor")?;
        let next = self.owed.iter().position(|(target, _)| *target == actor);
        let next = next.ok_or_else(|| io::Error::other("the device has got no ask that it could answer"))?;
        let (_, ask) = self.owed.remove(next);
        self.device.send(EdgeFrameKind::Data, &[0, 0, 0, actor, ask]).await;
      },
      | "deviceTells" => self.device.send(EdgeFrameKind::Data, &[0, 0, 0, pick(step, "actor")?, NO_ASK]).await,
      | action @ ("returns" | "restarts") => {
        let mut device = RawDevice::new(self.host.raw_connection().await);
        device.greet(pick(step, "granted")?).await;
        self.device = device;
        if action == "restarts" {
          self.owed.clear();
        }
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.settle().await
  }

  /// Waits until every message has arrived, and records where.
  async fn settle(&mut self) -> Result {
    self.count_messages().await;
    for frame in self.device.settle().await {
      self.note_question(&frame);
    }
    self.count_messages().await;
    for (ask, mut reply) in mem::take(&mut self.replies) {
      match poll_fn(|context| Poll::Ready(reply.as_mut().poll(context))).await {
        | Poll::Ready(answer) => {
          let content = *answer.payload().first().ok_or_else(|| io::Error::other("an answer without content"))?;
          self.observed.answers.insert(ask, if content == NO_ASK { -1 } else { content.into() });
        },
        | Poll::Pending => drop(self.replies.insert(ask, reply)),
      }
    }
    Ok(())
  }

  async fn count_messages(&mut self) {
    let (strays, lost) = self.host.settle().await;
    self.observed.strays += strays;
    self.observed.lost += lost;
  }

  fn note_question(&mut self, frame: &EdgeFrame) {
    if let (EdgeFrameKind::Data, [_, _, _, actor, ask]) = (frame.kind(), frame.payload()) {
      if *ask != NO_ASK {
        self.owed.push((*actor, *ask));
      }
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

struct AskDriver {
  sides: Vec<Side>,
  runtime: Runtime,
}

impl AskDriver {
  fn new() -> Self {
    Self { sides: Vec::new(), runtime: Runtime::new().expect("a runtime") }
  }

  fn stop(&mut self) {
    for side in mem::take(&mut self.sides) {
      self.runtime.block_on(side.host.shutdown());
    }
  }
}

impl Drop for AskDriver {
  fn drop(&mut self) {
    self.stop();
  }
}

impl ReplayDriver for AskDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      let credit = pick(step, "granted")?;
      self.stop();
      self.sides = self.runtime.block_on(async {
        let gateway = Host::start("ask-replies-gateway", EdgeOfflinePolicy::DropOldest).await;
        let hub = Host::start_hub("ask-replies-hub", EdgeOfflinePolicy::DropOldest).await;
        vec![Side::new(gateway, credit, false).await, Side::new(hub, credit, true).await]
      });
      return Ok(());
    }
    self.sides.iter_mut().try_for_each(|side| self.runtime.block_on(side.act(step)))
  }

  fn observe_state(&self) -> Result<Self::State> {
    let [gateway, hub] = &self.sides[..] else {
      return Err(io::Error::other("no gateway runs").into());
    };
    if gateway.observed != hub.observed {
      let (gateway, hub) = (&gateway.observed, &hub.observed);
      return Err(io::Error::other(format!("the gateway shows {gateway:?}, but the hub shows {hub:?}")).into());
    }
    Ok(gateway.observed.clone())
  }
}

impl Driver for AskDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AskDriver> for Observed {
  fn from_driver(driver: &AskDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(AskDriver::new(), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_ask_replies_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_ask_replies {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: Some("edge_ask_replies".to_string()),
          init: Some(init.to_string()),
          step: None,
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
fn every_answer_reaches_its_ask_as_the_spec_says() {
  let (outcome, log) = replay("init");
  let expected =
    ["answerNext", "ask", "askInVain", "deviceTells", "grantSome", "init", "restarts", "returns", "tellSome"];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the order. Each walk that disagrees must first do so in one of
/// the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn ask_replies_reject_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);
  /// Another ask gets the answer.
  const OTHER_ASK: Way = ("answerNext", &["answers"]);
  /// The answer reaches an ask on one side, and an ask that has timed out on the other.
  const ENDED_ASK: Way = ("answerNext", &["answers", "lost"]);
  /// The answer reaches an ask on one side only.
  const NO_ASK_LEFT: Way = ("answerNext", &["answers", "strays"]);
  /// The answer reaches an ask that has timed out on one side only.
  const NOBODY: Way = ("answerNext", &["lost", "strays"]);
  /// A message that answers nothing reaches an ask in the model only.
  const TAKES_A_MESSAGE: Way = ("deviceTells", &["answers", "strays"]);
  const LOSES_A_MESSAGE: Way = ("deviceTells", &["lost", "strays"]);

  let expected: [(&str, &[Way]); 6] = [
    // The model gives the late answer of an ask that has timed out to the next one, or to the receiver.
    ("initSkipsEndedAsks", &[ENDED_ASK, NOBODY]),
    // The model lets a message answer an ask that the device has not got.
    ("initAnswersUnsentAsks", &[TAKES_A_MESSAGE, LOSES_A_MESSAGE]),
    // The model still waits for the answer of an ask that was never sent.
    ("initKeepsEvictedAsks", &[OTHER_ASK, ENDED_ASK, NO_ASK_LEFT, NOBODY, TAKES_A_MESSAGE, LOSES_A_MESSAGE]),
    // The model gives the first answers of a restarted device to asks that have timed out before.
    ("initHoldsPlacesAcrossConnections", &[ENDED_ASK, LOSES_A_MESSAGE]),
    // The model gives an answer of one actor to an ask of the other.
    ("initMixesUpActors", &[OTHER_ASK, ENDED_ASK, TAKES_A_MESSAGE, LOSES_A_MESSAGE]),
    // The model gives an answer to the last ask.
    ("initAnswersTheNewest", &[OTHER_ASK, ENDED_ASK]),
  ];
  for_each_mutant(&expected, |(mutant, ways)| {
    let (outcome, log) = replay(mutant);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}
