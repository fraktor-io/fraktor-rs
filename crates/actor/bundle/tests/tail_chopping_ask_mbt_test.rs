// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays the walks of `tail_chopping_ask_contract.qnt`: each round of a tail-chopping delivery is an ask
//! with a reply address and a deadline of its own (#4240).
//!
//! It drives a real `Router` with public API, and reads the addresses that the routees were asked from.

use std::{
  cell::RefCell,
  io,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props, Status,
  },
  event::EventClass,
  message::Message,
  routing::{tail_chopping::TailChoppingRoutingLogic, AskTimeoutError, Routee, Router},
};
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use crate::support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "tail_chopping_ask_contract";
const SPEC: &str = "../kernel/specs/interface/tail_chopping_ask_contract.qnt";
const INTERVAL: Duration = Duration::from_secs(1);
/// `WITHIN` of the model.
const WITHIN: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Delivery,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Delivery {
  sent: bool,
  elapsed: u64,
  first: Address,
  second: Address,
  outcome: Outcome,
  answers: usize,
  replies: usize,
  dead_letters: usize,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Address {
  Unasked,
  Waiting,
  Ended,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  TimedOut,
  RecipientTerminated,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Delivery { sent, elapsed, first, second, outcome, answers, replies, dead_letters } = &self.state;
    vec![
      ("sent", sent.to_string()),
      ("elapsed", elapsed.to_string()),
      ("first", format!("{first:?}")),
      ("second", format!("{second:?}")),
      ("outcome", format!("{outcome:?}")),
      ("answers", answers.to_string()),
      ("replies", replies.to_string()),
      ("deadLetters", dead_letters.to_string()),
    ]
  }
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

type Addresses = Arc<Mutex<Vec<ActorRef>>>;

/// Keeps the address that each question came from, and answers nothing by itself.
struct Silent(Addresses);

impl Actor for Silent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(context.sender());
    Ok(())
  }
}

struct DeliveryDriver {
  trail: Rc<RefCell<Trail>>,
  clock: Arc<ManualClock>,
  system: ActorSystem,
  routees: Vec<ActorRef>,
  asker: ActorRef,
  asked: Addresses,
  answers: Arc<Mutex<Vec<Message>>>,
  dead_letters: Arc<AtomicUsize>,
  sent: bool,
  replies: usize,
}

impl DeliveryDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    let clock = Arc::new(ManualClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<ManualClock>::clone(&clock)));
    let mut system = ActorSystem::with_setup("TailChoppingAsk", Arc::new(ChannelBoundary::new()), setup);
    let asked = Addresses::default();
    let routees = (0..2)
      .map(|_| {
        let asked = Arc::clone(&asked);
        system.actor_of(Props::new(move || Silent(Arc::clone(&asked))))
      })
      .collect();
    let answers = Arc::<Mutex<Vec<Message>>>::default();
    let heard = Arc::clone(&answers);
    let asker = system.function_ref("asker", move |_, answer| heard.lock().unwrap().push(answer));
    let dead_letters = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&dead_letters);
    let listener = system.function_ref("letters", move |_, _| {
      counted.fetch_add(1, Ordering::SeqCst);
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    system.run_until_idle();
    Self { trail, clock, system, routees, asker, asked, answers, dead_letters, sent: false, replies: 0 }
  }

  fn send(&mut self) {
    let routees = self.routees.iter().cloned().map(Routee::ActorRef).collect();
    let router = Router::new(Arc::new(TailChoppingRoutingLogic::new(WITHIN, INTERVAL)), routees);
    router.route(Message::new("question"), self.asker.clone(), &self.system.dead_letters());
    self.system.run_until_idle();
    self.sent = true;
  }

  fn stop_routees(&mut self) {
    for routee in &self.routees {
      self.system.stop(routee);
    }
    self.system.run_until_idle();
  }

  fn tick(&mut self) {
    *self.clock.0.lock().unwrap() += INTERVAL;
    self.system.run_until_idle();
  }

  fn reply_to(&mut self, round: usize) {
    let address = self.asked.lock().unwrap()[round].clone();
    address.tell("answer", address.no_sender());
    self.system.run_until_idle();
    self.replies += 1;
  }

  fn address(&self, round: usize) -> Address {
    match self.asked.lock().unwrap().get(round) {
      | None => Address::Unasked,
      | Some(address) if address.is_terminated() => Address::Ended,
      | Some(_) => Address::Waiting,
    }
  }

  fn outcome(&self) -> QuintResult<Outcome> {
    let answers = self.answers.lock().unwrap();
    let Some(answer) = answers.first() else {
      return Ok(Outcome::Pending);
    };
    if *answer == "answer" {
      return Ok(Outcome::Replied);
    }
    let failure = answer.downcast_ref::<Status>().and_then(Status::cause);
    let text = failure.and_then(|cause| cause.downcast_ref::<AskTimeoutError>()).map(AskTimeoutError::message);
    match text {
      | Some(text) if text.starts_with("Ask timed out on [") => Ok(Outcome::TimedOut),
      | Some(text) if text.ends_with("had already been terminated. Message of type [&str].") => {
        Ok(Outcome::RecipientTerminated)
      },
      | _ => Err(io::Error::other(format!("unexpected answer {answer:?}")).into()),
    }
  }
}

impl ReplayDriver for DeliveryDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => *self = Self::new(Rc::clone(&self.trail)),
      | "send" => self.send(),
      | "sendToTerminated" | "mutantWaitsForTerminated" => {
        self.stop_routees();
        self.send();
      },
      | "tick" | "mutantRoundHasNoDeadline" | "mutantEndsWithDelivery" => self.tick(),
      | "replyToFirst" => self.reply_to(0),
      | "replyToSecond" => self.reply_to(1),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let state = Delivery {
      sent: self.sent,
      elapsed: self.clock.monotonic().as_secs(),
      first: self.address(0),
      second: self.address(1),
      outcome: self.outcome()?,
      answers: self.answers.lock().unwrap().len(),
      replies: self.replies,
      dead_letters: self.dead_letters.load(Ordering::SeqCst),
    };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<DeliveryDriver> for Compared<Observed> {
  fn from_driver(driver: &DeliveryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for DeliveryDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = DeliveryDriver::new(Rc::clone(&trail));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(80),
      max_steps: Some(9),
      seed: "0x4240".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > 400, "the walks went through {steps} steps");
  assert_eq!(differences, Differences::new(), "each round is an ask of its own");
}

fn rejects_mutants(mode: ReplayMode) {
  let (_, no_deadline) = replay("mutantStepRoundHasNoDeadline", mode);
  assert_eq!(no_deadline, differences_after("mutantRoundHasNoDeadline", &[("first", "Waiting", "Ended")]));
  let (_, waits) = replay("mutantStepWaitsForTerminated", mode);
  let fails_at_once =
    [("first", "Waiting", "Unasked"), ("outcome", "Pending", "RecipientTerminated"), ("answers", "0", "1")];
  assert_eq!(waits, differences_after("mutantWaitsForTerminated", &fails_at_once));
  let (_, ends) = replay("mutantStepEndsWithDelivery", mode);
  assert_eq!(ends, differences_after("mutantEndsWithDelivery", &[("second", "Ended", "Waiting")]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tail_chopping_ask_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tail_chopping_ask_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn tail_chopping_ask_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn tail_chopping_ask_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
