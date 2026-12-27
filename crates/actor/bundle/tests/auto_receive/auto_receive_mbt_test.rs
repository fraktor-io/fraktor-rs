// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/auto_receive_contract.qnt` on the subject of the scenes.
//!
//! An action gives the subject its messages, and `turn` runs one of them. What
//! that message showed has to be the steps of the model.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::{env, fs, io, process};

use fraktor_actor_kernel::kernel::actor::supervision::Directive::{Restart, Stop};
use fraktor_actor_kernel::kernel::actor::{Kill, PoisonPill};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::scene::{identify, Drive, HeldTasks, Scene, CANCEL, DECIDE, SCHEDULE};

const SPEC: &str = "../kernel/specs/interface/auto_receive_contract.qnt";
const SEED: &str = "0x2413";
const SAMPLES: usize = 1_000;
const MUTANT_SAMPLES: usize = 300;
const STEPS: usize = 10;

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Ordinary,
  Kill,
  PoisonPill,
  Identify,
  Terminated,
  Tick,
  QuietTick,
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Slot {
  Empty,
  Holds(Kind),
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Reaction {
  Takes,
  Stashes,
  Fails,
}

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Ref {
  Asker,
  Target,
  Actor,
  DeadLetters,
}

#[derive(Deserialize)]
struct Envelope {
  message: Kind,
  sender: Ref,
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum ModelStep {
  Cancel,
  Log(Envelope),
  Receive(Envelope),
  Answer(Ref),
  Decide,
  Schedule,
  PreRestart(Envelope),
  PostStop,
}

#[derive(Deserialize)]
struct Cell {
  steps: Vec<ModelStep>,
}

#[derive(Deserialize)]
struct Model {
  cell: Cell,
}

/// What one step of the model showed, in the words of the scenes.
#[derive(Clone, Debug, PartialEq)]
struct Steps(Vec<String>);

/// Where a trace first differs: the action, and the steps that the model and
/// the cell showed for it.
#[derive(Debug)]
struct Difference {
  action: String,
  model: Steps,
  cell: Steps,
}

/// What the traces of a model showed.
#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  /// The action under way.
  action: String,
  /// The first difference of each trace that has one.
  differences: Vec<Difference>,
  /// The trace differs already, so the rest of it says nothing.
  differs: bool,
}

/// The steps of the model, or those of the cell with the log.
#[derive(Debug, Deserialize)]
#[serde(from = "Model")]
struct Shown {
  steps: Steps,
  log: Option<Rc<RefCell<Log>>>,
}

impl From<Model> for Shown {
  fn from(model: Model) -> Self {
    Self { steps: Steps(model.cell.steps.iter().map(text_of).collect()), log: None }
  }
}

impl PartialEq for Shown {
  /// Notes a difference and denies it, so that the replay plays every trace.
  fn eq(&self, other: &Self) -> bool {
    let (model, cell) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut log = cell.log.as_ref().expect("the cell has the log").borrow_mut();
    if !log.differs && model.steps != cell.steps {
      log.differs = true;
      let action = log.action.clone();
      log.differences.push(Difference { action, model: model.steps.clone(), cell: cell.steps.clone() });
    }
    true
  }
}

fn text_of(step: &ModelStep) -> String {
  match step {
    | ModelStep::Cancel => CANCEL.into(),
    | ModelStep::Log(Envelope { message, sender }) => {
      let detail = match message {
        | Kind::Identify => "(7)",
        | Kind::Terminated => "(target)",
        | _ => "",
      };
      format!("log {}{detail},{}", name_of(*message), who(sender))
    },
    | ModelStep::Receive(Envelope { message, sender }) => format!("receive {} from {}", name_of(*message), who(sender)),
    | ModelStep::Answer(asker) => format!("answer the {}", who(asker)),
    | ModelStep::Decide => DECIDE.into(),
    | ModelStep::Schedule => SCHEDULE.into(),
    | ModelStep::PreRestart(Envelope { message, sender }) => {
      format!("pre_restart {} from {}", name_of(*message), who(sender))
    },
    | ModelStep::PostStop => "post_stop".into(),
  }
}

fn name_of(message: Kind) -> &'static str {
  match message {
    | Kind::Ordinary => "hello",
    | Kind::Kill => "Kill",
    | Kind::PoisonPill => "PoisonPill",
    | Kind::Identify => "Identify",
    | Kind::Terminated => "Terminated",
    | Kind::Tick => "InfluenceReceiveTimeoutTimerMsg",
    | Kind::QuietTick => "NotInfluenceReceiveTimeoutTimerMsg",
  }
}

fn who(reference: &Ref) -> &'static str {
  match reference {
    | Ref::Asker => "asker",
    | Ref::Target => "target",
    | Ref::Actor => "self",
    | Ref::DeadLetters => "dead letters",
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

struct AutoReceiveDriver {
  /// Makes the drive of a scene.
  drive: fn() -> Drive,
  scene: Scene,
  /// The `Terminated` that a timer brings.
  terminated: Message,
  steps: Steps,
  log: Rc<RefCell<Log>>,
}

impl AutoReceiveDriver {
  fn start(drive: fn() -> Drive, restarts: bool, log: Rc<RefCell<Log>>) -> Self {
    let mut scene = Scene::start(drive(), if restarts { Restart } else { Stop });
    let terminated = scene.terminated();
    Self { drive, scene, terminated, steps: Steps(Vec::new()), log }
  }

  fn message(&self, kind: Kind) -> Message {
    match kind {
      | Kind::Ordinary => Message::new("hello"),
      | Kind::Kill => Message::new(Kill),
      | Kind::PoisonPill => Message::new(PoisonPill),
      | Kind::Identify => Message::new(identify()),
      | Kind::Terminated => self.terminated.clone(),
      | Kind::Tick | Kind::QuietTick => panic!("only a timer makes its envelope"),
    }
  }

  /// Has the subject watch the target, which has stopped, with `notice` for its
  /// end.
  fn watch(&self, notice: Kind) {
    self.scene.command(move |context, target| {
      match notice {
        | Kind::Ordinary => context.watch_with(target, "hello").expect("a first watch is accepted"),
        | Kind::Kill => context.watch_with(target, Kill).expect("a first watch is accepted"),
        | Kind::PoisonPill => context.watch_with(target, PoisonPill).expect("a first watch is accepted"),
        | _ => context.watch(target).expect("a first watch is accepted"),
      };
    });
  }

  /// Gives the subject the messages of an action, behind the commands that they
  /// need.
  fn give(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "tell" => self.scene.tell(self.message(pick(step, "message")?)),
      | "watch" => {
        self.watch(pick(step, "notice")?);
        if pick(step, "unwatches")? {
          self.scene.command(|context, target| {
            context.unwatch(target);
          });
        }
      },
      | "tick" => {
        self.scene.start_timer(self.message(pick(step, "message")?));
        if pick(step, "cancels")? {
          self.scene.command(|context, _| context.timers().cancel("tick"));
        }
        if let Slot::Holds(notice) = pick(step, "waiting")? {
          self.watch(notice);
        }
        self.scene.fire_tick();
      },
      | "unstashAll" => self.scene.command(|context, _| context.unstash_all()),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

impl ReplayDriver for AutoReceiveDriver {
  type State = Shown;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.into());
    log.action = action.into();
    log.differs &= action != "init";
    if log.differs {
      return Ok(());
    }
    drop(log);
    self.steps = Steps(match action {
      | "init" | "renew" => {
        *self = Self::start(self.drive, pick(step, "restarts")?, Rc::clone(&self.log));
        Vec::new()
      },
      | "turn" => {
        let reaction: Reaction = pick(step, "reaction")?;
        self.scene.orders.stashes.store(reaction == Reaction::Stashes, Ordering::SeqCst);
        self.scene.orders.fails.store(reaction == Reaction::Fails, Ordering::SeqCst);
        self.scene.run_one()
      },
      | _ => {
        // A message that the model does not have shows its steps here.
        let mut steps = self.scene.run();
        self.give(step)?;
        steps.extend(self.scene.run_commands());
        steps
      },
    });
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AutoReceiveDriver {
  type State = Shown;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AutoReceiveDriver> for Shown {
  fn from_driver(driver: &AutoReceiveDriver) -> Result<Self> {
    Ok(Self { steps: driver.steps.clone(), log: Some(Rc::clone(&driver.log)) })
  }
}

/// Plays `samples` traces of the model in the file `spec` on the subject.
fn replay(name: &str, spec: &Path, samples: usize, drive: fn() -> Drive) -> Log {
  let log = Rc::new(RefCell::new(Log::default()));
  let config = Config {
    test_name: name.into(),
    gen_config: RunConfig {
      spec: spec.to_str().expect("a path in UTF-8").into(),
      main: Some("auto_receive".into()),
      init: None,
      step: None,
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.into(),
    },
  };
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &config,
      AutoReceiveDriver::start(drive, false, Rc::clone(&log)),
    )
  } else {
    run_test(AutoReceiveDriver::start(drive, false, Rc::clone(&log)), config)
  };
  if let Err(error) = replay_result {
    panic!("{name} stopped the replay: {error:#}");
  }
  log.take()
}

/// Checks that the subject shows the steps of the model in every trace.
#[track_caller]
fn matches_quint_spec(name: &str, drive: fn() -> Drive) {
  let log = replay(name, Path::new(SPEC), SAMPLES, drive);
  assert!(log.differences.is_empty(), "the model and the cell differ: {:#?}", log.differences);
  let actions = ["init", "renew", "tell", "tick", "turn", "unstashAll", "watch"];
  assert_eq!(log.actions, actions.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn auto_receive_matches_quint_spec() {
  matches_quint_spec("auto_receive", || Drive::ByHand);
}

// Nothing runs the subject here but the tasks that its dispatcher hands over.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn auto_receive_matches_quint_spec_on_threads() {
  matches_quint_spec("auto_receive_on_threads", || Drive::Held(HeldTasks::default()));
}

impl Steps {
  fn has(&self, step: &str) -> bool {
    self.0.iter().any(|seen| seen.starts_with(step))
  }

  /// Whether the timeout is cancelled before each log but that of an
  /// `Identify`, which leaves the timeout alone.
  fn cancels_first(&self) -> bool {
    let unquiet = |step: &&String| step.starts_with("log ") && !step.starts_with("log Identify");
    let after_cancel = self.0.windows(2).filter(|steps| steps[0] == CANCEL && unquiet(&&steps[1])).count();
    self.0.iter().filter(unquiet).count() == after_cancel
  }

  fn decides_after_the_schedule(&self) -> bool {
    self.0.windows(2).any(|steps| steps == [SCHEDULE, DECIDE])
  }
}

struct Broken {
  name: &'static str,
  from: &'static str,
  to: &'static str,
  /// What the steps of the model and those of the scene have to differ in.
  differs: fn(&Steps, &Steps) -> bool,
}

/// The first five are what the cell did before #2413, and the sixth what it
/// did before #2660.
const BROKEN: [Broken; 8] = [
  Broken {
    name: "the_cell_acts_on_the_kill_of_a_watch_with",
    from: "else receiveMessage({ ...taken, current: { ...c.current, message: message } }, message)",
    to: "else if (message == Kill) { ...taken, life: Failed }
        else if (message == PoisonPill) { ...taken, life: Stopping }
        else receiveMessage({ ...taken, current: { ...c.current, message: message } }, message)",
    differs: |model, cell| {
      let received = |steps: &Steps| steps.has("receive Kill from ") || steps.has("receive PoisonPill from ");
      received(cell) && !received(model)
    },
  },
  Broken {
    name: "receive_gets_the_terminated_of_a_timer_without_a_notice",
    from: "if (message == Terminated) receivedTerminated(logged)",
    to: "if (message == Terminated and sender == Actor and c.notice == Empty) receiveMessage(logged, Terminated)
    else if (message == Terminated) receivedTerminated(logged)",
    differs: |model, cell| {
      let received = "receive Terminated from dead letters";
      model.has(received) && !cell.has(received)
    },
  },
  Broken {
    name: "the_log_comes_before_the_timeout_is_cancelled",
    from: "val logged = note(c, Log({ message: message, sender: sender }))",
    to: "val log = Log({ message: message, sender: sender })
    val last = c.steps.length() - 1
    val logged = if (last >= 0 and c.steps[last] == Cancel) { ...c, steps: c.steps.replaceAt(last, log).append(Cancel) }
      else note(c, log)",
    differs: |model, cell| cell.cancels_first() && !model.cancels_first(),
  },
  Broken {
    name: "the_dead_letters_are_logged_as_the_sender_of_what_a_timer_brings",
    from: "autoReceive(opened, brought, Actor)",
    to: "autoReceive(opened, brought, if (brought == Identify or brought == Terminated) DeadLetters else Actor)",
    differs: |model, cell| {
      let by_dead_letters =
        |steps: &Steps| steps.has("log Identify(7),dead letters") || steps.has("log Terminated(target),dead letters");
      by_dead_letters(model) && !by_dead_letters(cell)
    },
  },
  Broken {
    name: "the_kill_or_terminated_of_a_timer_becomes_the_current_message",
    from: "autoReceive(opened, brought, Actor)",
    to: "autoReceive({ ...opened, current: if (brought == Kill) { message: Kill, sender: Actor }
            else if (brought == Terminated) { ...c.current, message: Terminated } else c.current }, brought, Actor)",
    differs: |model, cell| {
      let failed = model.has("pre_restart Kill from self") || model.has("pre_restart Terminated from dead letters");
      let unstashed =
        model.has("log Terminated(target),dead letters") && !cell.has("log Terminated(target),dead letters");
      unstashed || failed && cell.has("pre_restart InfluenceReceiveTimeoutTimerMsg from dead letters")
    },
  },
  Broken {
    name: "the_timeout_is_scheduled_before_the_parent_decides",
    from: "val told = if (handled.life == Failed) note(handled, Decide) else handled
    if (quiet) told else note(told, Schedule)",
    to: "val scheduled = if (quiet) handled else note(handled, Schedule)
    if (scheduled.life == Failed) note(scheduled, Decide) else scheduled",
    differs: |model, cell| model.decides_after_the_schedule() && !cell.decides_after_the_schedule(),
  },
  Broken {
    name: "the_ordinary_message_of_a_timer_does_not_become_the_current_one",
    from: "receiveMessage({ ...opened, current: { ...c.current, message: brought } }, brought)",
    to: "receiveMessage(opened, brought)",
    differs: |model, cell| {
      let failed = model.has("pre_restart InfluenceReceiveTimeoutTimerMsg") && cell.has("pre_restart hello");
      failed || cell.has("receive hello from dead letters") && !model.has("receive hello from dead letters")
    },
  },
  Broken {
    name: "the_actor_answers_itself_for_the_identify_of_a_timer",
    from: "else note(logged, Answer(c.current.sender))",
    to: "else note(logged, Answer(sender))",
    differs: |model, cell| model.has("answer the self") && cell.has("answer the dead letters"),
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn auto_receive_rejects_each_mutant() {
  let model = fs::read_to_string(SPEC).expect("the model is read");
  for Broken { name, from, to, differs } in BROKEN {
    assert_eq!(model.matches(from).count(), 1, "{name} changes one place of the model");
    // The check of the trace evidence (#1982) takes a changed copy for the model
    // only when it lies outside the repository.
    let folder = env::temp_dir().join(format!("fraktor-auto-receive-{}-{name}", process::id()));
    fs::create_dir_all(&folder).expect("the folder of the mutant is made");
    let spec = folder.join("auto_receive_contract.qnt");
    fs::write(&spec, model.replace(from, to)).expect("the mutant is written");

    let differences = replay(name, &spec, MUTANT_SAMPLES, || Drive::ByHand).differences;

    fs::remove_dir_all(&folder).expect("the folder of the mutant is removed");
    assert!(!differences.is_empty(), "{name} does what the cell does");
    for Difference { action, model, cell } in &differences {
      // Only a turn handles a message.
      assert_eq!(action, "turn", "{name} differs at another action: {model:?} for {cell:?}");
      assert!(differs(model, cell), "{name} differs in another way: {model:?} for {cell:?}");
    }
  }
}
