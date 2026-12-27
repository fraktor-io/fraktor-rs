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

//! Model-based tests that replay `specs/balancing_notice.qnt` against the real
//! executor via `quint-connect` (#70).
//!
//! The watcher and another actor are on one balancing dispatcher, or each on
//! its own queue. Both stay suspended, and a step lets one of them take what is
//! on its queue, so the trace decides who takes the notice. The notice comes
//! from the real stop of the watched actor, and the stash is that of the real
//! actor context.

use alloc::{format, string::String, vec, vec::Vec};
use core::{
  result,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestConfig, RunConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{
  Actor, ActorContext, ActorError, ActorRef, ActorSystem, ChannelBoundary, Envelope, Executor, Mailbox, Message, Next,
  Props, Terminated,
};
use crate::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{mailbox::AcquireCell, DispatcherConfig, DispatcherKind, Dispatchers},
  sync::Arc,
  tests::{assert_all_rejected, dilated, finishes_within, pick_bool, rejected_as_named_with_start},
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/balancing_notice_impl.qnt";
const SEED: &str = "0x70";
const SAMPLES: usize = 200;
const STEPS: usize = 12;
// A run that never answers fails the replay instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);
const TEAM: &str = "team-dispatcher";
const OWN_QUEUE: &str = "own-queue-dispatcher";

/// The state of the model as the trace writes it.
#[derive(Deserialize)]
struct ModelState {
  queue: Vec<String>,
  watching: bool,
  stopped: bool,
  counted: usize,
  stashed: bool,
  received: usize,
}

/// The part of the model's state that the real executor shows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "ModelState")]
struct NoticeState {
  waiting: usize,
  watching: bool,
  stopped: bool,
  counted: usize,
  stashed: bool,
  received: usize,
}

impl From<ModelState> for NoticeState {
  fn from(state: ModelState) -> Self {
    let ModelState { queue, watching, stopped, counted, stashed, received } = state;
    Self { waiting: queue.len(), watching, stopped, counted, stashed, received }
  }
}

struct Unstash;

/// What a member did with its notices.
#[derive(Default)]
struct Seen {
  stashes: AtomicBool,
  received: AtomicUsize,
}

struct Member(Arc<Seen>);

impl Actor for Member {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Unstash>() {
      context.unstash_all();
    } else if message.is::<Terminated>() {
      if self.0.stashes.load(Ordering::Relaxed) {
        context.stash()?;
      } else {
        self.0.received.fetch_add(1, Ordering::Relaxed);
      }
    }
    Ok(())
  }
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  lost: AtomicUsize,
  lost_after_stash: AtomicUsize,
  received_from_team: AtomicUsize,
  counted: AtomicUsize,
}

struct NoticeDriver {
  reached: Arc<Reached>,
  shared: bool,
  system: ActorSystem,
  watcher: ActorRef,
  other: ActorRef,
  target: ActorRef,
  watcher_seen: Arc<Seen>,
  other_seen: Arc<Seen>,
  notice_waits: bool,
  was_stashed: bool,
}

impl Default for NoticeDriver {
  fn default() -> Self {
    Self::new(Arc::new(Reached::default()), true)
  }
}

impl NoticeDriver {
  fn new(reached: Arc<Reached>, shared: bool) -> Self {
    let config = |id: &str, kind| DispatcherConfig { id: id.into(), kind };
    let dispatchers =
      Dispatchers::new(vec![config(TEAM, DispatcherKind::Balancing), config(OWN_QUEUE, DispatcherKind::Default)]);
    let setup = ActorSystemSetup::empty().with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("BalancingNotice", Arc::new(ChannelBoundary::new()), setup);
    let mut member = |seen: &Arc<Seen>| {
      let seen = Arc::clone(seen);
      let props = Props::new(move || Member(Arc::clone(&seen)));
      system.actor_of(props.with_dispatcher(if shared { TEAM } else { OWN_QUEUE }))
    };
    let (watcher_seen, other_seen) = (Arc::new(Seen::default()), Arc::new(Seen::default()));
    let (watcher, other) = (member(&watcher_seen), member(&other_seen));
    let target = system.actor_of(Props::empty());
    system.run_until_idle();
    let driver = Self {
      reached,
      shared,
      system,
      watcher,
      other,
      target,
      watcher_seen,
      other_seen,
      notice_waits: false,
      was_stashed: false,
    };
    driver.with_executor(|executor| {
      for member in [&driver.watcher, &driver.other] {
        assert!(Self::mailbox(executor, member).suspend(), "the member was not suspended before");
      }
    });
    driver
  }

  fn with_executor<R>(&self, work: impl FnOnce(&Executor) -> R) -> R {
    Executor::lend(self.system.executor_for_test(), work)
  }

  fn mailbox(executor: &Executor, member: &ActorRef) -> Arc<Mailbox<super::ActorCell>> {
    executor.mailbox_of(member).expect("the member runs")
  }

  /// Lets `member` alone take what is on its queue.
  fn takes(&self, member: &ActorRef) {
    self.with_executor(|executor| {
      let mailbox = Self::mailbox(executor, member);
      assert!(mailbox.resume(), "the member was suspended once");
      Mailbox::schedule(&mailbox);
      executor.run_until_idle();
      assert!(mailbox.suspend());
    });
  }

  /// Returns the stash of the watcher and leaves the queue as it is then.
  fn unstashes(&self) {
    self.with_executor(|executor| {
      let mailbox = Self::mailbox(executor, &self.watcher);
      let AcquireCell::Acquired(mut cell) = mailbox.acquire_cell_for_run() else {
        panic!("the cell of the watcher is there between steps");
      };
      let envelope = Envelope::without_recipient(Message::new(Unstash), self.target.clone());
      let outcome = executor.invoke(&mut cell, &mailbox, envelope);
      mailbox.put_back_cell(cell);
      assert!(matches!(outcome, Next::Continue));
      executor.run_until_idle();
    });
  }

  fn note(reached: &AtomicUsize, yes: bool) {
    reached.fetch_add(usize::from(yes), Ordering::Relaxed);
  }
}

impl State<NoticeDriver> for NoticeState {
  fn from_driver(driver: &NoticeDriver) -> Result<Self> {
    if driver.other_seen.received.load(Ordering::Relaxed) != 0 {
      return Err(io::Error::other("a member received the notice of another").into());
    }
    let state = driver.with_executor(|executor| {
      let mailbox = NoticeDriver::mailbox(executor, &driver.watcher);
      let stashed =
        mailbox.with_cell(|cell| !cell.stash().is_empty()).expect("the cell of the watcher is there between steps");
      Self {
        waiting: mailbox.number_of_messages(),
        watching: executor.is_watching(&driver.watcher, &driver.target),
        stopped: executor.is_actor_terminated(&driver.target),
        counted: executor.queued_notices.load(Ordering::Relaxed),
        stashed,
        received: driver.watcher_seen.received.load(Ordering::Relaxed),
      }
    });
    Ok(state)
  }
}

impl ReplayDriver for NoticeDriver {
  type State = NoticeState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let reached = Arc::clone(&self.reached);
    match step.action_taken() {
      | "init" => *self = Self::new(reached, pick_bool(step, "shared")?),
      | "startCountsShared" | "startCountsUnstash" => *self = Self::new(reached, true),
      | "startNeverCounts" => *self = Self::new(reached, false),
      | "watches" => self.with_executor(|executor| {
        executor.watch(&self.watcher, &self.target);
        executor.run_until_idle();
      }),
      | "sends" => {
        self.watcher.tell(1_u32, self.watcher.no_sender());
        self.system.run_until_idle();
      },
      | "targetStops" => {
        self.notice_waits = self.with_executor(|executor| {
          let watched = executor.is_watching(&self.watcher, &self.target);
          executor.stop(&self.target);
          executor.run_until_idle();
          watched
        });
        Self::note(&reached.counted, self.notice_waits && !self.shared);
      },
      | "watcherTakes" => {
        self.takes(&self.watcher);
        Self::note(&reached.received_from_team, self.notice_waits && self.shared);
        self.notice_waits = false;
      },
      | "watcherStashes" => {
        self.watcher_seen.stashes.store(true, Ordering::Relaxed);
        self.takes(&self.watcher);
        self.watcher_seen.stashes.store(false, Ordering::Relaxed);
        self.notice_waits = false;
        self.was_stashed = true;
      },
      | "unstashes" => {
        self.unstashes();
        self.notice_waits = true;
      },
      | "otherTakes" => {
        self.takes(&self.other);
        Self::note(&reached.lost, self.notice_waits);
        Self::note(&reached.lost_after_stash, self.notice_waits && self.was_stashed);
        self.notice_waits = false;
      },
      | "rests" => {},
      | other => return Err(io::Error::other(format!("unexpected notice action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for NoticeDriver {
  type State = NoticeState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn starts_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "init" || step.action_taken().starts_with("start")
}

/// Replays the walks that start with the action `init`.
fn config(init: &str) -> TestConfig<RunConfig> {
  TestConfig {
    test_name: format!("balancing_notice {init}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: Some(init.into()),
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.into(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn balancing_notice_replays() {
  finishes_within(dilated(DEADLINE), "the replay of balancing_notice", || {
    let driver = NoticeDriver::default();
    let reached = Arc::clone(&driver.reached);
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config("init")), driver)
      } else {
        run_test(driver, config("init"))
      }
    }
    .unwrap_or_else(|error| panic!("init: {error:#}"));
    for (count, what) in [
      (&reached.lost, "let another member take the notice"),
      (&reached.lost_after_stash, "let another member take a notice that was stashed"),
      (&reached.received_from_team, "let the watcher take its notice from the team"),
      (&reached.counted, "put a notice on the watcher's own queue"),
    ] {
      assert!(count.load(Ordering::Relaxed) > 0, "the traces never {what}");
    }
  });
}

/// The executor and the model differ on the count alone.
fn counts_differ(model: &NoticeState, real: &NoticeState) -> bool {
  model.counted != real.counted && NoticeState { counted: model.counted, ..real.clone() } == *model
}

// Negative controls: each start breaks one rule of the count, and the real
// executor must differ from the model on the count, at the step that decides it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn balancing_notice_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of balancing_notice", || {
    let mutants =
      [("startCountsShared", "targetStops"), ("startCountsUnstash", "unstashes"), ("startNeverCounts", "targetStops")];
    assert_all_rejected(mutants.map(|(init, at)| {
      let driver = NoticeDriver::default();
      rejected_as_named_with_start(init, driver, Some(at), counts_differ, starts_trace, Some(SAMPLES), |observed| {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config(init)), observed)
        } else {
          run_test(observed, config(init))
        }
      })
    }));
  });
}
