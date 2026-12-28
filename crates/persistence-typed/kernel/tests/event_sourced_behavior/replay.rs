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

//! Compare two live aggregates on independent held journal plugins.
use crate::effector::{
  persistence_setup, run_until_idle, test_kit_with_setup, Answer, Event, HeldJournal, IdAdapter, TestKit,
};
use crate::effector::{system_on_threads, PATIENCE};
use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  eventstream::{DeadLetter, EventStream},
  stash::StashBuffer,
};
use fraktor_persistence_kernel::{extension::PluginSettings, journal::AsyncWriteJournal};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector, EventSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};
use std::{
  collections::VecDeque,
  marker::PhantomData,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_bridge_contract.qnt";

#[derive(Clone, Copy)]
enum Command {
  Hold(u64),
  Write,
  Release,
  WriteHead,
  Newer,
  StopDrain,
  Read,
  Stop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Counter {
  value: u64,
  seq_nr: u64,
}

#[derive(Debug, Default)]
struct Notes {
  current: Counter,
  reads: usize,
  releasing: bool,
  failed: bool,
  queued: VecDeque<u64>,
  order: u64,
  reply: u64,
  callback: u64,
  dead: u64,
}
type Log = Arc<Mutex<Notes>>;

impl Notes {
  fn record(&mut self, s: u64, seq_nr: u64) {
    self.current = Counter { value: s, seq_nr };
    self.reads += 1;
  }
  fn hold(&mut self, i: u64) {
    self.queued.push_back(i);
  }
  fn take_head(&mut self) -> Event {
    assert_eq!(self.queued.pop_front(), Some(1), "first released command");
    Event(1, PhantomData)
  }
  fn newer(&mut self) {
    self.order = self.order * 10 + 3;
  }
  fn drain(&mut self, i: u64) {
    self.order = self.order * 10 + i;
    assert_eq!(self.queued.pop_front(), Some(i), "unstashed command");
  }
}

fn backoff() -> Duration {
  dilated(Duration::from_millis(50))
}

fn config(id: &str, log: Log) -> EventSourcedEffectorConfig<u64, Event> {
  EventSourcedEffectorConfig::new(id, || 0, |s, e: &Event| s + e.0, IdAdapter)
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(backoff(), backoff(), 0.0))
    .with_signal_handler(move |_, signal| {
      match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistFailed(_)) => log.lock().unwrap().failed = true,
        | EffectorSignal::Actor(Signal::PostStop) => log.lock().unwrap().queued.clear(),
        | _ => return Ok(false),
      }
      Ok(true)
    })
}
fn batch() -> Vec<Event> {
  vec![Event(1, PhantomData), Event(2, PhantomData)]
}

fn bridge(log: Log, reply: ActorRef<u64>) -> Behavior<Command> {
  EventSourcedBehavior::from_config(
    config("bridge", log.clone()),
    move |s, m: &Command, handle| -> Effect<Event, u64> {
      let out = log.clone();
      match *m {
        | Command::Hold(n) if *s == 0 && !out.lock().unwrap().releasing => {
          out.lock().unwrap().hold(n);
          Effect::stash().into()
        },
        | Command::Hold(1) if *s == 0 => {
          Effect::persist(out.lock().unwrap().take_head()).then_reply(reply.clone(), |s| *s).into()
        },
        | Command::WriteHead => {
          out.lock().unwrap().releasing = true;
          Effect::unstash_all()
        },
        | Command::Newer => Effect::none().then_run(move |_| out.lock().unwrap().newer()).into(),
        | Command::StopDrain => Effect::reply(reply.clone(), 9).then_unstash_all().then_stop().into(),
        | Command::Hold(n) => Effect::none().then_run(move |_| out.lock().unwrap().drain(n)).into(),
        | Command::Write => Effect::persist_all(batch()).then_reply(reply.clone(), |s| *s).into(),
        | Command::Read => {
          out.lock().unwrap().record(*s, EventSourcedBehavior::last_sequence_number(handle));
          Effect::none().into()
        },
        | Command::Release => Effect::unstash_all(),
        | Command::Stop => Effect::none().then_run(move |s| out.lock().unwrap().callback = *s).then_stop().into(),
      }
    },
  )
  .into_behavior()
}

fn direct(log: Log, reply: ActorRef<u64>) -> Behavior<Command> {
  let cfg = config("direct", log.clone()).with_journal_plugin(PersistencePluginId::new("second").unwrap());
  let held = StashBuffer::new(2);
  EventSourcedEffector::behavior(cfg, move |ctx, _, handle| {
    let stash = held.clone();
    let out = log.clone();
    let reply = reply.clone();
    let running = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, m| {
      let value = handle.with_state(|s| *s)?;
      match m {
        | Command::Hold(i) if value == 0 && !out.lock().unwrap().releasing => {
          stash.try_stash(m)?;
          out.lock().unwrap().hold(i);
        },
        | Command::Hold(1) if value == 0 => {
          let event = out.lock().unwrap().take_head();
          let post = handle.clone();
          let to = reply.clone();
          return handle.persist_event(ctx, event, move |_, _| {
            post.with_state(|s| to.tell(*s))?;
            Ok(Behaviors::same())
          });
        },
        | Command::WriteHead => {
          out.lock().unwrap().releasing = true;
          return stash.try_unstash_all(ctx, Behaviors::same());
        },
        | Command::Newer => out.lock().unwrap().newer(),
        | Command::StopDrain => {
          reply.tell(9);
          return stash.try_unstash_all(ctx, Behaviors::stopped());
        },
        | Command::Hold(i) => out.lock().unwrap().drain(i),
        | Command::Read => out.lock().unwrap().record(value, handle.last_sequence_nr()),
        | Command::Write => {
          let post = handle.clone();
          let to = reply.clone();
          return handle.persist_events(ctx, batch(), move |_, _| {
            post.with_state(|s| to.tell(*s))?;
            Ok(Behaviors::same())
          });
        },
        | Command::Release => return stash.try_unstash_all(ctx, Behaviors::same()),
        | Command::Stop => {
          out.lock().unwrap().callback = value;
          return Ok(Behaviors::stopped());
        },
      }
      Ok(Behaviors::same())
    });
    // This trace leaves exactly one pending user command when the first write fails.
    held.try_unstash_all(ctx, running)
  })
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Ready,
  FirstHeld,
  BothHeld,
  Writing,
  Committed,
  Drained,
  Ended,
  WritingHead,
  Recovering,
  Resumed,
  StoppedDrain,
  DrainedBeforeStop,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  bridge: Counter,
  effector: Counter,
  queued: u64,
  reply: u64,
  order: u64,
  callback: u64,
  dead: u64,
}

struct Pair {
  kit: TestKit,
  actors: [ActorRef<Command>; 2],
  journals: [HeldJournal; 2],
  logs: [Log; 2],
  threads: bool,
}

impl Pair {
  fn start(threads: bool) -> Self {
    let journals = [HeldJournal::default(), HeldJournal::default()];
    let other = journals[1].clone();
    let plugin = PluginSettings::new(move |_, _| {
      let store = other.clone();
      Ok(AsyncWriteJournal::props(move || store.clone()))
    });
    let plugins = persistence_setup(&journals[0]).with_plugin("second", plugin);
    let kit = if threads {
      ActorTestKit::from_system(system_on_threads(Behaviors::empty(), "BridgePool", plugins))
    } else {
      test_kit_with_setup("BridgeReplay", ManualTime::config().with_setup(plugins))
    };
    let logs = [Log::default(), Log::default()];
    let probes = [(0, "firstProbe"), (1, "secondProbe")].map(|(index, name)| {
      let log = logs[index].clone();
      kit
        .system()
        .system_actor_of(
          Behaviors::receive_message(move |v| {
            log.lock().unwrap().reply += v;
            Behaviors::same()
          }),
          name,
        )
        .unwrap()
    });
    let actors = [
      kit.system().system_actor_of(bridge(logs[0].clone(), probes[0].clone()), "bridge").unwrap(),
      kit.system().system_actor_of(direct(logs[1].clone(), probes[1].clone()), "direct").unwrap(),
    ];
    let pair = Self { kit, actors, journals, logs, threads };
    pair.observe_dead_letters();
    pair.wait(|| pair.pending());
    pair.confirm();
    pair.read();
    pair
  }
  fn observe_dead_letters(&self) {
    let recipients = self.actors.each_ref().map(|actor| actor.to_classic().unwrap());
    let logs = self.logs.clone();
    let listener = self
      .kit
      .system()
      .system_actor_of(
        Behaviors::receive_message(move |letter: DeadLetter| {
          if let Some(Command::Hold(n)) = letter.with_message(|m: &Command| *m) {
            let index = recipients.iter().position(|a| a == letter.recipient()).expect("aggregate recipient");
            let mut log = logs[index].lock().unwrap();
            log.dead = log.dead * 10 + n;
          }
          Behaviors::same()
        }),
        "letters",
      )
      .unwrap();
    self.kit.system().event_stream().tell(EventStream::subscribe(listener));
  }
  fn fail_write(&self) {
    for journal in &self.journals {
      journal.answer(Answer::Fail);
    }
    if !self.threads {
      run_until_idle(&self.kit);
      ManualTime::from_system(self.kit.system()).time_passes(backoff() * 2);
    }
    self.wait(|| self.pending());
  }
  fn pending(&self) -> bool {
    self.journals.iter().all(HeldJournal::is_waiting)
  }
  fn wait(&self, ready: impl Fn() -> bool) {
    if !self.threads {
      run_until_idle(&self.kit);
    }
    let deadline = Instant::now() + dilated(PATIENCE);
    while !ready() {
      assert!(self.threads && Instant::now() < deadline, "actor observation did not arrive");
      thread::yield_now();
    }
  }
  fn send(&self, c: Command) {
    for actor in &self.actors {
      actor.tell(c);
    }
  }
  fn confirm(&self) {
    for journal in &self.journals {
      journal.answer(Answer::Accept);
    }
  }
  fn read(&self) {
    let count = self.logs[0].lock().unwrap().reads + 1;
    self.send(Command::Read);
    self.wait(|| self.logs.iter().all(|log| log.lock().unwrap().reads == count));
  }
  fn ended(&self) -> bool {
    self.actors.iter().all(|a| self.kit.system().classic().is_actor_terminated(&a.to_classic().unwrap()))
  }
}

impl ItfReplayDriver for Pair {
  type State = Seen;
  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }
  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Start" => return Ok(()),
      | "HoldOne" => self.send(Command::Hold(1)),
      | "HoldTwo" => self.send(Command::Hold(2)),
      | "WriteHead" => {
        self.send(Command::WriteHead);
        self.wait(|| self.pending());
        return Ok(());
      },
      | "FailWrite" => {
        self.fail_write();
        return Ok(());
      },
      | "Recover" => {
        self.send(Command::Newer);
        self.confirm();
      },
      | "PoisonRecovery" => {
        // The reference actor queues an explicit graceful stop behind its user turns.
        // The bridge must give a poison pill during recovery the same priority.
        self.actors[0].unsafe_upcast::<PoisonPill>().tell(PoisonPill);
        self.actors[1].tell(Command::Stop);
        if !self.threads {
          run_until_idle(&self.kit);
        }
        self.confirm();
        self.wait(|| self.ended());
        return Ok(());
      },
      | "StopDrain" => {
        self.send(Command::StopDrain);
        self.wait(|| {
          self.ended()
            && self.logs.iter().all(|log| {
              let seen = log.lock().unwrap();
              seen.reply != 0 && seen.dead != 0
            })
        });
        return Ok(());
      },
      | "Persist" => {
        self.send(Command::Write);
        self.wait(|| self.pending());
        return Ok(());
      },
      | "Confirm" => {
        self.confirm();
        self.wait(|| self.logs.iter().all(|log| log.lock().unwrap().reply != 0));
      },
      | "Release" => self.send(Command::Release),
      | "Stop" => {
        self.send(Command::Stop);
        self.wait(|| self.ended());
        return Ok(());
      },
      | action => panic!("unknown action {action}"),
    }
    self.read();
    Ok(())
  }
  fn observe_state(&self) -> Result<Seen> {
    let a = self.logs[0].lock().unwrap();
    let b = self.logs[1].lock().unwrap();
    assert_eq!((&a.queued, a.order, a.reply, a.callback), (&b.queued, b.order, b.reply, b.callback));
    assert_eq!(self.journals[0].stored_ids(), self.journals[1].stored_ids());
    assert_eq!(a.dead, b.dead, "dead-lettered user commands");
    let phase = if self.ended() && a.dead != 0 {
      Phase::StoppedDrain
    } else if self.ended() && a.failed {
      Phase::DrainedBeforeStop
    } else if self.ended() {
      Phase::Ended
    } else if a.failed {
      if self.pending() {
        Phase::Recovering
      } else {
        Phase::Resumed
      }
    } else if self.pending() && a.releasing {
      Phase::WritingHead
    } else if self.pending() {
      Phase::Writing
    } else if a.order != 0 {
      Phase::Drained
    } else if a.reply != 0 {
      Phase::Committed
    } else if a.queued.len() == 2 {
      Phase::BothHeld
    } else if !a.queued.is_empty() {
      Phase::FirstHeld
    } else {
      Phase::Ready
    };
    Ok(Seen {
      phase,
      bridge: a.current,
      effector: b.current,
      queued: a.queued.iter().fold(0, |n, i| n * 10 + i),
      reply: a.reply,
      order: a.order,
      callback: a.callback,
      dead: a.dead,
    })
  }
}

impl Driver for Pair {
  type State = Seen;
  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }
  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}
impl ReplayDriver for Pair {}
impl State<Pair> for Seen {
  fn from_driver(driver: &Pair) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn bridge_matches_effector() {
  replay_mbt(SPEC, &[("bridgeTest", 7), ("restartTest", 6), ("stopDrainTest", 4), ("poisonTest", 6)], || {
    Pair::start(false)
  });
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn dispatcher_matches_effector() {
  replay_mbt(SPEC, &[("bridgeTest", 7), ("restartTest", 6), ("stopDrainTest", 4), ("poisonTest", 6)], || {
    Pair::start(true)
  });
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn rejects_broken_effects() {
  let mutants = [
    Mutant {
      name: "BugEarlyReply",
      run: "bridgeTest",
      edits: &[("phase: Writing }", "phase: Writing, reply: 3 }")],
      violates: ("sideEffectsRunStrictlyAfterPersist", "persist"),
      diverges: "bridgeTest step 3 Persist.reply: expected 3, got 0",
    },
    Mutant {
      name: "BugSkipDrain",
      run: "bridgeTest",
      edits: &[("order: state.queued,", "order: 0,")],
      violates: ("stashUnstashParity", "release"),
      diverges: "bridgeTest step 5 Release.order: expected 0, got 12",
    },
    Mutant {
      name: "BugSkipCallback",
      run: "bridgeTest",
      edits: &[("callback: state.bridge.value", "callback: 0")],
      violates: ("stopTerminatesAfterCallbacks", "stop"),
      diverges: "bridgeTest step 6 Stop.callback: expected 0, got 3",
    },
    Mutant {
      name: "BugLostTail",
      run: "restartTest",
      edits: &[("order: state.queued * 10 + 3", "order: 3")],
      violates: ("resumedInOrder", "recover"),
      diverges: "restartTest step 5 Recover.order: expected 3, got 23",
    },
    Mutant {
      name: "BugSkipStoppedHead",
      run: "stopDrainTest",
      edits: &[("dead: state.queued / 10", "dead: 0")],
      violates: ("stoppedDrainReportsHead", "stopDrain"),
      diverges: "stopDrainTest step 3 StopDrain.dead: expected 0, got 1",
    },
    Mutant {
      name: "BugPoisonSkipsTail",
      run: "poisonTest",
      edits: &[("order: state.queued + state.order", "order: 0")],
      violates: ("poisonWaitsForTail", "poisonRecovery"),
      diverges: "poisonTest step 5 PoisonRecovery.order: expected 0, got 2",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || Pair::start(false));
}
