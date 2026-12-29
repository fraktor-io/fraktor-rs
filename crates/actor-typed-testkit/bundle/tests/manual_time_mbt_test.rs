// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `manual_time_contract.qnt` on the real `ManualTime`.

// Replays the runs of crates/actor-typed-testkit/bundle/specs/interface/manual_time_contract.qnt on
// a real ActorTestKit configured with ManualTime (#574). The ticker starts
// its timer in its setup and tells the probe on every tick; `delivered`
// counts the ticks it handled, and `lastNoMessage` is whether the last
// expect_no_message_for returned instead of panicking.

use std::{
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, OnceLock,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime};
use serde::Deserialize;
use serde_json::from_str;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  delivered: usize,
  last_no_message: bool,
  ping_pending: bool,
  stop_queued: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug, PartialEq, Eq)]
struct Diverged {
  index: usize,
  action: String,
  model: Observed,
  actual: Observed,
}

#[derive(Clone, Debug, PartialEq)]
struct Tock;

#[derive(Clone, Debug)]
enum Command {
  Tick,
  Advance(Duration),
}

// Stop resending even if a regression drains the entire mailbox before advancing.
const PING_LIMIT: usize = 2048;

#[derive(Clone, Debug)]
enum BusyMessage {
  Ping,
  Stop,
}

struct Pinger {
  actor: ActorRef<BusyMessage>,
  at_deadline: Arc<OnceLock<usize>>,
}

struct Replay {
  kit: ActorTestKit,
  manual_time: ManualTime,
  probe: TestProbe<Tock>,
  ticker: Option<ActorRef<Command>>,
  pinger: Option<Pinger>,
  delivered: Arc<AtomicUsize>,
  taken: usize,
  last_no_message: bool,
}

impl Replay {
  fn new() -> Self {
    let kit = ActorTestKit::with_setup("ManualTimeMbt", ManualTime::config());
    let manual_time = ManualTime::from_system(kit.system());
    let probe = kit.create_test_probe::<Tock>();
    Self {
      kit,
      manual_time,
      probe,
      ticker: None,
      pinger: None,
      delivered: Arc::new(AtomicUsize::new(0)),
      taken: 0,
      last_no_message: true,
    }
  }

  fn spawn_ticker(&mut self, delay: Duration, repeats: bool) {
    let probe = self.probe.actor_ref().clone();
    let delivered = Arc::clone(&self.delivered);
    let manual_time = self.manual_time.clone();
    let ticker = self.kit.spawn(Behaviors::with_timers(move |timers| {
      if repeats {
        timers.start_timer_with_fixed_delay("tick", Command::Tick, delay).expect("the scheduler takes the timer");
      } else {
        timers.start_single_timer("tick", Command::Tick, delay).expect("the scheduler takes the timer");
      }
      let probe = probe.clone();
      let delivered = Arc::clone(&delivered);
      let manual_time = manual_time.clone();
      Behaviors::receive_message(move |command| {
        match command {
          | Command::Tick => {
            delivered.fetch_add(1, Ordering::SeqCst);
            probe.tell(Tock);
          },
          | Command::Advance(amount) => manual_time.time_passes(amount),
        }
        Behaviors::same()
      })
    }));
    self.ticker = Some(ticker);
  }

  fn spawn_pinger(&mut self, delay: Duration) {
    let scheduler = self.kit.system().scheduler();
    let executor = self.kit.system().execution_context();
    let probe = self.probe.actor_ref().clone();
    let delivered = Arc::clone(&self.delivered);
    let at_deadline = Arc::new(OnceLock::new());
    let snapshot = Arc::clone(&at_deadline);
    let actor = self.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<BusyMessage>| {
      let pings = Arc::new(AtomicUsize::new(0));
      let count = Arc::clone(&pings);
      let snapshot = Arc::clone(&snapshot);
      let target = ctx.self_ref();
      let task = Arc::new(FnSchedulerTask::new(move || {
        snapshot.set(count.load(Ordering::SeqCst)).expect("Stop fires once");
        target.tell(BusyMessage::Stop);
      }));
      let _scheduled = scheduler.schedule_once(delay, task, Arc::clone(&executor)).expect("schedule Stop");
      let probe = probe.clone();
      let delivered = Arc::clone(&delivered);
      Behaviors::receive(move |ctx: &mut dyn ActorContext<BusyMessage>, message| match message {
        | BusyMessage::Ping => {
          if pings.fetch_add(1, Ordering::SeqCst) + 1 < PING_LIMIT {
            ctx.self_ref().tell(BusyMessage::Ping);
          }
          Behaviors::same()
        },
        | BusyMessage::Stop => {
          delivered.fetch_add(1, Ordering::SeqCst);
          probe.tell(Tock);
          Behaviors::stopped()
        },
      })
    }));
    actor.tell(BusyMessage::Ping);
    self.pinger = Some(Pinger { actor, at_deadline });
  }

  fn step(&mut self, action: &str) {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| (name, args.trim_end_matches(')')));
    let args: Vec<&str> = args.split(',').map(str::trim).filter(|arg| !arg.is_empty()).collect();
    let millis = |index: usize| Duration::from_millis(args[index].parse().expect("a Quint amount is an integer"));
    match name {
      | "init" => {},
      | "spawnPinger" => {
        self.spawn_pinger(millis(0));
        return;
      },
      | "spawnTicker" => {
        // The start stays waiting in the system until the clock next moves.
        self.spawn_ticker(millis(0), args[1] == "true");
        return;
      },
      | "timePasses" => {
        self.manual_time.time_passes(millis(0));
        if self.pinger.is_some() {
          return;
        }
      },
      | "deliverStop" => {
        let pinger = self.pinger.take().expect("Stop targets the self-sending actor");
        self.probe.expect_terminated(&pinger.actor);
      },
      | "expectNoMessageFor" => {
        let manual_time = &self.manual_time;
        let probe = &self.probe;
        let outcome = catch_unwind(AssertUnwindSafe(|| manual_time.expect_no_message_for(millis(0), probe)));
        self.last_no_message = outcome.is_ok();
        if outcome.is_err() {
          self.taken += 1;
        }
      },
      | "timePassesFromActor" => {
        self.ticker.as_ref().expect("the ticker was spawned").tell(Command::Advance(millis(0)));
      },
      | _ => panic!("unmapped Quint action {action}"),
    }
    self.kit.system().classic().downgrade().run_until_idle();
    let waiting = self.delivered.load(Ordering::SeqCst) - self.taken;
    self.probe.receive_messages(waiting);
    self.taken += waiting;
  }

  fn observe(&self) -> Observed {
    Observed {
      delivered: self.delivered.load(Ordering::SeqCst),
      last_no_message: self.last_no_message,
      ping_pending: self.pinger.as_ref().is_some_and(|pinger| {
        // Before the deadline the initial Ping is queued. At the deadline
        // the actor must have processed a resend and queued another.
        pinger.at_deadline.get().is_none_or(|count| (2..PING_LIMIT).contains(count))
      }),
      stop_queued: self.pinger.as_ref().is_some_and(|pinger| pinger.at_deadline.get().is_some()),
    }
  }
}

fn runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  let runs: BTreeMap<String, Vec<Row>> = from_str(json).expect("the Quint fixture decodes");
  assert!(!runs.is_empty(), "Quint fixture has no runs");
  assert!(runs.values().all(|rows| rows.len() > 1), "Quint fixture contains a run with no transitions");
  runs
}

fn replay(rows: &[Row]) -> Result<(), Diverged> {
  let mut runner = Replay::new();
  let mut result = Ok(());
  for (index, row) in rows.iter().enumerate() {
    runner.step(&row.action);
    let actual = runner.observe();
    if actual != row.state {
      result = Err(Diverged { index, action: row.action.clone(), model: row.state, actual });
      break;
    }
  }
  runner.kit.shutdown_test_kit();
  result
}

fn assert_rejected(json: &str, positive: &str, steps: &[&str]) {
  let positive_runs = runs(positive);
  for (run, rows) in runs(json) {
    let positive_rows = positive_runs.get(&run).unwrap_or_else(|| panic!("{run}: missing original run"));
    assert_eq!(rows.len(), positive_rows.len(), "{run}: trace length changed");
    let (index, original) = rows
      .iter()
      .zip(positive_rows)
      .enumerate()
      .find(|(_, (mutant, original))| mutant.state != original.state)
      .map(|(index, (_, original))| (index, original))
      .unwrap_or_else(|| panic!("{run}: mutant trace matches original"));
    assert!(steps.contains(&original.action.as_str()), "{run}: mutant first differs at {}", original.action);
    let Err(divergence) = replay(&rows) else {
      panic!("{run}: the real ManualTime matched the mutant trace");
    };
    assert_eq!(
      divergence,
      Diverged { index, action: original.action.clone(), model: rows[index].state, actual: original.state },
      "{run}: unexpected replay divergence"
    );
  }
}

#[test]
fn manual_time_replays_positive_runs() {
  for (run, rows) in runs(include_str!("manual_time_traces.json")) {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

#[test]
fn manual_time_rejects_advancing_before_the_drain() {
  assert_rejected(
    include_str!("manual_time_advance_before_drain_traces.json"),
    include_str!("manual_time_traces.json"),
    &["timePasses(2)", "timePasses(1)", "timePasses(10)"],
  );
}

#[test]
fn manual_time_rejects_checking_before_delivery() {
  assert_rejected(
    include_str!("manual_time_checks_before_delivery_traces.json"),
    include_str!("manual_time_traces.json"),
    &["expectNoMessageFor(2)"],
  );
}
