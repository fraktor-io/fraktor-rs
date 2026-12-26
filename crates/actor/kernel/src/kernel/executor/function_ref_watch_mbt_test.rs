// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a function reference watches a target that may end at the same time
//! (#2520), and the replay of `specs/function_ref_watch.qnt` on a real
//! [`Executor`].
//!
//! The target is an actor or a function reference, in the same system or in
//! another one. Both systems have locks of [`SectionLocks`], so a thread of a test
//! can wait before and after every section. In the replay:
//!
//! - `note` starts a call of the owner of the reference on a thread of its own and
//!   lets it go on until the reference's own table has changed. The thread waits as
//!   soon as it has left that section, so it has sent nothing yet. `send` lets it come
//!   to its end.
//! - `askToEnd` is `ActorSystem::stop` of an actor.
//! - `runTarget` lets the dispatcher run the actor, or stops a target that is a
//!   function reference. If the target ends, its thread waits as soon as it has
//!   ended. `tell` lets it come to its end, or `rest` if nobody is to be told.
//!
//! `notices` counts the `Terminated` that the function of the reference got with the
//! flags of [`HANDED_ON`].

use alloc::{format, vec::Vec};
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{pooled_executor, HeldPool};
use super::*;
use crate::kernel::actor::FunctionRef;
use crate::kernel::tests::{
  assert_rejects_mutants_at, at_every_place, pick_bool, pick_value, run_mbt, step_by_step, SectionLocks, Steps,
  TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/function_ref_watch_impl.qnt";
const SEED: &str = "0x2520";
const SAMPLES: usize = 400;
const STEPS: usize = 12;

/// The flags that a function reference hands every notice on with
/// (`ActorRef.scala:879-880`): the existence is confirmed, and no address has
/// terminated.
const HANDED_ON: (bool, bool) = (true, false);

/// What the owner of the reference does with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Call {
  Watch,
  Unwatch,
  Stop,
}

/// What the reference watches, and where that lives.
#[derive(Clone, Copy, Debug)]
struct Kind {
  is_reference: bool,
  is_elsewhere: bool,
}

const KINDS: [Kind; 4] = [
  Kind { is_reference: false, is_elsewhere: false },
  Kind { is_reference: false, is_elsewhere: true },
  Kind { is_reference: true, is_elsewhere: false },
  Kind { is_reference: true, is_elsewhere: true },
];

/// A function reference and the target that it can watch.
struct Pair {
  executor: Arc<Executor>,
  watcher: FunctionRef,
  /// The system of the target.
  home: Arc<Executor>,
  target: ActorRef,
  /// Runs a target that is an actor.
  pool: HeldPool,
  /// The two flags of every `Terminated` that the reference got.
  told: Arc<Mutex<Vec<(bool, bool)>>>,
}

impl Pair {
  fn new(kind: Kind) -> Self {
    Self::with_watcher(kind, false)
  }

  fn new_system(kind: Kind) -> Self {
    Self::with_watcher(kind, true)
  }

  fn with_watcher(kind: Kind, system_watcher: bool) -> Self {
    let (locks, pool) = (Arc::new(SectionLocks::default()), HeldPool::default());
    let system = |name| {
      let factory = Arc::clone(&locks) as Arc<dyn LockFactory>;
      pooled_executor(name, &Arc::new(ChannelBoundary::new()), &pool, factory)
    };
    let executor = system("Watcher");
    let home = if kind.is_elsewhere { system("Target") } else { Arc::clone(&executor) };
    let target = if kind.is_reference {
      home.function_ref("target", |_: Option<&ActorRef>, _: Message| {})
    } else {
      home.try_spawn_user(Props::empty(), None).unwrap()
    };
    let parent = if system_watcher { None } else { Some(executor.try_spawn_user(Props::empty(), None).unwrap()) };
    while pool.run_next() {}
    let told = Arc::new(Mutex::new(Vec::new()));
    let (log, watched) = (Arc::clone(&told), target.clone());
    let watcher = match parent {
      | Some(parent) => executor.add_function_ref(&parent, move |_: Option<&ActorRef>, message: Message| {
        if let Some(ended) = message.downcast_ref::<Terminated>().filter(|ended| ended.target() == &watched) {
          log.lock().unwrap().push((ended.existence_confirmed(), ended.address_terminated()));
        }
      }),
      | None => FunctionRef::new(executor.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
        if let Some(ended) = message.downcast_ref::<Terminated>().filter(|ended| ended.target() == &watched) {
          log.lock().unwrap().push((ended.existence_confirmed(), ended.address_terminated()));
        }
      })),
    };
    Self { executor, watcher, home, target, pool, told }
  }

  fn call(&self, call: Call) -> impl FnOnce() + Send + 'static {
    let (executor, watcher, target) = (Arc::clone(&self.executor), self.watcher.clone(), self.target.clone());
    move || {
      Executor::lend(&executor, |executor| match call {
        | Call::Watch => drop(executor.function_ref_watch(&watcher, &target)),
        | Call::Unwatch => drop(executor.function_ref_unwatch(&watcher, &target)),
        | Call::Stop => executor.stop(&watcher.as_actor_ref()),
      });
    }
  }

  /// Asks the target to end. A function reference ends at once.
  fn ask_to_end(&self) -> impl FnOnce() + Send + 'static {
    let (home, target) = (Arc::clone(&self.home), self.target.clone());
    move || Executor::lend(&home, |home| home.stop(&target))
  }

  /// Runs the target until nothing waits for it.
  fn run(&self) -> impl FnOnce() + Send + 'static {
    let pool = self.pool.clone();
    move || while pool.run_next() {}
  }

  fn end(&self) -> impl FnOnce() + Send + 'static {
    let (ask, run) = (self.ask_to_end(), self.run());
    move || {
      ask();
      run();
    }
  }

  /// Returns what the reference got once nothing is left to do.
  fn told(&self) -> Vec<(bool, bool)> {
    self.run()();
    self.told.lock().unwrap().clone()
  }

  /// Returns whether the target is in the table of the reference.
  fn is_watching(&self) -> bool {
    self.executor.function_ref_is_watching(&self.watcher, &self.target)
  }

  /// Returns whether the reference is in the table of the target, which is not in
  /// its run.
  fn is_listed(&self) -> bool {
    let watcher = self.watcher.as_actor_ref();
    let Some(mailbox) = self.target.mailbox_endpoint() else {
      return self.target.function_ref_state().is_some_and(|state| state.is_watched_by(&watcher));
    };
    let AcquireCell::Acquired(mut cell) = mailbox.acquire_cell_for_run() else {
      return false;
    };
    let listed = cell.death_watch_mut().remove_watched_by(&watcher.watch_key());
    let is_listed = listed.is_some();
    if let Some(listed) = listed {
      drop(cell.death_watch_mut().insert_watched_by(listed.watch_key(), listed));
    }
    mailbox.put_back_cell(cell);
    is_listed
  }

  fn has_ended(&self) -> bool {
    match self.target.mailbox_endpoint() {
      | Some(mailbox) => mailbox.is_closed(),
      | None => !self.target.function_ref_state().is_some_and(|state| state.is_live()),
    }
  }
}

#[test]
fn a_target_that_ends_inside_a_watch_gives_one_notice() {
  for kind in KINDS {
    at_every_place(|place| {
      let pair = Pair::new(kind);
      let is_inside = step_by_step(pair.call(Call::Watch)).run_around(place, pair.end());
      assert_eq!(pair.told(), [HANDED_ON], "{kind:?}: the target ends at place {place} of the watch");
      is_inside
    });
  }
}

#[test]
fn a_watch_inside_the_end_of_its_target_gets_one_notice() {
  for kind in KINDS {
    at_every_place(|place| {
      let pair = Pair::new(kind);
      let is_inside = step_by_step(pair.end()).run_around(place, pair.call(Call::Watch));
      assert_eq!(pair.told(), [HANDED_ON], "{kind:?}: the watch comes at place {place} of the end");
      is_inside
    });
  }
}

/// The target may still tell a reference that takes its watch back while the target
/// ends.
#[test]
fn a_target_that_ends_after_an_unwatch_gives_no_notice() {
  for kind in KINDS {
    at_every_place(|place| {
      let pair = Pair::new(kind);
      pair.call(Call::Watch)();
      let is_inside = step_by_step(pair.call(Call::Unwatch)).run_around(place, pair.end());
      let (told, limit) = (pair.told().len(), usize::from(is_inside));
      assert!(told <= limit, "{kind:?}: the target ends at place {place} of the unwatch, told {told}");
      is_inside
    });
  }
}

#[test]
fn the_last_of_several_calls_counts() {
  for kind in KINDS {
    let pair = Pair::new(kind);
    for call in [Call::Watch, Call::Unwatch, Call::Watch] {
      pair.call(call)();
    }
    assert_eq!(pair.told(), [], "{kind:?}: the target has not ended");
    assert!(pair.is_listed(), "{kind:?}: the target handles the calls in their order");
    pair.end()();
    assert_eq!(pair.told(), [HANDED_ON], "{kind:?}");
  }
}

/// `ActorSystem::watch` can make a reference watch a target too. Both watches have
/// one row in the table of the target.
#[test]
fn a_reference_that_stops_leaves_the_table_of_its_target() {
  for kind in KINDS {
    for is_watched_from_outside in [false, true] {
      let pair = Pair::new_system(kind);
      if is_watched_from_outside {
        pair.executor.watch(&pair.watcher.as_actor_ref(), &pair.target);
      }
      pair.call(Call::Watch)();
      pair.call(Call::Stop)();
      pair.run()();
      assert!(
        !pair.is_listed(),
        "{kind:?}, watched from outside {is_watched_from_outside}: the target handled the stop"
      );
      pair.end()();
      assert_eq!(pair.told(), [], "{kind:?}: a reference that has stopped hears nothing");
    }
  }
}

#[test]
fn a_reference_that_watches_twice_hears_once_until_both_watches_are_over() {
  let own: fn(&Pair) = |pair| pair.call(Call::Unwatch)();
  let outside: fn(&Pair) = |pair| pair.executor.unwatch(&pair.watcher.as_actor_ref(), &pair.target);
  for kind in KINDS {
    for (ends, notices) in [(vec![], 1), (vec![own], 1), (vec![outside], 1), (vec![own, outside], 0)] {
      let pair = Pair::new_system(kind);
      pair.executor.watch(&pair.watcher.as_actor_ref(), &pair.target);
      pair.call(Call::Watch)();
      pair.run()();
      ends.iter().for_each(|end| end(&pair));
      pair.run()();
      assert_eq!(pair.is_listed(), notices == 1, "{kind:?}: {} of two watches are over", ends.len());
      pair.end()();
      assert_eq!(pair.told().len(), notices, "{kind:?}: {} of two watches are over", ends.len());
    }
  }
}

/// What both watches of a reference send reaches the target in the order of the calls.
#[test]
fn a_watch_from_outside_keeps_its_place_among_the_calls_of_the_reference() {
  let own: fn(&Pair) = |pair| pair.call(Call::Watch)();
  let own_ends: fn(&Pair) = |pair| pair.call(Call::Unwatch)();
  let outside: fn(&Pair) = |pair| pair.executor.watch(&pair.watcher.as_actor_ref(), &pair.target);
  let outside_ends: fn(&Pair) = |pair| pair.executor.unwatch(&pair.watcher.as_actor_ref(), &pair.target);
  for kind in KINDS {
    for (calls, notices) in [(vec![own, own_ends, outside], 1), (vec![outside, own, own_ends, outside_ends], 0)] {
      let pair = Pair::new_system(kind);
      calls.iter().for_each(|call| call(&pair));
      pair.run()();
      assert_eq!(pair.is_listed(), notices == 1, "{kind:?}: the target has handled {} calls", calls.len());
      pair.end()();
      assert_eq!(pair.told().len(), notices, "{kind:?}: the target ended after {} calls", calls.len());
    }
  }
}

/// A reference that watches itself is on no list. Its `Unwatch` comes back to it and
/// changes nothing, also when it has ended (`ActorRef.scala:985-988`, `:1019-1024`).
#[test]
fn a_reference_that_watches_itself_hears_nothing() {
  let own: fn(&Executor, &ActorRef) = |executor, itself| {
    executor.function_ref_unwatch(&FunctionRef::new(itself.clone()), itself);
  };
  let outside: fn(&Executor, &ActorRef) = |executor, itself| executor.unwatch(itself, itself);
  for unwatch in [own, outside] {
    let (pool, heard) = (HeldPool::default(), Arc::new(AtomicUsize::new(0)));
    let factory = Arc::new(SectionLocks::default());
    let executor = pooled_executor("Itself", &Arc::new(ChannelBoundary::new()), &pool, factory);
    let counted = Arc::clone(&heard);
    let itself = executor.function_ref("itself", move |_: Option<&ActorRef>, _: Message| {
      counted.fetch_add(1, Ordering::SeqCst);
    });
    executor.function_ref_watch(&FunctionRef::new(itself.clone()), &itself);
    unwatch(&executor, &itself);
    executor.function_ref_watch(&FunctionRef::new(itself.clone()), &itself);
    executor.stop(&itself);
    unwatch(&executor, &itself);
    assert_eq!(heard.load(Ordering::SeqCst), 0, "a reference is not told its own end");
  }
}

/// The function of the reference holds the target, and the table of the target
/// holds the reference, until the target has handled the `Unwatch`.
#[test]
fn a_reference_that_has_ended_is_not_kept_by_its_target() {
  for kind in KINDS {
    for ends_with_its_system in [false, true] {
      let pair = Pair::new(kind);
      pair.call(Call::Watch)();
      pair.run()();
      assert!(pair.is_listed(), "{kind:?}: the target has handled the watch");
      if ends_with_its_system {
        pair.executor.force_release();
      } else {
        pair.call(Call::Stop)();
      }
      pair.run()();
      let Pair { watcher, told, home, target, .. } = pair;
      drop(watcher);
      let holders = Arc::strong_count(&told) - 1;
      assert_eq!(holders, 0, "{kind:?}: the function is left, its system has ended {ends_with_its_system}");
      drop((home, target));
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct TargetState {
  listed: bool,
  ended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
  watching: bool,
  target: TargetState,
  notices: usize,
}

struct Replay {
  pair: Pair,
  calls: VecDeque<Call>,
  /// The call that the owner of the reference is in.
  owner: Option<Steps>,
  /// The end of the target.
  end: Option<Steps>,
}

impl Replay {
  fn new(kind: Kind, calls: Vec<Call>) -> Self {
    Self { pair: Pair::new(kind), calls: calls.into(), owner: None, end: None }
  }

  /// Starts the next call and lets it change the reference's own table.
  fn note(&mut self) {
    let call = self.calls.pop_front().expect("the model has a call left");
    let was_watching = self.pair.is_watching();
    let was_live = self.pair.executor.is_live(&self.pair.watcher.as_actor_ref());
    let mut owner = step_by_step(self.pair.call(call));
    while self.pair.is_watching() == was_watching
      && self.pair.executor.is_live(&self.pair.watcher.as_actor_ref()) == was_live
      && owner.next()
    {}
    self.owner = Some(owner);
  }

  /// Lets the target handle what waits for it, until it has ended.
  fn run_target(&mut self) {
    let is_actor = self.pair.target.mailbox_endpoint().is_some();
    let mut end = if is_actor { step_by_step(self.pair.run()) } else { step_by_step(self.pair.ask_to_end()) };
    while !self.pair.has_ended() && end.next() {}
    self.end = Some(end);
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    let pair = &replay.pair;
    let target = TargetState { listed: pair.is_listed(), ended: pair.has_ended() };
    let notices = pair.told.lock().unwrap().iter().filter(|&&flags| flags == HANDED_ON).count();
    Ok(Self { watching: pair.is_watching(), target, notices })
  }
}

impl ReplayDriver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "init" => {
        let kind = Kind { is_reference: pick_bool(step, "reference")?, is_elsewhere: pick_bool(step, "elsewhere")? };
        *self = Self::new(kind, pick_value(step, "program")?);
      },
      | "note" => self.note(),
      | "send" => self.owner.take().expect("a call has begun").finish(),
      | "askToEnd" => self.pair.ask_to_end()(),
      | "runTarget" => self.run_target(),
      | "tell" => self.end.take().expect("the target has ended").finish(),
      | "rest" => {
        if let Some(end) = self.end.take() {
          end.finish();
        }
      },
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// What a replay is before its first step.
fn nobody() -> Replay {
  Replay::new(KINDS[0], Vec::new())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_watch_matches_quint_spec() {
  run_mbt("function_ref_watch_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

/// How the model lets an actor handle its queue, and a target end.
const RUN: &str = "messages.foldl(target, (state, message) => state.handle(message))";

/// Each mutant breaks one rule at one place, so every trace that shows it differs
/// first after the same action.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_watch_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "function_ref_watch_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "a-live-actor-gets-no-watch",
          from: "queue' = if (waits) queue.append(message) else queue",
          to: "queue' = if (waits and message != AddWatcher) queue.append(message) else queue",
          differs: |model, rust| model.notices < rust.notices,
        },
        "rest",
      ),
      (
        Mutant {
          name: "the-end-drops-what-waits",
          from: "| AddWatcher => if (state.ended) state.with(\"owes\", state.owes + 1)",
          to: "| AddWatcher => if (state.ended) state",
          differs: |model, rust| model.notices < rust.notices,
        },
        "rest",
      ),
      (
        Mutant {
          name: "an-ended-target-does-not-answer",
          from: "if (target.ended and message == AddWatcher and isLive) 1 else 0",
          to: "0",
          differs: |model, rust| model.notices < rust.notices,
        },
        "send",
      ),
      (
        Mutant {
          name: "a-reference-ignores-an-unwatch",
          from: "target' = if (waits or target.ended) target",
          to: "target' = if (waits or target.ended or message == RemWatcher) target",
          differs: |model, rust| model.target.listed && !rust.target.listed,
        },
        "send",
      ),
      (
        Mutant {
          name: "a-live-actor-ignores-an-unwatch",
          from: RUN,
          to: "messages.foldl(target, (state, message) => if (message == RemWatcher and not(isAsked)) state else state.handle(message))",
          differs: |model, rust| model.target.listed && !rust.target.listed,
        },
        "runTarget",
      ),
      (
        Mutant {
          name: "an-ending-actor-ignores-an-unwatch",
          from: RUN,
          to: "messages.foldl(target, (state, message) => if (message == RemWatcher and isAsked) state else state.handle(message))",
          differs: |model, rust| model.notices > rust.notices,
        },
        "tell",
      ),
      (
        Mutant {
          name: "the-end-tells-whoever-has-noted-the-target",
          from: "messages.foldl(target,",
          to: "messages.foldl(target.with(\"listed\", target.listed or watching),",
          differs: |model, rust| model.notices > rust.notices,
        },
        "tell",
      ),
      (
        Mutant {
          name: "a-reference-that-has-stopped-is-told",
          from: "notices' = notices + (if (isLive) target.owes else 0)",
          to: "notices' = notices + target.owes",
          differs: |model, rust| model.notices > rust.notices,
        },
        "tell",
      ),
    ],
    nobody,
  );
}
