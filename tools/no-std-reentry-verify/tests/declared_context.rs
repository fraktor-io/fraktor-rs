// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! #689: the execution context a boundary names
//! (`ShardBoundary::reentry_context_id`).
//!
//! The boundary names each host thread as one context, and the host's model
//! of an interrupt as another (`support/host.rs`). Without `std` the system
//! tells the contexts apart by that name; with `std` it ignores the name and
//! tells threads apart itself (#688), so the tests that need the name are
//! `no_std` only.

mod support {
  pub mod host;
}

use std::{
  sync::{mpsc, Arc, Barrier},
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  actor::supervision::SupervisorStrategy,
  actor::{ActorContext, Props},
};
use no_std_reentry_verify::{compat, on_receive, recorder, system_declaring, Log};
use support::host::{context, outcome, panic_text, HANG_LIMIT};

/// Drives `system` with an actor that waits in `receive`, and returns what
/// a call from another thread made meanwhile.
fn call_from_another_thread_while_a_receive_waits(mut system: ActorSystem) -> String {
  let (verdict_sender, verdict) = mpsc::channel();
  thread::spawn(move || {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let weak = system.downgrade();
    let (in_receive, leave) = (entered.clone(), release.clone());
    let waiter = system.actor_of(on_receive(move |_context: &mut ActorContext<'_>| {
      in_receive.wait();
      leave.wait();
    }));
    system.run_until_idle();
    waiter.tell("wait", system.dead_letters());
    let caller = thread::spawn(move || {
      entered.wait();
      let seen = outcome(|| weak.run_one());
      release.wait();
      seen
    });
    system.run_until_idle();
    verdict_sender.send(caller.join().map_err(panic_text)).unwrap();
  });
  verdict.recv_timeout(HANG_LIMIT).expect("the call from another thread hung").expect("the caller panicked")
}

#[test]
fn same_context_reenters_from_receive() {
  let log = Log::default();
  let mut system = system_declaring("K689Same", context);
  let inner = system.actor_of(recorder("inner", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    inner.tell("go", context.self_ref());
    let seen = outcome(|| context.system().run_one());
    outer_log.push(format!("same context {seen}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["inner got go", "same context returned true"]);
}

#[test]
fn another_context_runs_concurrently_while_a_receive_runs() {
  assert_eq!(call_from_another_thread_while_a_receive_waits(system_declaring("K689Other", context)), "returned false");
}

/// #688's spawn, stop and watch from `receive`
/// (`crates/fraktor-actor/tests/system_reentry_test.rs`) on the declared
/// context: they take effect before the `receive` returns.
#[test]
fn spawn_and_stop_from_receive_take_effect_before_the_receive_returns() {
  let log = Log::default();
  let mut system = system_declaring("K689SpawnStop", context);
  let sibling = system.actor_of(recorder("sibling", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let parent = context.self_ref();
    let strategy = SupervisorStrategy::default_strategy();
    let first = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy.clone());
    let second = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy);
    outer_log.push(format!("spawn {} then {}", first.is_ok(), second.is_err()));
    system.watch(&parent, &sibling);
    sibling.tell("before stop", parent.clone());
    system.stop(&sibling);
    system.run_until_idle();
    outer_log.push(format!("sibling stopped {}", system.is_actor_terminated(&sibling)));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["spawn true then true", "sibling got before stop", "sibling stopped true"]);
}

/// #688's call through another system on the declared context: the second
/// system's `receive` drives the first system again, whose permit the same
/// context holds further out.
#[test]
fn reentry_through_another_system_reaches_the_first_system_again() {
  let log = Log::default();
  let mut first = system_declaring("K689First", context);
  let mut second = system_declaring("K689Second", context);
  let target = first.actor_of(recorder("target", &log));
  let first_weak = first.downgrade();
  let middle_log = log.clone();
  let middle = second.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    target.tell("from second", context.self_ref());
    let delivered = first_weak.run_one();
    middle_log.push(format!("second resumed after run_one {delivered}"));
  }));
  second.run_until_idle();
  let second_weak = second.downgrade();
  let outer_log = log.clone();
  let outer = first.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    middle.tell("go", context.self_ref());
    second_weak.run_until_idle();
    outer_log.push("first resumed");
  }));
  first.run_until_idle();
  outer.tell("go", first.dead_letters());
  first.run_until_idle();
  assert_eq!(log.entries(), ["target got from second", "second resumed after run_one true", "first resumed"]);
}

/// #688's end started from `receive` on the declared context: the system
/// ends once, after the `receive` returns, and its callback runs then.
#[test]
fn termination_started_from_receive_completes_once_after_the_receive_returns() {
  let log = Log::default();
  let mut system = system_declaring("K689Termination", context);
  let future = system.when_terminated();
  let callback_log = log.clone();
  let callback_future = future.clone();
  system
    .register_on_termination(move || {
      callback_log.push(format!("callback with future completed {}", callback_future.is_completed()));
    })
    .unwrap();
  let outer_log = log.clone();
  let outer_future = future.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let user_guardian = system.resolve_actor_ref(&context.self_ref().path().parent());
    system.stop(&user_guardian);
    system.run_until_idle();
    outer_log.push(format!("receive returns with future completed {}", outer_future.is_completed()));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["receive returns with future completed false", "callback with future completed false"]);
  assert!(future.is_completed());
}

/// Code written before the method still builds and keeps its meaning
/// (`src/compat.rs`).
#[test]
fn a_boundary_from_before_the_method_names_no_context() {
  let (own, traced, declared, _system) = compat::uses();
  assert_eq!((own, traced, declared), ("the boundary's own meaning", 42, None));
}
