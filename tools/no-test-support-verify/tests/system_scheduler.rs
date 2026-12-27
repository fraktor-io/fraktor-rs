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

//! The system scheduler runs in a build without `test-support` (#938).
//!
//! Before #931 stage S3 (#942), nothing advanced the scheduler of a system
//! outside `test-support`: `ActorSystem::advance_scheduler_tick` was the only
//! way in. A timer of `ActorContext::timers()` and work put on
//! `ActorSystem::scheduler()` went through it, so they never fired. This crate
//! sits outside the workspace, so `test-support` is not unified into it.

#![cfg(feature = "std")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const TIMER: Duration = Duration::from_millis(50);
const WAIT_LIMIT: Duration = Duration::from_secs(2);

/// Starts a single timer on `"start"`, and records its `"tick"`.
struct Ticker(Arc<AtomicBool>);

impl Actor for Ticker {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("start") => context.timers().start_single_timer("T", Message::new("tick"), TIMER)?,
      | Some("tick") => self.0.store(true, Ordering::SeqCst),
      | _ => {},
    };
    Ok(())
  }
}

/// Drives `system` the way an application does, by `run_one`, for at most
/// `WAIT_LIMIT` of real time, and returns whether `ticked` was set.
fn drive_until(system: &mut ActorSystem, ticked: &AtomicBool) -> bool {
  let deadline = Instant::now() + WAIT_LIMIT;
  while Instant::now() < deadline {
    if ticked.load(Ordering::SeqCst) {
      return true;
    }
    if !system.run_one() {
      thread::sleep(Duration::from_millis(1));
    }
  }
  ticked.load(Ordering::SeqCst)
}

#[test]
fn a_timer_of_the_actor_context_fires_without_test_support() {
  let mut system = ActorSystem::new("SystemScheduler", Arc::new(ChannelBoundary::new()));
  let ticked = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&ticked);
  let ticker = system.actor_of(Props::new(move || Ticker(Arc::clone(&seen))));
  system.run_until_idle();
  ticker.tell("start", system.dead_letters());
  assert!(drive_until(&mut system, &ticked), "the timer of {TIMER:?} fired within {WAIT_LIMIT:?} of real time");
}

#[test]
fn work_on_the_system_scheduler_runs_without_test_support() {
  let mut system = ActorSystem::new("SystemSchedulerWork", Arc::new(ChannelBoundary::new()));
  let ticked = Arc::new(AtomicBool::new(false));
  let seen = Arc::clone(&ticked);
  let ticker = system.actor_of(Props::new(move || Ticker(Arc::clone(&seen))));
  system.run_until_idle();
  system
    .scheduler()
    .schedule_once_message(TIMER, ticker, Message::new("tick"), system.dead_letters(), system.default_task_executor())
    .expect("the system scheduler accepts the message");
  assert!(drive_until(&mut system, &ticked), "the message scheduled {TIMER:?} ahead arrived within {WAIT_LIMIT:?}");
}
