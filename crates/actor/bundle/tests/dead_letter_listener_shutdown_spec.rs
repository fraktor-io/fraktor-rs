// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `org.apache.pekko.event.DeadLetterListenerShutdownSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala`, v2.0.0).
//!
//! The original waits on the threads of its system. Here the test drives the
//! system until nothing is left to do, so an absent log line needs no waiting time.

use std::any::TypeId;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown, Reason, ShutdownReasonOverride, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Info, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

const FIRST_PHASE: &str = "before-service-unbind";

struct RunningMsg;
struct ShutdownMsg;

/// The original's reason whose `terminate-actor-system` the settings turn off.
#[derive(Debug)]
struct NonTerminatingReason;

impl Reason for NonTerminatingReason {}

/// Forwards only what the dead letter listener logs, because a shutdown logs other lines too.
struct DeadLetterLogForwarder {
  target: ActorRef,
}

impl Actor for DeadLetterLogForwarder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<Info>().and_then(Info::message);
    if text.is_some_and(|text| text.contains("dead letters encountered")) {
      context.tell(&self.target, message);
    }
    Ok(())
  }
}

/// A task that holds the first phase of a shutdown until the test releases it.
#[derive(Default)]
struct Pause {
  reached: bool,
  released: bool,
  waker: Option<Waker>,
}

struct World {
  sys: ActorSystem,
  collector: TestProbe,
}

impl World {
  fn new(name: &str, log_during_shutdown: bool, shutdown: CoordinatedShutdownConfig) -> Self {
    let dead_letters =
      DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None).with_log_during_shutdown(log_during_shutdown);
    let shutdown = CoordinatedShutdownSettings::try_from(shutdown).expect("the settings do not contradict each other");
    let setup = ActorSystemSetup::empty().with_setup(dead_letters).with_setup(shutdown);
    let mut sys = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let collector = TestProbe::new(&mut sys);
    let target = collector.ref_handle();
    let forwarder = sys.actor_of(Props::new(move || DeadLetterLogForwarder { target: target.clone() }));
    assert!(sys.event_stream().subscribe(Some(forwarder), EventClass::of::<Info>()));
    sys.run_until_idle();
    Self { sys, collector }
  }

  fn publish_dead_letter<M: Send + Sync + 'static>(&mut self, message: M) {
    let dead_letters = self.sys.dead_letters();
    self.sys.event_stream().publish(DeadLetter::new(message, dead_letters.clone(), dead_letters));
    self.sys.run_until_idle();
  }

  #[track_caller]
  fn expect_log_naming(&mut self, message: &str) {
    let info = self.collector.expect_msg_type::<Info>();
    let text = info.message().expect("the listener writes a text");
    assert!(text.contains(message), "expected {message} in {text:?}");
  }

  /// Starts a shutdown with `trigger`, runs `during` while its first phase waits, and lets it end.
  fn while_paused_during_shutdown(&mut self, trigger: impl FnOnce(&ActorSystem), during: impl FnOnce(&mut Self)) {
    let pause = Arc::new(Mutex::new(Pause::default()));
    let held = Arc::clone(&pause);
    let task = move || {
      held.lock().unwrap().reached = true;
      poll_fn(move |context| {
        let mut pause = held.lock().unwrap();
        if pause.released {
          return Poll::Ready(Ok(()));
        }
        pause.waker = Some(context.waker().clone());
        Poll::Pending
      })
    };
    CoordinatedShutdown::get(&self.sys).add_task(FIRST_PHASE, "pause-for-test", task).expect("the phase is known");
    trigger(&self.sys);
    self.sys.run_until_idle();
    assert!(pause.lock().unwrap().reached, "the shutdown reaches its first phase");

    during(self);

    let waker = {
      let mut pause = pause.lock().unwrap();
      pause.released = true;
      pause.waker.take()
    };
    waker.expect("the task waits").wake();
    self.sys.run_until_idle();
  }

  /// The original's `TestKit.shutdownActorSystem`.
  fn shut_down(mut self) {
    drop(self.sys.terminate());
    self.sys.run_until_idle();
    assert!(self.sys.when_terminated().is_completed(), "the system ends");
  }
}

fn not_run_by_terminate() -> CoordinatedShutdownConfig {
  CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() }
}

// DeadLetterListener must "not log dead letters during shutdown when log-dead-letters-during-shutdown is off (#3256)"
#[test]
fn not_log_dead_letters_during_shutdown_when_log_dead_letters_during_shutdown_is_off() {
  let mut world = World::new("DeadLetterListenerShutdownSpec-off", false, CoordinatedShutdownConfig::default());

  world.publish_dead_letter(RunningMsg);
  world.expect_log_naming("RunningMsg");

  world.while_paused_during_shutdown(
    |sys| drop(sys.terminate()),
    |world| {
      world.publish_dead_letter(ShutdownMsg);
      world.collector.expect_no_message(Duration::ZERO);
    },
  );
  assert!(world.sys.when_terminated().is_completed(), "the shutdown ends the system");
}

// DeadLetterListener must "still log dead letters during shutdown when log-dead-letters-during-shutdown is on"
#[test]
fn still_log_dead_letters_during_shutdown_when_log_dead_letters_during_shutdown_is_on() {
  let mut world = World::new("DeadLetterListenerShutdownSpec-on", true, CoordinatedShutdownConfig::default());

  world.while_paused_during_shutdown(
    |sys| drop(sys.terminate()),
    |world| {
      world.publish_dead_letter(ShutdownMsg);
      world.expect_log_naming("ShutdownMsg");
    },
  );
  assert!(world.sys.when_terminated().is_completed(), "the shutdown ends the system");
}

// DeadLetterListener must "still log dead letters during a coordinated shutdown that does not terminate the system
// (#3256)"
#[test]
fn still_log_dead_letters_during_a_coordinated_shutdown_that_does_not_terminate_the_system() {
  let shutdown = CoordinatedShutdownConfig { terminate_actor_system: false, ..not_run_by_terminate() };
  let mut world = World::new("DeadLetterListenerShutdownSpec-nonterminating", false, shutdown);

  world.while_paused_during_shutdown(
    |sys| drop(CoordinatedShutdown::get(sys).run(UnknownReason)),
    |world| {
      world.publish_dead_letter(ShutdownMsg);
      world.expect_log_naming("ShutdownMsg");
    },
  );
  assert!(!world.sys.is_terminated(), "the run leaves the system alive");
  world.shut_down();
}

// DeadLetterListener must "still log dead letters when a shutdown reason overrides terminate-actor-system to off
// (#3256)"
#[test]
fn still_log_dead_letters_when_a_shutdown_reason_overrides_terminate_actor_system_to_off() {
  let mut shutdown = not_run_by_terminate();
  let keeps_the_system = ShutdownReasonOverride { terminate_actor_system: Some(false), ..Default::default() };
  shutdown.reason_overrides.insert(TypeId::of::<NonTerminatingReason>(), keeps_the_system);
  let mut world = World::new("DeadLetterListenerShutdownSpec-reason-override", false, shutdown);

  world.while_paused_during_shutdown(
    |sys| drop(CoordinatedShutdown::get(sys).run(NonTerminatingReason)),
    |world| {
      world.publish_dead_letter(ShutdownMsg);
      world.expect_log_naming("ShutdownMsg");
    },
  );

  // The reason of the ended run stays set, and logging goes on.
  world.publish_dead_letter(ShutdownMsg);
  world.expect_log_naming("ShutdownMsg");
  world.shut_down();
}
