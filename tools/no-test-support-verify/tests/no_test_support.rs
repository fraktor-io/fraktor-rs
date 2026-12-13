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

//! Runtime regression tests for issue #440 without `test-support` enabled by default.
//!
//! Run without `test-support` (`cargo test --manifest-path tools/no-test-support-verify/Cargo.toml`)
//! for R2/R3, and compare against `--features with-test-support` for R4 parity.

#![cfg(feature = "std")]

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_path::ActorPath,
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{Actor, ActorContext, Props},
  message::Message,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("log lock").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("log lock").clone()
  }
}

struct TargetActor;

impl Actor for TargetActor {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

struct SystemProbeActor {
  target_path: ActorPath,
  observed: Arc<Mutex<Option<(ActorRef, ActorRef)>>>,
}

impl Actor for SystemProbeActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"probe") {
      let weak = context.system();
      let dead_letters = weak.dead_letters();
      let resolved = weak.resolve_actor_ref(&self.target_path);
      *self.observed.lock().expect("observed lock") = Some((dead_letters, resolved));
    };
    Ok(())
  }
}

struct RegistersInPostStop {
  name: &'static str,
  log: Log,
  registration_ok: Arc<AtomicBool>,
}

impl Actor for RegistersInPostStop {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> Result<(), ActorError> {
    self.log.push(format!("post_stop:{}", self.name));
    let log = self.log.clone();
    let label = format!("cb:from_post_stop:{}", self.name);
    let ok = context
      .system()
      .register_on_termination(move || {
        log.push(label);
      })
      .is_ok();
    self.registration_ok.store(ok, Ordering::SeqCst);
    Ok(())
  }
}

struct CombinedParityActor {
  target_path: ActorPath,
  log: Log,
  registration_ok: Arc<AtomicBool>,
}

impl Actor for CombinedParityActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"inspect") {
      let weak = context.system();
      let dead_letters = weak.dead_letters();
      let resolved = weak.resolve_actor_ref(&self.target_path);
      self.log.push(format!("dead_letters:{}", dead_letters.path()));
      self.log.push(format!("resolved:{}", resolved.path()));
    };
    Ok(())
  }

  fn post_stop_with_context(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> Result<(), ActorError> {
    self.log.push("post_stop:parity");
    let log = self.log.clone();
    let ok = context
      .system()
      .register_on_termination(move || {
        log.push("cb:from_post_stop:parity");
      })
      .is_ok();
    self.registration_ok.store(ok, Ordering::SeqCst);
    Ok(())
  }
}

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

// R2: `std` without `test-support` — `receive` accesses `context.system().dead_letters()`
// and `context.system().resolve_actor_ref(&path)`.
#[test]
fn receive_context_system_dead_letters_and_resolve_actor_ref() {
  let mut system = new_system("NoTestSupportReceive");
  let target = system.actor_of_named(Props::new(|| TargetActor), "target").expect("target actor");
  let target_path = target.path().clone();
  let observed = Arc::new(Mutex::new(None));

  let probe = system
    .actor_of_named(
      Props::new({
        let target_path = target_path.clone();
        let observed = Arc::clone(&observed);
        move || SystemProbeActor { target_path: target_path.clone(), observed: Arc::clone(&observed) }
      }),
      "probe",
    )
    .expect("probe actor");

  probe.tell("probe", system.dead_letters());
  system.run_until_idle();

  let (dead_letters, resolved) = observed.lock().expect("observed lock").clone().expect("probe must observe refs");
  assert_eq!(dead_letters, system.dead_letters());
  assert_eq!(resolved, target);

  system.terminate();
}

// R3: `std` without `test-support` — `post_stop_with_context` calls
// `context.system().register_on_termination(...)` without panicking (`already borrowed`)
// and runs callbacks in reverse (LIFO) order.
#[test]
fn post_stop_with_context_register_on_termination_runs_in_reverse_order() {
  let log = Log::default();
  let registration_ok = Arc::new(AtomicBool::new(false));
  let mut system = new_system("NoTestSupportPostStop");

  let log_before = log.clone();
  system
    .register_on_termination(move || {
      log_before.push("cb:before");
    })
    .expect("live system accepts registration");

  system
    .actor_of_named(
      Props::new({
        let log = log.clone();
        let registration_ok = Arc::clone(&registration_ok);
        move || RegistersInPostStop { name: "cleanup", log: log.clone(), registration_ok: Arc::clone(&registration_ok) }
      }),
      "cleanup",
    )
    .expect("cleanup actor");
  system.run_until_idle();

  system.terminate();
  system.run_until_idle();

  assert!(registration_ok.load(Ordering::SeqCst), "registration during post_stop must succeed");
  assert_eq!(log.entries(), ["post_stop:cleanup", "cb:from_post_stop:cleanup", "cb:before"]);
}

// R4: Identical actor behavior whether `test-support` is disabled (default) or enabled
// (`--features with-test-support`).
#[test]
fn behavior_parity_across_test_support_feature_toggle() {
  let log = Log::default();
  let registration_ok = Arc::new(AtomicBool::new(false));
  let mut system = new_system("ParityCheck");

  let log_before = log.clone();
  system
    .register_on_termination(move || {
      log_before.push("cb:before");
    })
    .expect("live system accepts registration");

  let target = system.actor_of_named(Props::new(|| TargetActor), "target").expect("target actor");
  let expected_dead_letters = format!("dead_letters:{}", system.dead_letters().path());
  let expected_resolved = format!("resolved:{}", target.path());

  let parity = system
    .actor_of_named(
      Props::new({
        let target_path = target.path().clone();
        let log = log.clone();
        let registration_ok = Arc::clone(&registration_ok);
        move || CombinedParityActor {
          target_path: target_path.clone(),
          log: log.clone(),
          registration_ok: Arc::clone(&registration_ok),
        }
      }),
      "parity",
    )
    .expect("parity actor");

  parity.tell("inspect", system.dead_letters());
  system.run_until_idle();
  system.terminate();
  system.run_until_idle();

  assert!(registration_ok.load(Ordering::SeqCst), "registration during post_stop must succeed");
  assert_eq!(
    log.entries(),
    [
      expected_dead_letters.as_str(),
      expected_resolved.as_str(),
      "post_stop:parity",
      "cb:from_post_stop:parity",
      "cb:before",
    ]
  );
}
