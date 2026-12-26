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

//! The scenarios of #689: an actor calls back into its own system from
//! `receive` on the same execution context, in a build of fraktor-actor
//! without its `std` feature.
//!
//! The scenarios are `no_std` so that the same code checks for
//! `thumbv7em-none-eabihf`. The tests in `tests/` run them on the host,
//! where fraktor-actor is still built without `std`: this crate sits
//! outside the root workspace so that fraktor-testkit cannot turn the
//! feature back on.
//!
//! A `no_std` system tells execution contexts apart by the one its boundary
//! names (`ShardBoundary::reentry_context_id`). [`DeclaringBoundary`] names
//! it with a probe the caller passes, as a board's adaptor does;
//! [`LocalBoundary`] is written as a boundary from before the method and
//! names none.

#![no_std]

extern crate alloc;
pub mod compat;
mod test_host;

use alloc::{collections::VecDeque, format, string::String, sync::Arc, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{Actor, ActorContext, Props},
  executor::ShardBoundary,
  message::{Envelope, Message},
};

/// A boundary with no other shard, a clock that stands still and no failure
/// catcher, as a single-shard system on a board has. A panic in an actor unwinds to the
/// caller that drives the system. It does not name the caller's execution
/// context, so a call back from `receive` is refused without `std`.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
pub struct LocalBoundary;

impl ShardBoundary for LocalBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

/// Creates a system on a [`LocalBoundary`].
pub fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(LocalBoundary))
}

/// A single-shard boundary without a failure catcher, with a clock that stands
/// still, that names
/// the caller's execution context with `probe`, as a board's adaptor does.
/// It keeps the envelopes posted to it until the system polls them, and
/// runs `on_poll`, when given, whenever the system polls it, which the
/// system does while it holds its execution permit.
pub struct DeclaringBoundary {
  probe: fn() -> usize,
  on_poll: Option<fn()>,
  queue: spin::Mutex<(bool, VecDeque<Envelope>)>,
}

impl DeclaringBoundary {
  /// Creates a boundary that names the caller's context with `probe`.
  pub fn new(probe: fn() -> usize) -> Self {
    Self { probe, on_poll: None, queue: spin::Mutex::new((true, VecDeque::new())) }
  }

  /// Creates a boundary as [`DeclaringBoundary::new`] does, which runs
  /// `on_poll` whenever the system polls it.
  pub fn with_poll_hook(probe: fn() -> usize, on_poll: fn()) -> Self {
    Self { on_poll: Some(on_poll), ..Self::new(probe) }
  }
}

impl ShardBoundary for DeclaringBoundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock();
    if queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    if let Some(on_poll) = self.on_poll {
      on_poll();
    }
    self.queue.lock().1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.queue.lock().1.pop_front()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().0 = false;
  }

  fn reentry_context_id(&self) -> Option<usize> {
    Some((self.probe)())
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

/// Creates a system whose boundary names the caller's context with `probe`.
pub fn system_declaring(name: &str, probe: fn() -> usize) -> ActorSystem {
  ActorSystem::new(name, Arc::new(DeclaringBoundary::new(probe)))
}

/// Creates a system as [`system_declaring`] does, whose boundary runs
/// `on_poll` whenever the system polls it.
pub fn system_declaring_with_poll_hook(name: &str, probe: fn() -> usize, on_poll: fn()) -> ActorSystem {
  ActorSystem::new(name, Arc::new(DeclaringBoundary::with_poll_hook(probe, on_poll)))
}

/// What the actors of a scenario observed, in order.
#[derive(Clone, Default)]
pub struct Log(Arc<spin::Mutex<Vec<String>>>);

impl Log {
  pub fn push(&self, entry: impl Into<String>) {
    self.0.lock().push(entry.into());
  }

  pub fn entries(&self) -> Vec<String> {
    self.0.lock().clone()
  }
}

struct Recorder {
  name: &'static str,
  log: Log,
}

impl Actor for Recorder {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&str>().copied().unwrap_or("other");
    self.log.push(format!("{} got {text}", self.name));
    Ok(())
  }
}

/// Props of an actor that records each `&str` it receives as
/// "`name` got `text`".
pub fn recorder(name: &'static str, log: &Log) -> Props {
  let log = log.clone();
  Props::new(move || Recorder { name, log: log.clone() })
}

/// Runs `body` once, on the first message it receives.
struct OnReceive<F>(Option<F>);

impl<F> Actor for OnReceive<F>
where
  F: FnOnce(&mut ActorContext<'_>) + Send + 'static,
{
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    _message: Message,
  ) -> Result<(), ActorError> {
    if let Some(body) = self.0.take() {
      body(context);
    };
    Ok(())
  }
}

/// Props of an actor that runs `body` on its first message.
pub fn on_receive<F>(body: F) -> Props
where
  F: FnOnce(&mut ActorContext<'_>) + Clone + Send + Sync + 'static,
{
  Props::new(move || OnReceive(Some(body.clone())))
}

/// Control: the system delivers a message when it is driven from outside
/// any `receive`.
pub fn drive_outside_receive(log: &Log) {
  let mut system = system("NoStdDrive");
  let inner = system.actor_of(recorder("inner", log));
  inner.tell("go", system.dead_letters());
  system.run_until_idle();
}

/// The target of #689: `receive` sends to another actor, drives the system
/// once through `context.system().run_one()`, and records that it resumed.
/// Pekko lets `receive` reach the system (`ActorCell.scala:568-585`), so the
/// other actor's message is handled before the `receive` returns. The
/// boundary names the caller's context with `probe`.
pub fn run_one_from_receive(log: &Log, probe: fn() -> usize) {
  let mut system = system_declaring("NoStdReentryRunOne", probe);
  let inner = system.actor_of(recorder("inner", log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    inner.tell("go", context.self_ref());
    let delivered = context.system().run_one();
    outer_log.push(format!("outer resumed after run_one {delivered}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
}

/// `receive` resolves its own path through `context.system()`, on a
/// boundary that names the caller's context with `probe`.
pub fn resolve_from_receive(log: &Log, probe: fn() -> usize) {
  let mut system = system_declaring("NoStdReentryResolve", probe);
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let me: ActorRef = context.self_ref();
    let resolved = context.system().resolve_actor_ref(&me.path());
    outer_log.push(format!("resolved itself {}", resolved == me));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
}

/// How a single-core Cortex-M board without an RTOS names the caller's
/// execution context. Thread mode is one context; each active exception is
/// another, and an exception never preempts itself, so the active vector
/// names every context that can be live at once. With an RTOS the tasks
/// share thread mode, and the name must add the task; with more cores it
/// must add the core. A board that cannot tell returns `None` and keeps
/// the call back from `receive` refused. Only checked to build: it has not
/// run on a board.
#[cfg(all(target_arch = "arm", target_os = "none"))]
pub mod cortex_m_single_core {
  use cortex_m::peripheral::{scb::VectActive, SCB};
  use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

  /// The active vector: 0 in thread mode, the exception or interrupt
  /// number in a handler.
  pub fn active_vector() -> usize {
    match SCB::vect_active() {
      | VectActive::ThreadMode => 0,
      | VectActive::Exception(exception) => (i16::from(exception.irqn()) + 16) as usize,
      | VectActive::Interrupt { irqn } => usize::from(irqn) + 16,
    }
  }

  /// A system on a single core without an RTOS, named by active vector.
  pub fn system(name: &str) -> ActorSystem {
    super::system_declaring(name, active_vector)
  }
}
