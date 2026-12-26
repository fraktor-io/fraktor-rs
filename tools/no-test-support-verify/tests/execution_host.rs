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

//! The execution host the build links (#931 stage S2, #941).
//!
//! The kernel reaches the host through a symbol that exactly one crate of the
//! final binary defines. A build on the standard library links the adaptor's
//! host; a build without it links one that catches nothing and names no
//! context. These tests use only the existing public constructors, as an
//! outside crate does, with a boundary of their own that does not wrap the
//! standard `ChannelBoundary`.

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use std::sync::LazyLock;
use std::time::Instant;
use std::collections::VecDeque;
use std::panic::catch_unwind;
#[cfg(feature = "std")]
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
#[cfg(feature = "std")]
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
#[cfg(feature = "std")]
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{execution_context_id, execution_host};

/// A boundary of its own, carrying envelopes in a queue.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::Any;
use std::thread;
#[derive(Default)]
struct QueueBoundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

#[cfg(feature = "std")]
type Outcome = Arc<Mutex<Option<Result<bool, String>>>>;

/// Calls back into its system from `receive`, and keeps what the call did.
#[cfg(feature = "std")]
struct CallBack(Outcome);

#[cfg(feature = "std")]
impl Actor for CallBack {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    _message: Message,
  ) -> Result<(), ActorError> {
    let outcome = catch_unwind(AssertUnwindSafe(|| context.system().run_one())).map_err(panic_text);
    *self.0.lock().unwrap() = Some(outcome);
    Ok(())
  }
}

#[cfg(feature = "std")]
fn panic_text(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

/// What a call back into `system` from an actor's `receive` does: `Ok` with
/// what `run_one` returned, or `Err` with the text of the refusal.
#[cfg(feature = "std")]
fn call_back_from_receive(system: &mut ActorSystem) -> Result<bool, String> {
  let outcome = Outcome::default();
  let slot = Arc::clone(&outcome);
  let actor = system.actor_of(Props::new(move || CallBack(Arc::clone(&slot))));
  system.run_until_idle();
  actor.tell("go", system.dead_letters());
  system.run_until_idle();
  let taken = outcome.lock().unwrap().take();
  taken.expect("the actor received the message")
}

#[cfg(feature = "std")]
mod std_host {
  use fraktor_actor::adaptor::ChannelBoundary;

  use super::*;

  /// Example 1 of the acceptance of design §2.8: a system on a boundary of
  /// its own, with no standard boundary made at all, still tells the thread
  /// that holds its permit apart, as before the port.
  #[test]
  fn a_system_on_its_own_boundary_lets_receive_call_back_into_it() {
    let mut system = ActorSystem::new("OwnBoundary", Arc::new(QueueBoundary::default()));
    assert_eq!(call_back_from_receive(&mut system), Ok(false));
  }

  /// Example 2: the boundary of its own comes first and the standard one
  /// after it. Neither order changes what either system does.
  #[test]
  fn the_order_in_which_the_boundaries_are_made_does_not_matter() {
    let mut own = ActorSystem::new("OwnFirst", Arc::new(QueueBoundary::default()));
    assert_eq!(call_back_from_receive(&mut own), Ok(false));
    let mut standard = ActorSystem::new("StandardSecond", Arc::new(ChannelBoundary::new()));
    assert_eq!(call_back_from_receive(&mut standard), Ok(false));
    assert_eq!(call_back_from_receive(&mut own), Ok(false));
  }

  /// The binary links the standard library's host, and only that one: it
  /// catches a panic and names each thread.
  #[test]
  fn the_linked_host_catches_a_panic_and_names_each_thread() {
    let host = execution_host();
    assert!(host.catch(&mut || panic!("caught by the host")).is_err());
    let here = host.context_id();
    assert!(here.is_some());
    assert_eq!(host.context_id(), here);
    let there = thread::spawn(|| execution_host().context_id()).join().unwrap();
    assert!(there.is_some());
    assert_ne!(there, here);
  }

  /// The direct call names the context the linked host names, on each
  /// thread (#2324).
  #[test]
  fn the_direct_context_id_names_what_the_linked_host_names() {
    assert_eq!(execution_context_id(), execution_host().context_id());
    let (direct, linked) = thread::spawn(|| (execution_context_id(), execution_host().context_id())).join().unwrap();
    assert_eq!(direct, linked);
    assert_ne!(direct, execution_context_id());
  }
}

#[cfg(not(feature = "std"))]
mod no_std_host {
  use super::*;

  /// The binary links the host of a build without the standard library, and
  /// only that one: it catches nothing and names no context.
  #[test]
  fn the_linked_host_catches_nothing_and_names_no_context() {
    assert_eq!(execution_host().context_id(), None);
    assert_eq!(execution_context_id(), None);
    let escaped = catch_unwind(|| execution_host().catch(&mut || panic!("not caught by the host")));
    assert!(escaped.is_err());
  }

  /// The stand-in host has no source of randomness, so creating a system
  /// fails as soon as it draws the system's uid (#1238): a build without the
  /// standard library gets its host, randomness included, from the adaptor
  /// of its platform. The refusal of a call back from `receive` when no
  /// context is named (#689) is checked by tools/no-std-reentry-verify, which
  /// links a host of its own.
  #[test]
  #[should_panic(expected = "no source of randomness")]
  fn creating_a_system_panics_for_want_of_randomness() {
    drop(ActorSystem::new("NoContext", Arc::new(QueueBoundary::default())));
  }
}
