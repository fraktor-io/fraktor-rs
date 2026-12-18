// SPDX-License-Identifier: Apache-2.0
//! The two actors of the demo's round trip: a pinger and a ponger that
//! exchange messages through their real mailboxes.

use std::sync::{
  atomic::{AtomicU32, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext},
  message::Message,
};

struct Ping;
struct Pong;

/// Asks a [`Pinger`] for `count` round trips with `ponger`.
pub struct StartPings {
  pub count:  u32,
  pub ponger: ActorRef,
}

/// Answers every `Ping` with a `Pong` to its sender.
pub struct Ponger;

impl Actor for Ponger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Ping>().is_some() {
      context.sender().tell(Pong, context.self_ref());
    }
    Ok(())
  }
}

/// Sends pings one after another, each after the previous pong, and counts
/// every pong in `pongs`. Each request adds its own round trips to those
/// still owed, so the lifetime total never limits a later request.
pub struct Pinger {
  pongs:     Arc<AtomicU32>,
  remaining: u32,
  ponger:    Option<ActorRef>,
}

impl Pinger {
  pub fn new(pongs: Arc<AtomicU32>) -> Self {
    Self { pongs, remaining: 0, ponger: None }
  }
}

impl Actor for Pinger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(start) = message.downcast_ref::<StartPings>() {
      let idle = self.remaining == 0;
      self.remaining = self.remaining.saturating_add(start.count);
      self.ponger = Some(start.ponger.clone());
      if idle && self.remaining > 0 {
        start.ponger.tell(Ping, context.self_ref());
      }
    } else if message.downcast_ref::<Pong>().is_some() {
      self.pongs.fetch_add(1, Ordering::AcqRel);
      self.remaining = self.remaining.saturating_sub(1);
      if let Some(ponger) = self.ponger.as_ref().filter(|_| self.remaining > 0) {
        ponger.tell(Ping, context.self_ref());
      }
    }
    Ok(())
  }
}
