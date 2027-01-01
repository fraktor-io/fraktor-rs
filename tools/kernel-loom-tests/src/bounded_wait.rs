// SPDX-License-Identifier: Apache-2.0

//! A sender that waits for room in a full bounded mailbox, with the mailbox
//! closing and its queue taken from on other threads (#1223, #1264).
//!
//! The mailbox is the kernel's own, with its status, drain flag, and queue on
//! loom (`WATCHED` and [`LoomLockFactory`]), so loom tries every order of the
//! sender's offer and wait against the other threads. A wait ends only when its
//! signal is raised: the host of the models has no clock that runs out, so a
//! sender that nothing wakes shows up as a deadlock, where the product would
//! sleep until its push time-out.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_port::{execution_host, WakeSignal};

use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::{
  mailbox::{Mailbox, MailboxCell, Next},
  message_queue::{BlockingBoundedQueue, ClassifiedEnvelope, MessageQueue},
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::handed_back;
use fraktor_actor_domain::actor::Address;

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["mailbox/status.rs", "dispatch/mailbox.rs"];

/// A push time-out no model runs out: the host's wait clock does not move.
use loom::thread;
const PUSH_TIME_OUT: Duration = Duration::from_secs(10);

/// Which `wait_for_room` the queue runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Version {
  /// The kernel's `BlockingBoundedQueue` as it is.
  Current,
  /// The queue before a79cb2f (PR #1250): a sender on a queue of capacity 0
  /// still waits for room, which no dequeue makes.
  BeforeA79cb2f,
}

/// Returns a bounded queue of `capacity` that waits as `version` does.
#[must_use]
pub fn queue(capacity: usize, version: Version) -> Arc<dyn MessageQueue> {
  let queue = BlockingBoundedQueue::new(capacity, PUSH_TIME_OUT, &LoomLockFactory);
  match version {
    | Version::Current => Arc::new(queue),
    | Version::BeforeA79cb2f => Arc::new(QueueBeforeA79cb2f { queue, capacity }),
  }
}

/// The past bug of a79cb2f: a sender finds a queue of capacity 0 full, and the
/// mailbox closes before the sender waits. Closing wakes the senders already
/// waiting, and this one is not yet; it then waits for room that never comes.
/// The sender's envelope must come back to it, refused.
pub fn close_while_a_sender_offers(version: Version) {
  let mailbox = Arc::new(mailbox(queue(0, version)));
  // Touch watched atomics before spawning so loom orders their initialization
  // before both threads (`atomics.rs`).
  assert!(!mailbox.is_closed());
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || mailbox.enqueue(envelope(1)).is_err())
  };

  drop(mailbox.close());

  assert!(sender.join().expect("the sender"), "a queue of capacity 0 refuses every envelope");
}

/// A sender waits for room in a full queue of capacity 1 while a consumer
/// takes from the queue and the mailbox closes. Every envelope ends exactly
/// once: taken, drained by the close, or refused back to its sender.
pub fn wait_for_room_while_taken_and_closed(version: Version) {
  let queue = queue(1, version);
  let mailbox = Arc::new(mailbox(Arc::clone(&queue)));
  assert!(mailbox.enqueue(envelope(1)).is_ok(), "room for the first envelope");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      let mut refused = Vec::new();
      if let Err(back) = mailbox.enqueue(envelope(2)) {
        refused.extend(handed_back(back).iter().map(number));
      }
      refused
    })
  };
  let consumer = thread::spawn(move || queue.dequeue().map(|taken| number(&taken)));

  let drained: Vec<u32> = mailbox.close().messages.iter().map(number).collect();
  let refused = sender.join().expect("the sender");
  let taken = consumer.join().expect("the consumer");

  let mut ended: Vec<u32> = drained.into_iter().chain(refused).chain(taken).collect();
  ended.sort_unstable();
  assert_eq!(ended, [1, 2], "each envelope is taken, drained or refused, once");
}

fn mailbox(queue: Arc<dyn MessageQueue>) -> Mailbox<NoCell> {
  Mailbox::for_actor(queue, RunLimits::new(Throughput::new(1)), Weak::new(), Arc::new(|_refused, _refusal| {}))
}

/// The cell of a mailbox that no run reaches: the models only send, take
/// from the queue and close.
struct NoCell;

impl MailboxCell for NoCell {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    unreachable!("no model runs the mailbox")
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {
    unreachable!("no model runs the mailbox")
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "loom"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

/// `BlockingBoundedQueue` with the `wait_for_room` it had before a79cb2f.
struct QueueBeforeA79cb2f {
  queue: BlockingBoundedQueue,
  capacity: usize,
}

impl MessageQueue for QueueBeforeA79cb2f {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    // The body before a79cb2f: it has no early `false` for capacity 0.
    if self.queue.number_of_messages() < self.capacity {
      return true;
    }
    if *spent >= PUSH_TIME_OUT {
      return false;
    }
    let host = execution_host();
    let (Some(start), Some(signal)) = (host.wait_time(), host.new_wait_signal()) else {
      return false;
    };
    let signal: Arc<Box<dyn WakeSignal>> = Arc::new(signal);
    if !self.queue.wait_on(&signal) {
      return true;
    }
    let left = PUSH_TIME_OUT.saturating_sub(*spent);
    signal.wait(left.min(Duration::from_secs(1)));
    self.queue.stop_waiting(&signal);
    *spent += host.wait_time().map_or(left, |end| end.saturating_sub(start));
    true
  }

  fn wake_waiting_senders(&self) {
    self.queue.wake_waiting_senders();
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}
