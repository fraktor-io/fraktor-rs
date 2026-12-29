// SPDX-License-Identifier: Apache-2.0

//! The queue that a mailbox type of the user makes, let go while others use it (#3553).
//!
//! The wrapper is the kernel's own. loom sees its word and its pointer ([`WATCHED`]) and the
//! value inside the queue. A thread that reads the queue after its drop, or whose use nothing
//! orders before the drop, is reported as a causality violation.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};

use loom::cell::UnsafeCell;
use loom::thread;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, CustomQueue, MessageQueue};
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["message_queue/custom_queue.rs"];

const NUMBER: usize = 7;

/// A mailbox that has its queue closes while two senders use the queue. A sender finds the whole
/// queue or none, and one of the three drops it, after the last use.
pub fn two_users_meet_a_close() {
  let drops = Arc::<AtomicU32>::default();
  let custom = unmade(&drops);
  custom.make(&ActorRef::ignore());
  let users = [(); 2].map(|()| {
    let custom = Arc::clone(&custom);
    thread::spawn(move || custom.number_of_messages())
  });
  drop(custom.release());
  for user in users {
    let found = user.join().expect("a user");
    assert!(found == NUMBER || found == 0, "the whole queue or none: {found}");
  }
  assert_eq!(drops.load(Ordering::Relaxed), 1, "the queue is dropped once, and nobody waits for more");
  assert!(custom.enter().is_none() && custom.release().is_none(), "a queue that is gone stays so");
}

/// The mailbox closes while the queue is still being made, and a sender looks for it. Nobody keeps
/// the queue, whichever comes first.
pub fn a_close_meets_the_making() {
  let drops = Arc::<AtomicU32>::default();
  let custom = unmade(&drops);
  assert!(custom.enter().is_none(), "nobody enters a queue that is still to be made");
  let maker = {
    let custom = Arc::clone(&custom);
    thread::spawn(move || custom.make(&ActorRef::ignore()))
  };
  let user = {
    let custom = Arc::clone(&custom);
    thread::spawn(move || custom.number_of_messages())
  };
  drop(custom.release());
  maker.join().expect("the maker");
  let found = user.join().expect("the user");
  assert!(found == NUMBER || found == 0, "the whole queue or none: {found}");
  assert_eq!(drops.load(Ordering::Relaxed), 1, "the queue is dropped once");
}

fn unmade(drops: &Arc<AtomicU32>) -> Arc<CustomQueue> {
  let drops = Arc::clone(drops);
  let make = move |_: &ActorRef| {
    let queue = Numbered { number: UnsafeCell::new(NUMBER), drops: Arc::clone(&drops) };
    Arc::from(Box::new(queue) as Box<dyn MessageQueue>)
  };
  Arc::new(CustomQueue::new(Box::new(make), None))
}

/// A queue that says a number, which loom watches, and counts its drops.
struct Numbered {
  number: UnsafeCell<usize>,
  drops: Arc<AtomicU32>,
}

// SAFETY: the number is written once, before the queue is shared, and loom checks that every read
// comes after that and before the drop.
unsafe impl Send for Numbered {}
// SAFETY: as above.
unsafe impl Sync for Numbered {}

impl MessageQueue for Numbered {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    Err(envelope.into_envelope())
  }

  fn dequeue(&self) -> Option<Envelope> {
    None
  }

  fn has_messages(&self) -> bool {
    self.number_of_messages() > 0
  }

  fn number_of_messages(&self) -> usize {
    // SAFETY: nobody writes the number once the queue is shared.
    self.number.with(|number| unsafe { *number })
  }

  fn drain(&self) -> Vec<Envelope> {
    Vec::new()
  }
}

impl Drop for Numbered {
  fn drop(&mut self) {
    // loom reports this access when a use of the queue is not ordered before it.
    // SAFETY: nobody else has the queue any more.
    self.number.with_mut(|number| unsafe { *number = 0 });
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}
