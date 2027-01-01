// SPDX-License-Identifier: Apache-2.0

//! A sender that meets the start of an attached actor while it hands on what has waited (#3969),
//! or when it has found nothing to hand on.
//!
//! The mailbox, its start mark and the lock of its start are the kernel's own. The guardian runs
//! each task where it hands it over, and no other thread does. So a run that somebody else asks
//! for meanwhile stays with the executor, where the guardian finds it. The queue is one that a
//! mailbox type of the user makes, and it notes when a sender comes to it while the guardian
//! hands on.

use alloc::string::String;
use alloc::vec::Vec;
use core::cell::Cell;
use core::sync::atomic::{AtomicBool as Noted, Ordering};
use core::time::Duration;

use loom::sync::atomic::AtomicBool;

use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  mailbox::Mailbox,
  message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue},
  SystemMessage,
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::numbered;
use crate::reentrant_wait::{name_context, spawn, LIMIT};
use crate::system_list::{attached, hand_on_kept, handled, run_next, Recorder, LONG};

/// How the sender of a model goes about its message. Returns whether the mailbox took it.
type Send = fn(&Arc<Mailbox<Recorder>>) -> bool;

/// A sender waits for the guardian as long as it takes.
pub fn a_message_meets_the_hand_on() {
  let (sent, seen) = meets_the_hand_on(LONG, send);

  assert!(sent, "the guardian goes on before the limit");
  assert_eq!(seen, ["Create { failure: None }", "message 1", "message 2"]);
}

/// The limit of the sender runs out as soon as it has to wait.
pub fn a_late_message_meets_the_hand_on() {
  let (sent, seen) = meets_the_hand_on(LIMIT, send);

  let expected = ["Create { failure: None }", "message 1", "message 2"];
  assert_eq!(seen, expected[..2 + usize::from(sent)], "a late message is on no queue");
}

/// A system message waits without a limit, also when that of a message runs out.
pub fn a_system_message_meets_the_hand_on() {
  let (sent, mut seen) = meets_the_hand_on(LIMIT, send_suspend);

  assert!(sent, "a system message is not lost");
  seen[1..].sort_unstable();
  assert_eq!(seen, ["Create { failure: None }", "Suspend", "message 1"]);
}

/// The sender lets go of the lock before it asks for its run, as it did before #3969.
pub fn a_sender_asks_behind_the_lock() {
  meets_the_hand_on(LONG, send_in_two_steps);
}

/// The first message of an actor meets the end of a start that has found nothing to hand on. It is
/// left to the start or goes to the started actor, and is never kept behind the start.
pub fn a_message_meets_a_start_with_nothing_waiting() {
  assert_eq!(meets_an_idle_start(send), ["Create { failure: None }", "message 2"]);
}

/// The same with a sender that lets go of the lock between its message and its run.
pub fn a_sender_asks_behind_the_lock_of_a_start_with_nothing_waiting() {
  assert_eq!(meets_an_idle_start(send_in_two_steps), ["Create { failure: None }", "message 2"]);
}

/// The same with a system message.
pub fn a_system_message_meets_a_start_with_nothing_waiting() {
  assert_eq!(meets_an_idle_start(send_suspend), ["Create { failure: None }", "Suspend"]);
}

fn send(mailbox: &Arc<Mailbox<Recorder>>) -> bool {
  Mailbox::send(mailbox, numbered(2)).is_ok_and(|refusal| refusal.is_none())
}

fn send_in_two_steps(mailbox: &Arc<Mailbox<Recorder>>) -> bool {
  let is_queued = mailbox.enqueue(numbered(2)).is_ok();
  Mailbox::schedule(mailbox).is_none() && is_queued
}

fn send_suspend(mailbox: &Arc<Mailbox<Recorder>>) -> bool {
  Mailbox::system_send(mailbox, SystemMessage::Suspend).is_ok_and(|refusal| refusal.is_none())
}

/// Starts an actor that nobody has sent anything while `send` runs on another thread. Returns what
/// the actor has handled once every run is over.
fn meets_an_idle_start(send: Send) -> Vec<String> {
  name_context(0);
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let mailbox = attached(Arc::new(UnboundedQueue::new(&LoomLockFactory)), Arc::downgrade(&executor), LONG);
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    spawn(1, move || send(&mailbox))
  };

  let hand_on = |mailbox: &_| assert!(Mailbox::schedule(mailbox).is_none(), "the executor takes the run");
  assert!(Mailbox::start(&mailbox, || hand_on_kept(&mailbox, hand_on), hand_on), "the executor takes the first run");
  assert!(sender.join().expect("the sender"), "the mailbox is open");
  while run_next(&executor) {}

  assert!(mailbox.is_settled(), "the real queue has taken over");
  handled(&mailbox)
}

/// Starts an actor for which message 1 has waited while `send` runs on another thread. Returns
/// whether that was taken, and what the actor has handled.
fn meets_the_hand_on(limit: Duration, send: Send) -> (bool, Vec<String>) {
  name_context(0);
  let hands_on = Arc::new(AtomicBool::new(false));
  let (is_entered, has_asked) = (Arc::<Noted>::default(), Noted::new(false));
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let queue = Guarded {
    queue: UnboundedQueue::new(&LoomLockFactory),
    hands_on: Arc::clone(&hands_on),
    is_entered: Arc::clone(&is_entered),
  };
  let mailbox = attached(Arc::new(queue), Arc::downgrade(&executor), limit);
  assert!(Mailbox::send(&mailbox, numbered(1)).is_ok_and(|refusal| refusal.is_none()), "the mailbox is open");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    spawn(1, move || send(&mailbox))
  };

  // The executor of the model runs nothing by itself, so the guardian makes the first run when it
  // has something to hand on, and that is before it looks at what the actor has kept.
  let is_created = Cell::new(false);
  let first_run = || assert!(is_created.replace(true) || run_next(&executor), "the first run creates the actor");
  let hand_on = |mailbox: &_| {
    hands_on.store(true, Ordering::SeqCst);
    assert!(Mailbox::schedule(mailbox).is_none(), "the executor takes the run");
    run_next(&executor);
    has_asked.fetch_or(run_next(&executor), Ordering::Relaxed);
    hands_on.store(false, Ordering::SeqCst);
  };
  let replace = || {
    first_run();
    hand_on_kept(&mailbox, hand_on);
  };
  let started = Mailbox::start(&mailbox, replace, |mailbox| {
    first_run();
    hand_on(mailbox);
  });
  assert!(started, "the executor takes the first run");
  let sent = sender.join().expect("the sender");
  while run_next(&executor) {}

  assert!(!is_entered.load(Ordering::Relaxed), "a sender is at the queue while the start hands on");
  assert!(!has_asked.load(Ordering::Relaxed), "a sender asks for a run while the start hands on");
  (sent, handled(&mailbox))
}

/// The queue of the models.
struct Guarded {
  queue: UnboundedQueue,
  hands_on: Arc<AtomicBool>,
  is_entered: Arc<Noted>,
}

impl MessageQueue for Guarded {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.is_entered.fetch_or(self.hands_on.load(Ordering::SeqCst), Ordering::Relaxed);
    self.queue.enqueue_classified(envelope)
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
