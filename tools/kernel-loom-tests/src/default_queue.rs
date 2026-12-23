// SPDX-License-Identifier: Apache-2.0

//! The default queue of a mailbox, whose senders take no lock, with its
//! senders, its consumer and its close on threads of their own (#95).
//!
//! The queue is the kernel's own. Its lock is loom's and so is the front of
//! the list its senders push onto ([`WATCHED`]), so loom tries every order of
//! the steps of a push, a take and a close, and every value that the memory
//! orders in the source let a load return.

use alloc::vec::Vec;

use loom::thread;

use crate::kernel::dispatch::message_queue::{MessageQueue, UnboundedQueue};
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::{number, numbered};

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["message_queue/unbounded_queue.rs"];

/// Two senders put an envelope each on the queue while a consumer takes and
/// the queue closes. Every envelope ends once: taken, drained or handed back
/// to its sender. Each is read by the thread it ends with, so a missing order
/// between the sender and that thread shows up too.
pub fn two_senders_meet_a_consumer_and_a_close() {
  let queue = queue();
  let senders = [1, 2].map(|value| {
    let queue = Arc::clone(&queue);
    thread::spawn(move || queue.enqueue(numbered(value)).err().map(|refused| number(&refused)))
  });
  let consumer = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || queue.dequeue().map(|taken| number(&taken)))
  };

  let drained = numbers(queue.drain());
  let refused = senders.map(|sender| sender.join().expect("a sender"));
  let taken = consumer.join().expect("the consumer");

  let mut ended: Vec<u32> = drained.into_iter().chain(refused.into_iter().flatten()).chain(taken).collect();
  ended.sort_unstable();
  assert_eq!(ended, [1, 2], "each envelope is taken, drained or refused, once");
  assert!(queue.is_closed() && queue.dequeue().is_none(), "nothing comes after the close");
}

/// One sender's envelopes come out in the order it sent them, whoever takes
/// them off the list, and once the close turns one away it turns away all
/// that follow.
pub fn one_sender_meets_a_consumer_and_a_close() {
  let queue = queue();
  let sender = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || (1..=3).map(|value| queue.enqueue(numbered(value)).is_ok()).collect::<Vec<bool>>())
  };
  let consumer = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || [queue.dequeue(), queue.dequeue()].iter().flatten().map(number).collect::<Vec<u32>>())
  };

  let drained = numbers(queue.drain());
  let accepted = sender.join().expect("the sender");
  let taken = consumer.join().expect("the consumer");

  let in_order: Vec<u32> = taken.into_iter().chain(drained).collect();
  let expected: Vec<u32> = (1..=3).zip(&accepted).filter(|(_, accepted)| **accepted).map(|(value, _)| value).collect();
  assert_eq!(in_order, expected, "what the queue took comes out in the order it was sent");
  assert!(accepted.is_sorted_by(|earlier, later| earlier >= later), "nothing is taken after a refusal: {accepted:?}");
}

/// A queue does not look empty to a sender whose envelope is on it, while
/// another thread moves that envelope from one part of the queue to the
/// other. A sender that saw it empty would schedule no run.
pub fn a_sender_looks_while_another_thread_counts() {
  let queue = queue();
  let counter = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || queue.number_of_messages())
  };

  assert!(queue.enqueue(numbered(1)).is_ok(), "the queue is open");
  assert!(queue.has_messages(), "the sender's envelope is on the queue");

  assert!(counter.join().expect("the counter") <= 1);
  assert_eq!(numbers(queue.drain()), [1]);
}

fn queue() -> Arc<UnboundedQueue> {
  let queue = Arc::new(UnboundedQueue::new(&LoomLockFactory));
  assert!(!queue.has_messages());
  queue
}

fn numbers(envelopes: Vec<Envelope>) -> Vec<u32> {
  envelopes.iter().map(number).collect()
}
