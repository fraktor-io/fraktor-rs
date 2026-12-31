// SPDX-License-Identifier: Apache-2.0

//! The default queue of a mailbox that has it to itself, whose consumer takes no lock
//! either (#2416): its senders, the run that has the consumer, a look and a count from
//! another thread, and the close.
//!
//! The queue and the mailbox are the kernel's own. loom sees the two lists that senders
//! push onto and what the consumer publishes of its buffer ([`QUEUE`]). For the models
//! with a mailbox it also sees who has the actor and the consumer, and the status word
//! ([`MAILBOX`]).
//!
//! loom keeps only the latest access to an atomic when it looks for orders to try. A push
//! loads the front of a list and then changes it, so its own load hides that somebody read
//! the list before, and loom does not try the push ahead of that read. So the thread that
//! pushes, or changes a list in another way, starts first here where it can, and the models
//! tell what they have come to ([`has_seen`]).

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::mem::{self, ManuallyDrop};

use loom::thread;
use spin::Mutex;

use crate::kernel::dispatch::mailbox::own_queue::{OwnConsumer, OwnQueue};
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, Next};
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::numbered_envelope::{number, numbered};
use crate::wake_up::run_until_idle;

/// The files whose atomics loom sees in the models of the queue alone.
pub const QUEUE: &[&str] = &["sync/atomic_list.rs", "own_queue/own_shared.rs"];

/// The same with a mailbox around the queue.
pub const MAILBOX: &[&str] =
  &["sync/atomic_list.rs", "own_queue/own_shared.rs", "mailbox/status.rs", "mailbox/cell_slot.rs"];

/// Where an envelope has ended in a model.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum End {
  /// The consumer has handed it out.
  Taken,
  /// The close has drained it.
  Drained,
  /// Whoever had the consumer at the close brought it to dead letters.
  Left,
  /// The sender got it back.
  Refused,
}

/// The ends that loom has seen in each model, over all its interleavings.
static SEEN: Mutex<BTreeSet<(&str, End)>> = Mutex::new(BTreeSet::new());

/// Returns whether an envelope has ended this way in some interleaving of `model` so far.
pub fn has_seen(model: &'static str, end: End) -> bool {
  SEEN.lock().contains(&(model, end))
}

/// Notes how the envelopes of one interleaving ended, and checks that each did so once.
fn each_ends_once(model: &'static str, ends: Vec<(End, Vec<u32>)>, expected: &[u32]) {
  let mut ended = Vec::new();
  for (end, mut envelopes) in ends {
    if !envelopes.is_empty() {
      SEEN.lock().insert((model, end));
    }
    ended.append(&mut envelopes);
  }
  ended.sort_unstable();
  assert_eq!(ended, expected, "each envelope ends once");
}

/// Two envelopes are on the queue, and the consumer takes both and hands one out. The
/// other one never leaves, so nobody who looks may find the queue empty.
pub fn a_look_meets_a_take() {
  let (queue, mut consumer) = queue_with(&[1, 2]);
  let look = thread::spawn(move || assert!(queue.has_messages(), "a look misses the envelope that stays"));

  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));

  look.join().expect("the look");
  assert_eq!(rest_of(consumer), [2]);
}

/// The run puts two envelopes first and hands one of them out. The other one never
/// leaves.
pub fn a_look_meets_a_splice() {
  let (queue, mut consumer) = queue_with(&[]);
  assert!(queue.enqueue_first(Vec::from([numbered(1), numbered(2)])).is_ok(), "the queue is open");
  let look = thread::spawn(move || assert!(queue.has_messages(), "a look misses the envelope that stays"));

  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));

  look.join().expect("the look");
  assert_eq!(rest_of(consumer), [2]);
}

/// Two senders meet the consumer and a close that has the consumer. Every envelope ends
/// once: handed out, drained or handed back.
pub fn two_senders_meet_the_consumer_and_a_close() {
  let (queue, mut consumer) = queue_with(&[]);
  let send = |value| queue.enqueue(numbered(value)).err().map(|refused| number(&refused));
  let closer = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || {
      let taken = consumer.dequeue().map(|envelope| number(&envelope));
      (taken, numbers(queue.close(Some(consumer))))
    })
  };
  let sender = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || queue.enqueue(numbered(2)).err().map(|refused| number(&refused)))
  };

  let refused = send(1);

  let refused = refused.into_iter().chain(sender.join().expect("the sender")).collect();
  let (taken, drained) = closer.join().expect("the closer");
  let ends = Vec::from([(End::Refused, refused), (End::Taken, taken.into_iter().collect()), (End::Drained, drained)]);
  each_ends_once("two_senders_meet_the_consumer_and_a_close", ends, &[1, 2]);
}

/// A run has the actor and the consumer while another thread closes the mailbox and a
/// third one sends. What the closer drains, what the run handles, what it brings
/// to dead letters and what the sender gets back is every envelope once.
pub fn a_close_meets_a_run() {
  let world = World::new(1, |_| {});
  world.send(&[1, 2]);
  let runner = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || run_until_idle(Mailbox::try_schedule(&mailbox)))
  };

  let closer = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || numbers(mailbox.close().messages))
  };

  let sent = world.mailbox.enqueue(numbered(3));
  let mut refused = Vec::new();
  sent.err().into_iter().for_each(|back| back.for_each(|envelope| refused.push(number(&envelope))));

  runner.join().expect("the run");
  let drained = closer.join().expect("the closer");
  world.each_ends_once("a_close_meets_a_run", drained, refused, &[1, 2, 3]);
}

/// A run ends on a mailbox that its actor has suspended, with an envelope in the buffer,
/// while another thread resumes the mailbox. One of the two runs it again.
pub fn a_resume_meets_the_end_of_a_run() {
  let world = World::new(2, |mailbox| {
    if mailbox.number_of_messages() == 1 {
      mailbox.suspend();
    }
  });
  world.send(&[1, 2]);
  let run = Mailbox::try_schedule(&world.mailbox).expect("nobody else schedules the mailbox yet");
  let handled = run.handle(&mut (), || false);
  assert!(world.mailbox.is_suspended(), "the actor suspends its mailbox at the first message");
  let resumer = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || {
      assert!(mailbox.resume(), "the mailbox is suspended once");
      run_until_idle(Mailbox::try_schedule(&mailbox));
    })
  };

  run_until_idle(handled.run.leave_idle());

  resumer.join().expect("the resumer");
  assert_eq!(*world.handled.lock(), [1, 2], "nobody runs the mailbox, and an envelope is still in its buffer");
}

/// A message comes while a run ends. Whoever wins the scheduled bit handles it.
pub fn a_message_comes_while_a_run_ends() {
  let world = World::new(1, |_| {});
  world.send(&[1]);
  let run = Mailbox::try_schedule(&world.mailbox);
  let sender = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || {
      let Ok(may_need_a_run) = mailbox.push_plainly(numbered(2)) else { panic!("the queue is plain and open") };
      run_until_idle(if may_need_a_run { Mailbox::try_schedule_after_fence(&mailbox) } else { None });
    })
  };

  run_until_idle(run);

  sender.join().expect("the sender");
  assert_eq!(*world.handled.lock(), [1, 2], "nobody runs the mailbox, and its queue still holds an envelope");
}

/// The run puts two envelopes first and hands one out while another thread closes the
/// queue. Every envelope ends once.
pub fn an_unstash_meets_a_close() {
  let (queue, mut consumer) = queue_with(&[]);
  let closer = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || numbers(queue.close(None)))
  };

  let refused = queue.enqueue_first(Vec::from([numbered(1), numbered(2)])).err().map(numbers).unwrap_or_default();
  let taken = consumer.dequeue().iter().map(number).collect();
  let left = rest_of(consumer);

  let drained = closer.join().expect("the closer");
  let ends = Vec::from([(End::Refused, refused), (End::Taken, taken), (End::Left, left), (End::Drained, drained)]);
  each_ends_once("an_unstash_meets_a_close", ends, &[1, 2]);
}

/// Somebody reads the actor in its slot while another thread closes the mailbox. The
/// envelope in the buffer ends once, with the closer or with the borrower.
pub fn a_close_meets_a_borrow() {
  let world = World::new(1, |_| {});
  world.send(&[1, 2]);
  drop(Mailbox::try_schedule(&world.mailbox).expect("a message waits").run(&mut (), None));
  let borrower = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || mailbox.with_cell_in_slot(|_| ()).is_some())
  };

  let drained = numbers(world.mailbox.close().messages);

  borrower.join().expect("the borrower");
  world.each_ends_once("a_close_meets_a_borrow", drained, Vec::new(), &[1, 2]);
}

/// A run has lent the consumer to the mailbox while it handles a system message, and
/// another thread closes the mailbox. The envelope in the buffer ends once, with the
/// closer or with the run.
pub fn a_close_meets_a_lend() {
  let world = World::new(1, |_| {});
  world.send(&[1, 2]);
  drop(Mailbox::try_schedule(&world.mailbox).expect("a message waits").run(&mut (), None));
  world.mailbox.set_as_idle();
  assert!(world.mailbox.system_enqueue(SystemMessage::Suspend).is_ok(), "the mailbox is open");
  let runner = {
    let mailbox = Arc::clone(&world.mailbox);
    thread::spawn(move || run_until_idle(Mailbox::try_schedule(&mailbox)))
  };

  let drained = numbers(world.mailbox.close().messages);

  runner.join().expect("the run");
  world.each_ends_once("a_close_meets_a_lend", drained, Vec::new(), &[1, 2]);
}

/// Two senders have sent an envelope each, and the count is exact.
pub fn a_count_at_rest() {
  let (queue, consumer) = queue_with(&[]);
  let senders = [1, 2].map(|value| {
    let queue = Arc::clone(&queue);
    thread::spawn(move || assert!(queue.enqueue(numbered(value)).is_ok(), "the queue is open"))
  });
  senders.into_iter().for_each(|sender| sender.join().expect("a sender"));

  assert_eq!(queue.number_of_messages(), 2);
  let consumer = thread::spawn(move || {
    let mut consumer = consumer;
    assert!(consumer.dequeue().is_some(), "two envelopes wait");
    consumer
  });
  let consumer = consumer.join().expect("the consumer");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(rest_of(consumer).len(), 1);
}

/// The consumer takes two envelopes and hands one out while another thread counts. The
/// count never misses the one that stays, and never counts an envelope more than twice.
pub fn a_count_meets_a_take() {
  let (queue, consumer) = queue_with(&[1, 2]);
  let consumer = hand_one_out(consumer, 1);

  let count = queue.number_of_messages();
  assert!((1..=4).contains(&count), "a count of {count} for one or two envelopes");

  drop(consumer.join().expect("the consumer"));
}

/// A sender sends an envelope and the consumer takes it while another thread counts. The
/// consumer never says that it has taken more than the count knows to have been sent.
pub fn a_count_meets_a_send_and_a_take() {
  let (queue, mut consumer) = queue_with(&[]);
  let taker = thread::spawn(move || consumer.dequeue().iter().map(number).collect());
  let count = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || queue.number_of_messages())
  };

  assert!(queue.enqueue(numbered(1)).is_ok(), "the queue is open");

  let count = count.join().expect("the count");
  assert!(count <= 2, "a count of {count} for at most one envelope");
  let taken = taker.join().expect("the consumer");
  let ends = Vec::from([(End::Taken, taken), (End::Drained, numbers(queue.close(None)))]);
  each_ends_once("a_count_meets_a_send_and_a_take", ends, &[1]);
}

/// A queue whose watched atomics have all been looked at, as loom wants it before a model
/// starts its threads.
fn queue_with(values: &[u32]) -> (Arc<OwnQueue>, Box<OwnConsumer>) {
  let queue = Arc::new(OwnQueue::new(true));
  let consumer = queue.take_consumer().expect("the first consumer");
  assert!(!queue.has_messages() && queue.number_of_messages() == 0);
  for value in values {
    assert!(queue.enqueue(numbered(*value)).is_ok(), "the queue is open");
  }
  (queue, Box::new(consumer))
}

/// Hands one envelope out on a thread of its own, which returns the consumer.
fn hand_one_out(mut consumer: Box<OwnConsumer>, expected: u32) -> thread::JoinHandle<Box<OwnConsumer>> {
  thread::spawn(move || {
    assert_eq!(consumer.dequeue().as_ref().map(number), Some(expected));
    consumer
  })
}

fn rest_of(consumer: Box<OwnConsumer>) -> Vec<u32> {
  numbers(consumer.into_rest())
}

fn numbers(envelopes: impl IntoIterator<Item = Envelope>) -> Vec<u32> {
  envelopes.into_iter().map(|envelope| number(&envelope)).collect()
}

/// The lists that the actor of a model writes. loom does not see their locks.
type Numbers = Arc<Mutex<Vec<u32>>>;

/// An actor that notes what it handles and what a closed mailbox leaves it.
struct Recorder {
  handled: Numbers,
  dead: Numbers,
  on_message: fn(&Mailbox<Recorder>),
}

impl MailboxCell for Recorder {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.lock().push(number(&envelope));
    (self.on_message)(mailbox);
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}

  fn route_closed_messages(&mut self, _mailbox: &Mailbox<Self>, rest: Vec<Envelope>) {
    self.dead.lock().extend(numbers(rest));
  }
}

/// A mailbox with a queue of its own, and what became of its messages.
struct World {
  /// Never dropped: that would ask loom's atomics for a `&mut`, which loom does not give.
  mailbox: ManuallyDrop<Arc<Mailbox<Recorder>>>,
  handled: Numbers,
  dead: Numbers,
}

impl World {
  fn new(throughput: u32, on_message: fn(&Mailbox<Recorder>)) -> Self {
    let (handled, dead) = (Numbers::default(), Numbers::default());
    let mailbox = Mailbox::for_actor_with_own_queue(
      OwnQueue::new(true),
      RunLimits::new(Throughput::new(throughput)),
      Weak::new(),
      Arc::new(|_refused: Envelope| {}),
    );
    mailbox.install_cell(Recorder { handled: Arc::clone(&handled), dead: Arc::clone(&dead), on_message });
    assert!(!mailbox.is_closed() && mailbox.link().is_none(), "nobody has run the mailbox");
    assert!(!mailbox.has_messages() && !mailbox.has_system_messages(), "nothing waits yet");
    Self { mailbox: ManuallyDrop::new(Arc::new(mailbox)), handled, dead }
  }

  fn send(&self, values: &[u32]) {
    for value in values {
      assert!(self.mailbox.enqueue(numbered(*value)).is_ok(), "the mailbox is open");
    }
  }

  fn each_ends_once(&self, model: &'static str, drained: Vec<u32>, refused: Vec<u32>, expected: &[u32]) {
    let taken = mem::take(&mut *self.handled.lock());
    let left = mem::take(&mut *self.dead.lock());
    let ends = [(End::Taken, taken), (End::Left, left), (End::Drained, drained), (End::Refused, refused)];
    each_ends_once(model, Vec::from(ends), expected);
  }
}
