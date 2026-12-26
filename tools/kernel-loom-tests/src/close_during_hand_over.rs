// SPDX-License-Identifier: Apache-2.0

//! The close of a mailbox while a thread hands it to the executor that it
//! knows (#101).
//!
//! The mailbox, its hand-over and its close are the kernel's own. loom sees the
//! slot that keeps the executor, the word of the waiting run, and the status
//! ([`WATCHED`]). No lock orders the two sides.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem;
use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};
use loom::thread;
use spin::Mutex;

use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  mailbox::{Mailbox, MailboxCell, MailboxRun, Next, ReservationTracker, RunOutcome},
  message_queue::UnboundedQueue,
  pool::{DispatcherPool, ExecutorLink, SlotRunner},
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::executor::SettleAttention;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::numbered;

/// The files whose atomics loom sees in this model.
///
/// Leaving out one memory order does not break the model: the sender and the close
/// both change the waiting run with `SeqCst`, and the acquiring and releasing half
/// alone, or the one order alone, already shows one of them to the other.
pub const WATCHED: &[&str] = &["mailbox/cell_slot.rs", "mailbox/waiting_run.rs", "mailbox/status.rs"];

/// How a send met the close.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Met {
  /// The close was first, and the message was refused or left to it.
  BeforeTheRun,
  /// The close came after the sender had reserved the run, so the sender or the
  /// close gave that run up.
  DuringTheHandOver,
  /// The executor got the mailbox.
  AfterTheHandOver,
}

/// How often loom has seen each of [`Met`], over all its interleavings.
static SEEN: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];

/// Returns how often a send has met the close as `met` in the models so far.
pub fn seen(met: Met) -> usize {
  SEEN[met as usize].load(Ordering::Relaxed)
}

/// An actor that ignores its messages.
struct Idler;

impl MailboxCell for Idler {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {
    unreachable!("no model sends a system message")
  }
}

/// An executor that keeps what it takes until the model runs it.
#[derive(Default)]
struct Held(Mutex<Vec<Runnable>>);

impl Held {
  fn run_all(&self) {
    let tasks = mem::take(&mut *self.0.lock());
    tasks.into_iter().for_each(Runnable::run);
  }
}

impl DispatcherExecutor for Held {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

/// The way into a system that runs the mailbox at once.
struct Entrance;

impl SlotRunner<Idler> for Entrance {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<Idler>, link: &ExecutorLink<Idler>) {
    if let RunOutcome::Again(again) = run.run(&mut (), None).outcome {
      assert!(link.hand_over(again), "the executor takes everything");
    }
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<Idler>>> {
    Some(Arc::new(Self))
  }
}

/// A mailbox that has been handed over once closes while a sender hands it over
/// again and the executor runs it.
pub fn a_mailbox_closes_while_it_is_handed_over_and_runs() {
  a_mailbox_closes_during(|mailbox, executor| {
    let met = send(mailbox, executor);
    executor.run_all();
    met
  });
}

/// The same with an executor that has run nothing yet when both are done.
pub fn a_mailbox_closes_while_it_is_handed_over() {
  a_mailbox_closes_during(send);
}

/// Whichever comes first, the closed mailbox keeps neither a run nor its
/// executor, and every run gives its share back.
fn a_mailbox_closes_during(hand_over: fn(&Arc<Mailbox<Idler>>, &Held) -> Met) {
  let executor = Arc::new(Held::default());
  let manual = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let pool = DispatcherPool::with_dispatchers(Vec::new(), None, None, Box::new(|_| {}), &LoomLockFactory);
  let slot = pool.add(Arc::clone(&executor) as Arc<dyn DispatcherExecutor>);
  manual.install_pool(pool, Arc::new(Entrance));
  let reservations = Arc::new(ReservationTracker::new(&LoomLockFactory, Arc::new(SettleAttention::new())));
  let mailbox = Mailbox::for_actor(
    Arc::new(UnboundedQueue::new(&LoomLockFactory)),
    RunLimits::new(Throughput::new(1)),
    Arc::downgrade(&manual),
    Arc::new(|_refused: Envelope| {}),
  )
  .with_reservations(Arc::clone(&reservations))
  .with_pinned_slot(slot);
  mailbox.put_back_cell(Box::new(Idler));
  mailbox.enter_table();
  let mailbox = Arc::new(mailbox);
  assert_eq!(send(&mailbox, &executor), Met::AfterTheHandOver);
  executor.run_all();
  assert_eq!(Arc::strong_count(&executor), 3, "the model, the pool and the mailbox have the executor");

  let sender = {
    let (mailbox, executor) = (Arc::clone(&mailbox), Arc::clone(&executor));
    thread::spawn(move || hand_over(&mailbox, &executor))
  };
  drop(mailbox.close());
  assert!(mailbox.link().is_none(), "a closed mailbox knows its executor");
  let met = sender.join().expect("the sender");
  SEEN[met as usize].fetch_add(1, Ordering::Relaxed);

  assert!(!mailbox.has_waiting_run(), "a closed mailbox keeps a run");
  assert!(mailbox.link().is_none(), "a hand-over has brought the executor back");
  assert_eq!(reservations.live(), 0, "a run has kept its share of the live work");
  executor.run_all();
  assert_eq!(Arc::strong_count(&executor), 1, "something still keeps the executor");
  // Its drop would ask loom's atomics for a `&mut`, which loom does not give.
  mem::forget(mailbox);
}

/// Sends a message as an actor reference does, unless the mailbox has closed.
fn send(mailbox: &Arc<Mailbox<Idler>>, executor: &Held) -> Met {
  if mailbox.enqueue(numbered(1)).is_err() {
    return Met::BeforeTheRun;
  }
  let Some(run) = Mailbox::try_schedule(mailbox) else {
    return Met::BeforeTheRun;
  };
  assert!(run.hand_over(), "the executor takes everything");
  let is_taken = !executor.0.lock().is_empty();
  if is_taken {
    Met::AfterTheHandOver
  } else {
    Met::DuringTheHandOver
  }
}
