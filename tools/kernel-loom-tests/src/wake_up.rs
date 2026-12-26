// SPDX-License-Identifier: Apache-2.0

//! A sender that finds a mailbox still scheduled while its run ends (#95).
//!
//! The sender puts its message on the queue and then looks at the scheduled
//! bit; the run clears the bit and then looks at the queue. One of them must
//! see what the other did, or the message stays on a queue that nobody runs.
//! The queue's lock used to order the two. A sender takes none now, so only
//! the fence in `Mailbox::can_be_scheduled` does.
//!
//! A sender that loses the bit leaves its message to the run that has it, and
//! so does the end of a system that tells an actor to stop. The end asks the
//! count of the live work whether anything is left to run. So a run must be in
//! that count from before its bit is up (#2532).
//!
//! The mailbox and the count are the kernel's own. loom sees the status word
//! of the mailbox, the fronts of the lists its senders push onto, its gate, the
//! queue's lock, and the count.

use alloc::boxed::Box;
use alloc::vec::Vec;

use loom::thread;

use crate::kernel::dispatch::{
  mailbox::{CloseDrain, Mailbox, MailboxCell, MailboxRun, Next, ReservationTracker, RunOutcome},
  message_queue::UnboundedQueue,
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::executor::SettleAttention;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::{number, numbered};

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["sync/atomic_list.rs", "mailbox/status.rs", "mailbox/reservation_tracker.rs"];

/// A run handles the first message while a sender sends the second. Whoever
/// wins the scheduled bit runs the mailbox, as its dispatcher would. Both
/// messages are handled, in order, whatever the two see of each other.
pub fn a_message_comes_while_a_run_ends() {
  a_send_meets_the_end_of_a_run(|mailbox| {
    assert!(mailbox.enqueue(numbered(2)).is_ok(), "the mailbox is open");
    Mailbox::try_schedule(mailbox)
  });
}

/// The same with a sender that pushes without a failure catcher (#101). Its one
/// fence comes with the push, and it leaves the message to a run that has the
/// scheduled bit without trying for the bit.
pub fn a_plain_push_comes_while_a_run_ends() {
  a_send_meets_the_end_of_a_run(|mailbox| {
    let Ok(may_need_a_run) = mailbox.push_plainly(numbered(2)) else { panic!("the queue is plain and open") };
    if may_need_a_run {
      Mailbox::try_schedule_after_fence(mailbox)
    } else {
      None
    }
  });
}

fn a_send_meets_the_end_of_a_run(send: fn(&Arc<Mailbox<Recorder>>) -> Option<MailboxRun<Recorder>>) {
  let mailbox = mailbox();
  assert!(mailbox.enqueue(numbered(1)).is_ok(), "the mailbox is open");
  let run = Mailbox::try_schedule(&mailbox);
  assert!(run.is_some(), "nobody else schedules the mailbox yet");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || run_until_idle(send(&mailbox)))
  };

  run_until_idle(run);
  sender.join().expect("the sender");

  let CloseDrain { messages, cell, .. } = mailbox.close();
  let stranded: Vec<u32> = messages.iter().map(number).collect();
  assert!(stranded.is_empty(), "nobody runs the mailbox, and its queue still holds {stranded:?}");
  assert_eq!(cell.expect("the last run put the cell back").handled, [1, 2]);
}

/// A sender meets the close of the mailbox. Its message ends once: drained by
/// the close, or handed back.
pub fn a_message_comes_while_the_mailbox_closes() {
  let mailbox = mailbox();
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      let mut refused = Vec::new();
      if let Err(back) = mailbox.enqueue(numbered(1)) {
        back.for_each(|envelope| refused.push(number(&envelope)));
      }
      refused
    })
  };

  let drained: Vec<u32> = mailbox.close().messages.iter().map(number).collect();
  let refused = sender.join().expect("the sender");

  let ended: Vec<u32> = drained.into_iter().chain(refused).collect();
  assert_eq!(ended, [1], "the message is drained or refused, once");
}

/// A message is in the mailbox, and two contexts try for the run that handles
/// it. Whoever does not win asks the count whether anything is left to run, as
/// the end of a system does. When nothing is, the message has been handled.
pub fn a_context_leaves_the_message_to_a_run() {
  two_contexts_try_for_the_run(|system| Mailbox::try_schedule(&system.mailbox));
}

/// The same with contexts that take the bit first and count their run after
/// that.
pub fn a_context_leaves_the_message_to_a_run_that_counts_late() {
  two_contexts_try_for_the_run(|system| {
    if !system.mailbox.reserve() {
      return None;
    }
    assert!(system.reservations.try_acquire(), "the end is not complete yet");
    Some(MailboxRun::new(Arc::clone(&system.mailbox)))
  });
}

fn two_contexts_try_for_the_run(schedule: fn(&System) -> Option<MailboxRun<Recorder>>) {
  let system = System::new();
  assert!(system.mailbox.enqueue(numbered(1)).is_ok(), "the mailbox is open");
  let other = {
    let system = system.clone();
    thread::spawn(move || run_until_idle(schedule(&system)))
  };

  let run = schedule(&system);
  if run.is_none() && system.reservations.live() == 0 {
    assert!(!system.mailbox.has_messages(), "nothing is live, and the message still waits for its run");
  }
  run_until_idle(run);

  other.join().expect("the other context");
  assert_eq!(system.reservations.live(), 0, "every run gives its place back");
}

/// A mailbox whose runs count as live work of its system.
#[derive(Clone)]
struct System {
  mailbox: Arc<Mailbox<Recorder>>,
  reservations: Arc<ReservationTracker>,
}

impl System {
  fn new() -> Self {
    let reservations = Arc::new(ReservationTracker::new(&LoomLockFactory, Arc::new(SettleAttention::new())));
    let mailbox = Arc::new(new_mailbox().with_reservations(Arc::clone(&reservations)));
    assert!(!mailbox.has_messages() && reservations.live() == 0);
    Self { mailbox, reservations }
  }
}

/// The actor of the models: it notes what it is handed.
#[derive(Default)]
struct Recorder {
  handled: Vec<u32>,
}

impl MailboxCell for Recorder {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.push(number(&envelope));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {
    unreachable!("no model sends a system message")
  }
}

fn mailbox() -> Arc<Mailbox<Recorder>> {
  Arc::new(new_mailbox())
}

/// A mailbox that hands one message to its actor per run, so that a run ends
/// after each. Its watched atomics have all been looked at, as loom wants it
/// before a model starts its threads.
fn new_mailbox() -> Mailbox<Recorder> {
  let mailbox = Mailbox::for_actor(
    Arc::new(UnboundedQueue::new(&LoomLockFactory)),
    RunLimits::new(Throughput::new(1)),
    Weak::new(),
    Arc::new(|_refused: Envelope| {}),
  )
  .with_plain_queue(true);
  mailbox.put_back_cell(Box::new(Recorder::default()));
  assert!(!mailbox.is_closed());
  assert!(!mailbox.has_messages() && !mailbox.has_system_messages(), "nothing waits yet");
  mailbox
}

/// Runs a mailbox while its runs ask to run again, as a thread of its
/// dispatcher does.
pub(crate) fn run_until_idle<C>(mut next: Option<MailboxRun<C>>)
where
  C: for<'a> MailboxCell<Env<'a> = ()>,
{
  while let Some(run) = next {
    next = match run.run(&mut (), None).outcome {
      | RunOutcome::Again(again) => Some(again),
      | RunOutcome::Idle => None,
    };
  }
}
