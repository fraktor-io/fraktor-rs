// SPDX-License-Identifier: Apache-2.0

//! A sender that finds a mailbox still scheduled while its run ends (#95).
//!
//! The sender puts its message on the queue and then looks at the scheduled
//! bit; the run clears the bit and then looks at the queue. One of them must
//! see what the other did, or the message stays on a queue that nobody runs.
//! The queue's lock used to order the two. A sender takes none now, so only
//! the fence in `Mailbox::can_be_scheduled` does.
//!
//! The mailbox is the kernel's own. loom sees its status word, the front of
//! the list its senders push onto, its gate and the queue's lock.

use alloc::boxed::Box;
use alloc::vec::Vec;

use loom::thread;

use crate::kernel::dispatch::{
  mailbox::{CloseDrain, Mailbox, MailboxCell, MailboxRun, Next, RunOutcome},
  message_queue::UnboundedQueue,
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::{number, numbered};

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["message_queue/unbounded_queue.rs", "mailbox/status.rs"];

/// A run handles the first message while a sender sends the second. Whoever
/// wins the scheduled bit runs the mailbox, as its dispatcher would. Both
/// messages are handled, in order, whatever the two see of each other.
pub fn a_message_comes_while_a_run_ends() {
  let mailbox = mailbox();
  assert!(mailbox.enqueue(numbered(1)).is_ok(), "the mailbox is open");
  let run = Mailbox::try_schedule(&mailbox);
  assert!(run.is_some(), "nobody else schedules the mailbox yet");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      assert!(mailbox.enqueue(numbered(2)).is_ok(), "the mailbox is open");
      run_until_idle(Mailbox::try_schedule(&mailbox));
    })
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
    thread::spawn(move || mailbox.enqueue(numbered(1)).err().map(|refused| number(&refused)))
  };

  let drained: Vec<u32> = mailbox.close().messages.iter().map(number).collect();
  let refused = sender.join().expect("the sender");

  let ended: Vec<u32> = drained.into_iter().chain(refused).collect();
  assert_eq!(ended, [1], "the message is drained or refused, once");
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

/// A mailbox that hands one message to its actor per run, so that a run ends
/// after each.
fn mailbox() -> Arc<Mailbox<Recorder>> {
  let mailbox = Mailbox::for_actor(
    Arc::new(UnboundedQueue::new(&LoomLockFactory)),
    RunLimits::new(Throughput::new(1)),
    &LoomLockFactory,
    Weak::new(),
    Arc::new(|_refused: Envelope| {}),
  );
  mailbox.put_back_cell(Box::new(Recorder::default()));
  assert!(!mailbox.has_messages() && !mailbox.is_closed());
  Arc::new(mailbox)
}

fn run_until_idle(mut next: Option<MailboxRun<Recorder>>) {
  while let Some(run) = next {
    next = match run.run(&mut (), None).outcome {
      | RunOutcome::Again(again) => Some(again),
      | RunOutcome::Idle => None,
    };
  }
}
