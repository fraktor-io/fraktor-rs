// SPDX-License-Identifier: Apache-2.0

//! The system messages of a mailbox, whose senders take no lock, with the
//! senders, the run that takes them and a close from outside on threads of
//! their own (#2439).
//!
//! `specs/system_message_list.qnt` goes through the steps of all of them as if
//! every thread saw the latest value. Here loom also tries every older value
//! that the memory orders in the source let a load return.
//!
//! The first three models have the list alone, with a number behind each node
//! that loom watches. The others have the kernel's own mailbox.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::Cell;

use loom::thread;

use crate::kernel::dispatch::{
  calling_thread::{CountedTask, ManualExecutor, ManualTask},
  mailbox::{CloseDrain, Mailbox, MailboxCell, MailboxRun, Next},
  message_queue::{MessageQueue, UnboundedQueue},
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::atomic_list::{AtomicList, EarliestFirst};
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::{number, numbered};
use crate::wake_up::run_until_idle;

/// The files whose atomics loom sees in the models of the list alone.
pub const LIST: &[&str] = &["sync/atomic_list.rs"];
/// The files whose atomics loom sees in the models of the mailbox.
pub const MAILBOX: &[&str] = &["sync/atomic_list.rs", "mailbox/status.rs", "mailbox/run.rs", "dispatch/mailbox.rs"];

/// Two senders put a value each on the list while a run takes it and it closes
/// from outside. Every value ends once: with the run, with the close, or back
/// with its sender. A run that takes a closed list leaves it closed.
pub fn two_senders_meet_a_run_and_a_close() {
  let list = list();
  let senders = [1, 2].map(|value| {
    let list = Arc::clone(&list);
    thread::spawn(move || refused(list.push(numbered(value))))
  });
  let run = {
    let list = Arc::clone(&list);
    thread::spawn(move || numbers(list.take().reversed()))
  };

  let closed = numbers(list.close().reversed());
  let refused = senders.map(|sender| sender.join().expect("a sender"));
  let taken = run.join().expect("the run");

  let mut ended: Vec<u32> = taken.into_iter().chain(closed).chain(refused.into_iter().flatten()).collect();
  ended.sort_unstable();
  assert_eq!(ended, [1, 2], "each value ends with the run, with the close or with its sender, once");
  assert!(list.is_closed(), "the run leaves a closed list closed");
}

/// A run puts the second value back, as it does when it unwinds, while a third
/// one comes and the list closes. Wherever the two end, they end there once,
/// and the second is ahead of the third.
pub fn a_rest_goes_back_while_a_sender_and_a_close_come() {
  let list = list();
  for value in [1, 2] {
    assert!(list.push(numbered(value)).is_ok(), "the list is open");
  }
  let mut rest = list.take().reversed();
  assert_eq!(rest.next().as_ref().map(number), Some(1));
  let sender = {
    let list = Arc::clone(&list);
    thread::spawn(move || refused(list.push(numbered(3))))
  };
  let close = {
    let list = Arc::clone(&list);
    thread::spawn(move || numbers(list.close().reversed()))
  };

  let dropped = list.put_back(rest).err().map(numbers).unwrap_or_default();
  let refused = sender.join().expect("the sender");
  let closed = close.join().expect("the close");

  let ended: Vec<u32> = dropped.into_iter().chain(closed).chain(refused).collect();
  assert_eq!(ended, [2, 3], "the rest is ahead of what came since, and each value ends once");
}

/// A run puts a value back, and the next run takes it on another thread. The
/// put-back writes the links of the nodes, which loom does not see. So the
/// value is one that the first run has written itself.
pub fn the_next_run_takes_a_rest_on_another_thread() {
  let (list, own) = (list(), AtomicList::new());
  let next_run = {
    let list = Arc::clone(&list);
    thread::spawn(move || numbers(list.take().reversed()))
  };

  assert!(own.push(numbered(1)).is_ok(), "the list is open");
  assert!(list.put_back(own.take().reversed()).is_ok(), "the list is open");
  let taken = next_run.join().expect("the next run");
  let left = numbers(list.close().reversed());

  assert_eq!([taken, left].concat(), [1], "the value ends once");
}

/// A run handles the first system message while a sender sends the second.
/// Whoever wins the scheduled bit runs the mailbox, as its dispatcher would.
/// Both messages are handled, in order, whatever the two see of each other.
pub fn a_system_message_comes_while_a_run_ends() {
  let mailbox = mailbox(Weak::new(), false);
  assert!(mailbox.system_enqueue(SystemMessage::Create { failure: None }).is_ok(), "the mailbox is open");
  let first_run = Mailbox::try_schedule(&mailbox);
  assert!(first_run.is_some(), "nobody else schedules the mailbox yet");
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || run_until_idle(send_suspend(&mailbox)))
  };

  run_until_idle(first_run);
  sender.join().expect("the sender");

  assert_both_handled(&mailbox);
}

/// The parent starts an actor that has waited for it, while a sender sends a
/// system message. `Create` goes ahead of it, whenever it comes. A sender that
/// still finds the actor not started leaves its message to the parent's run,
/// which may be about to end. A run that the sender wins comes last here.
pub fn a_system_message_comes_while_the_actor_starts() {
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let mailbox = mailbox(Arc::downgrade(&executor), true);
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || send_suspend(&mailbox))
  };

  Mailbox::point_and_enqueue_create(&mailbox, |mailbox| assert!(Mailbox::schedule(mailbox).is_none()));
  while run_next(&executor) {}
  run_until_idle(sender.join().expect("the sender"));

  assert_both_handled(&mailbox);
}

/// The same with a thread of the executor, which may have ended the first run before the
/// parent counts the actor as started (#3873). A sender that comes between the two leaves
/// its message to the parent, which looks again behind the start. The message asks for one
/// run at most: the sender does it or the parent, never both.
pub fn a_first_run_ends_while_the_actor_starts() {
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let mailbox = mailbox(Arc::downgrade(&executor), true);
  let first_run = {
    let executor = Arc::clone(&executor);
    thread::spawn(move || run_next(&executor))
  };
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      let run = send_suspend(&mailbox);
      let has_asked = run.is_some();
      run_until_idle(run);
      has_asked
    })
  };

  let handed_on = Cell::new(0);
  Mailbox::point_and_enqueue_create(&mailbox, |mailbox| {
    handed_on.set(handed_on.get() + 1);
    assert!(Mailbox::schedule(mailbox).is_none());
  });
  first_run.join().expect("the thread of the executor");
  let has_asked = sender.join().expect("the sender");
  while run_next(&executor) {}

  assert!(handed_on.get() + usize::from(has_asked) <= 1, "one message asks for one run at most");
  assert_both_handled(&mailbox);
}

/// The same with a message that has waited for the start, as one that the actor sends itself
/// in its first run does. When the start hands on the system message as well, that one came
/// before the end of the start, so the actor takes it first: no run takes the kept message
/// ahead of it, whether it saw the actor start or not (`RepointableActorRef.scala:224-250`,
/// #3932). And nobody loses either of them.
pub fn a_kept_message_waits_behind_the_system_message_of_the_start() {
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let mailbox = mailbox(Arc::downgrade(&executor), true);
  assert!(mailbox.enqueue(numbered(1)).is_ok(), "the mailbox is open");
  assert!(Mailbox::try_schedule(&mailbox).is_none(), "the message is left to the start");
  let first_run = {
    let executor = Arc::clone(&executor);
    thread::spawn(move || run_next(&executor))
  };
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || run_until_idle(send_suspend(&mailbox)))
  };

  let handed_on = Cell::new(0);
  Mailbox::point_and_enqueue_create(&mailbox, |mailbox| {
    handed_on.set(handed_on.get() + 1);
    assert!(Mailbox::schedule(mailbox).is_none());
  });
  first_run.join().expect("the thread of the executor");
  sender.join().expect("the sender");
  while run_next(&executor) {}

  let mut handled = handled(&mailbox);
  if handed_on.get() == 1 {
    // The sender came behind the start, so the two may take either place.
    handled[1..].sort_unstable();
  }
  assert_eq!(handled, ["Create { failure: None }", "Suspend", "message 1"], "handed on {}", handed_on.get());
}

/// A system message meets the close of its mailbox. It ends once, with the
/// close or back with its sender, and a sender that gets it back finds the
/// mailbox closed.
pub fn a_system_message_meets_the_close_of_its_mailbox() {
  let mailbox = mailbox(Weak::new(), false);
  let sender = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      let refused = mailbox.system_enqueue(SystemMessage::Suspend).is_err();
      (refused, mailbox.is_closed())
    })
  };

  let drained = mailbox.close().system.len();
  let (refused, looks_closed) = sender.join().expect("the sender");

  assert_eq!(drained + usize::from(refused), 1, "the message is drained or refused, once");
  assert!(looks_closed || !refused, "a mailbox that looks open turns a message away");
}

/// The actor of the models: it notes the messages it is handed.
#[derive(Default)]
pub(crate) struct Recorder {
  handled: Vec<String>,
}

impl MailboxCell for Recorder {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.push(format!("message {}", number(&envelope)));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, message: SystemMessage) {
    self.handled.push(format!("{message:?}"));
  }
}

fn list() -> Arc<AtomicList<Envelope>> {
  let list = Arc::new(AtomicList::new());
  assert!(!list.holds_value());
  list
}

fn numbers(values: EarliestFirst<Envelope>) -> Vec<u32> {
  values.map(|envelope| number(&envelope)).collect()
}

fn refused(pushed: Result<(), Envelope>) -> Option<u32> {
  pushed.err().map(|envelope| number(&envelope))
}

/// A mailbox whose watched atomics have all been looked at, as loom wants it
/// before a model starts its threads.
fn mailbox(executor: Weak<ManualExecutor<Recorder>>, deferred: bool) -> Arc<Mailbox<Recorder>> {
  let queue = Arc::new(UnboundedQueue::new(&LoomLockFactory));
  Arc::new(mailbox_with(queue, executor, deferred))
}

/// The same with `queue`.
pub(crate) fn mailbox_with(
  queue: Arc<dyn MessageQueue>,
  executor: Weak<ManualExecutor<Recorder>>,
  deferred: bool,
) -> Mailbox<Recorder> {
  let limits = RunLimits::new(Throughput::new(1));
  let mailbox =
    Mailbox::for_actor(queue, limits, executor, Arc::new(|_refused: Envelope| {})).with_deferred_start(deferred);
  mailbox.install_cell(Recorder::default());
  assert!(!mailbox.is_closed() && mailbox.is_started() != deferred);
  assert!(!mailbox.has_messages() && !mailbox.has_system_messages(), "nothing waits yet");
  mailbox
}

/// Runs the mailbox that waits first, and returns whether one did.
pub(crate) fn run_next(executor: &Arc<ManualExecutor<Recorder>>) -> bool {
  match ManualExecutor::pop(executor).map(CountedTask::into_task) {
    | Some(ManualTask::Run(run)) => {
      run_until_idle(Some(run));
      true
    },
    | _ => false,
  }
}

/// Sends the second system message. A sender that wins the scheduled bit gets
/// the run of the mailbox.
fn send_suspend(mailbox: &Arc<Mailbox<Recorder>>) -> Option<MailboxRun<Recorder>> {
  assert!(mailbox.system_enqueue(SystemMessage::Suspend).is_ok(), "the mailbox is open");
  Mailbox::try_schedule(mailbox)
}

fn assert_both_handled(mailbox: &Mailbox<Recorder>) {
  assert_eq!(handled(mailbox), ["Create { failure: None }", "Suspend"]);
}

/// Closes the mailbox, which holds nothing any more, and returns what the actor was handed.
pub(crate) fn handled(mailbox: &Mailbox<Recorder>) -> Vec<String> {
  let CloseDrain { messages, system, cell, .. } = mailbox.close();
  assert!(system.is_empty(), "nobody runs the mailbox, and its list still holds {:?}", *system);
  let messages: Vec<u32> = messages.iter().map(number).collect();
  assert!(messages.is_empty(), "nobody runs the mailbox, and its queue still holds {messages:?}");
  cell.expect("the last run put the cell back").handled.clone()
}
