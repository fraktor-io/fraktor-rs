// SPDX-License-Identifier: Apache-2.0

//! The messages of a balancing team, whose members look at one queue and at
//! each other's scheduled bits without a common lock (#70).

use alloc::boxed::Box;

use loom::thread;

use crate::kernel::dispatch::{
  balancing_dispatcher::BalancingTeam,
  mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunOutcome},
  message_queue::UnboundedQueue,
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::numbered;

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["message_queue/unbounded_queue.rs", "mailbox/status.rs"];

/// The run of one member ends while a sender sends to another one that stays
/// busy. The sender finds the first member idle, or its run finds the message.
pub fn a_message_for_a_busy_member_meets_the_end_of_a_run() {
  let team = team();
  let [busy, ending] = [member(&team), member(&team)];
  let (held, run) = both_reserved(&team, &busy, &ending);
  let sender = {
    let busy = Arc::clone(&busy);
    thread::spawn(move || {
      assert!(busy.enqueue(numbered(2)).is_ok(), "the team takes every message");
      run_until_idle(Mailbox::reserve_for_message(&busy));
    })
  };

  run_until_idle(Some(run));
  sender.join().expect("the sender");

  assert_nothing_is_stranded(&team);
  drop(held);
}

/// The run of one member ends while a message comes to the queue that nobody
/// has asked a member for yet, as one that an attached actor kept. Whoever
/// brings it wakes a member without a reservation of its own before.
pub fn a_kept_message_meets_the_end_of_a_run() {
  let team = team();
  let [busy, ending] = [member(&team), member(&team)];
  let (held, run) = both_reserved(&team, &busy, &ending);
  let mover = {
    let busy = Arc::clone(&busy);
    thread::spawn(move || {
      assert!(busy.enqueue(numbered(2)).is_ok(), "the team takes every message");
      run_until_idle(busy.reserve_teammate());
    })
  };

  run_until_idle(Some(run));
  mover.join().expect("whoever moves the message");

  assert_nothing_is_stranded(&team);
  drop(held);
}

/// Reserves both members, and leaves one message on the queue for the run of
/// `ending`.
fn both_reserved(
  team: &Arc<BalancingTeam<Worker>>,
  busy: &Arc<Mailbox<Worker>>,
  ending: &Arc<Mailbox<Worker>>,
) -> (MailboxRun<Worker>, MailboxRun<Worker>) {
  assert!(busy.enqueue(numbered(1)).is_ok(), "the team takes every message");
  let held = Mailbox::try_schedule(busy).expect("nobody else schedules it");
  let run = Mailbox::try_schedule(ending).expect("nobody else schedules it");
  assert!(team.queue().has_messages());
  (held, run)
}

fn assert_nothing_is_stranded(team: &BalancingTeam<Worker>) {
  let stranded = team.queue().number_of_messages();
  assert_eq!(stranded, 0, "an idle member stands beside {stranded} message(s) on the shared queue");
}

struct Worker;

impl MailboxCell for Worker {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {
    unreachable!("no model sends a system message")
  }
}

fn team() -> Arc<BalancingTeam<Worker>> {
  Arc::new(BalancingTeam::new(Arc::new(UnboundedQueue::new(&LoomLockFactory)), true, &LoomLockFactory))
}

/// A member that takes one message per run.
fn member(team: &Arc<BalancingTeam<Worker>>) -> Arc<Mailbox<Worker>> {
  let mailbox = Mailbox::for_actor(
    Arc::clone(team.queue()),
    RunLimits::new(Throughput::new(1)),
    &LoomLockFactory,
    Weak::new(),
    Arc::new(|_refused: Envelope| {}),
  )
  .with_team(Some(Arc::clone(team)));
  mailbox.put_back_cell(Box::new(Worker));
  let mailbox = Arc::new(mailbox);
  Mailbox::attach(&mailbox);
  mailbox
}

fn run_until_idle(mut next: Option<MailboxRun<Worker>>) {
  while let Some(run) = next {
    next = match run.run(&mut (), None).outcome {
      | RunOutcome::Again(again) => Some(again),
      | RunOutcome::Idle => None,
    };
  }
}
