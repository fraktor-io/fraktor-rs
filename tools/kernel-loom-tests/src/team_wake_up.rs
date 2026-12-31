// SPDX-License-Identifier: Apache-2.0

//! The messages of a balancing team, whose members look at one queue and at
//! each other's scheduled bits without a common lock (#70).

use loom::thread;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::{
  RunLimits, SystemMessage, Throughput,
  balancing_dispatcher::BalancingTeam,
  calling_thread::{CountedTask, ManualExecutor, ManualTask},
  mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunOutcome},
  message_queue::{UnboundedQueue, UnstartedQueue},
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::numbered;

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["sync/atomic_list.rs", "mailbox/status.rs"];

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
/// has asked a member for yet, as the notice of a watched actor that its
/// watcher queues itself. Whoever brings it wakes a member without a
/// reservation of its own before.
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

/// A member starts and hands on the message it has kept, while the executor ends its first
/// run and a teammate that stays busy puts another message on the shared queue. The first run,
/// the start or the teammate finds each of them (`RepointableActorRef.scala:224-250`, #3932).
pub fn a_message_for_the_team_meets_the_start_of_a_member() {
  let team = team();
  let busy = member(&team);
  let held = held_run(&team, &busy);
  let executor = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
  let starting = attached(&team, Arc::downgrade(&executor));
  assert!(starting.enqueue(numbered(1)).is_ok(), "the member keeps the message");
  assert!(Mailbox::reserve_for_message(&starting).is_none(), "the message is left to the start");
  assert!(!team.queue().has_messages(), "the team does not know the message yet");
  let first_run = {
    let executor = Arc::clone(&executor);
    thread::spawn(move || run_next(&executor))
  };
  let sender = {
    let busy = Arc::clone(&busy);
    thread::spawn(move || {
      assert!(busy.enqueue(numbered(2)).is_ok(), "the team takes every message");
      run_until_idle(Mailbox::reserve_for_message(&busy));
    })
  };

  let replace = || drop(starting.build_unstarted_queue(&ActorRef::ignore(), |_| panic!("nothing is refused"), |_| {}));
  let hand_on = |mailbox: &_| assert!(Mailbox::schedule_for_message(mailbox).is_none());
  assert!(Mailbox::start(&starting, replace, hand_on));
  first_run.join().expect("the thread of the executor");
  sender.join().expect("the sender");
  while run_next(&executor) {}

  assert_nothing_is_stranded(&team);
  drop(held);
}

/// Keeps `busy` reserved while the queue of the team is empty.
fn held_run(team: &BalancingTeam<Worker>, busy: &Arc<Mailbox<Worker>>) -> MailboxRun<Worker> {
  assert!(busy.enqueue(numbered(0)).is_ok(), "the team takes every message");
  let held = Mailbox::try_schedule(busy).expect("nobody else schedules it");
  assert!(team.queue().dequeue().is_some());
  held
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

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, message: SystemMessage) {
    assert!(matches!(message, SystemMessage::Create { .. }), "no model sends a system message");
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
    Weak::new(),
    Arc::new(|_refused: Envelope| {}),
  )
  .with_team(Some(Arc::clone(team)));
  mailbox.install_cell(Worker);
  let mailbox = Arc::new(mailbox);
  Mailbox::attach(&mailbox);
  mailbox
}

/// A member that keeps what is sent to it until it starts.
fn attached(team: &Arc<BalancingTeam<Worker>>, executor: Weak<ManualExecutor<Worker>>) -> Arc<Mailbox<Worker>> {
  let unstarted = Arc::new(UnstartedQueue::shared(Arc::clone(team.queue()), &LoomLockFactory));
  let mailbox = Mailbox::for_actor(
    Arc::new(Arc::clone(&unstarted)),
    RunLimits::new(Throughput::new(1)),
    executor,
    Arc::new(|_refused: Envelope| {}),
  )
  .with_team(Some(Arc::clone(team)))
  .with_unstarted_queue(unstarted)
  .with_deferred_start(true);
  mailbox.install_cell(Worker);
  assert!(!mailbox.is_closed() && !mailbox.is_started() && !mailbox.has_system_messages());
  Arc::new(mailbox)
}

/// Runs the mailbox that waits first, and returns whether one did.
fn run_next(executor: &Arc<ManualExecutor<Worker>>) -> bool {
  match ManualExecutor::pop(executor).map(CountedTask::into_task) {
    | Some(ManualTask::Run(run)) => {
      run_until_idle(Some(run));
      true
    },
    | _ => false,
  }
}

fn run_until_idle(mut next: Option<MailboxRun<Worker>>) {
  while let Some(run) = next {
    next = match run.run(&mut (), None).outcome {
      | RunOutcome::Again(again) => Some(again),
      | RunOutcome::Idle => None,
    };
  }
}
