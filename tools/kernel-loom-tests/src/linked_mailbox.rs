// SPDX-License-Identifier: Apache-2.0

//! A mailbox that knows its executor, for the models that hand it over again
//! (#101). The mailbox, its link and its pool are the kernel's own.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;
use core::time::Duration;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use spin::Mutex;

use crate::kernel::actor::scheduler::WeakScheduler;
use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  mailbox::{HandledRun, Mailbox, MailboxCell, MailboxRun, Next, ReservationTracker},
  message_queue::UnboundedQueue,
  pool::{DispatcherPool, ExecutorLink, LazyDispatcherExecutor, LazyDispatcherPrerequisites, SlotRunner},
  RunLimits, SystemMessage, Throughput,
};
use crate::kernel::executor::SettleAttention;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::loom_lock_factory::LoomLockFactory;
use crate::numbered_envelope::numbered;

/// An actor that ignores its messages.
pub(crate) struct Idler;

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
pub(crate) struct Held(Mutex<Vec<Runnable>>);

impl Held {
  pub(crate) fn run_all(&self) {
    let tasks = mem::take(&mut *self.0.lock());
    tasks.into_iter().for_each(Runnable::run);
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.0.lock().is_empty()
  }
}

impl DispatcherExecutor for Held {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

/// The executor of the pinned dispatcher. Whoever keeps it keeps one reference
/// to the [`Held`] of the model.
struct Pinned(Arc<Held>);

impl DispatcherExecutor for Pinned {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.execute(task)
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

/// Gives its one executor away, so that the factory, which the dispatcher keeps,
/// does not count among those that have the executor.
struct GivesOne(Mutex<Option<Pinned>>);

impl DispatcherExecutorFactory for GivesOne {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    unreachable!("the dispatcher is pinned")
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.0.lock().take().expect("the dispatcher makes its executor once"))
  }
}

/// A pinned dispatcher on `executor`. It has no scheduler, so it shuts its
/// executor down as soon as its mailbox closes.
fn pinned_dispatcher(executor: &Arc<Held>) -> Arc<LazyDispatcherExecutor> {
  let factory = GivesOne(Mutex::new(Some(Pinned(Arc::clone(executor)))));
  let prerequisites =
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &LoomLockFactory };
  LazyDispatcherExecutor::pinned(String::from("pinned"), Arc::new(factory), None, Duration::ZERO, prerequisites)
}

/// The way into a system that runs the mailbox at once.
struct Entrance;

impl SlotRunner<Idler> for Entrance {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<Idler>) -> Option<HandledRun<Idler>> {
    Some(run.handle(&mut (), || false))
  }

  fn follow_up(&self, again: Option<MailboxRun<Idler>>, link: &ExecutorLink<Idler>) {
    if let Some(again) = again {
      assert!(link.hand_over(again).is_none(), "the executor takes everything");
    }
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<Idler>>> {
    Some(Arc::new(Self))
  }
}

/// A mailbox that has been handed over once and has had that run, so that it is
/// idle and has its link.
pub(crate) struct LinkedMailbox {
  pub(crate) mailbox: Arc<Mailbox<Idler>>,
  pub(crate) executor: Arc<Held>,
  pub(crate) reservations: Arc<ReservationTracker>,
  /// The dispatcher, which the mailbox itself does not keep.
  pub(crate) _manual: Arc<ManualExecutor<Idler>>,
}

impl LinkedMailbox {
  pub(crate) fn new() -> Self {
    let executor = Arc::new(Held::default());
    let manual = Arc::new(ManualExecutor::new(0, None, &LoomLockFactory));
    let pool = DispatcherPool::with_dispatchers(Vec::new(), None, None, Box::new(|_| {}), &LoomLockFactory);
    let slot = pool.add_dispatcher(pinned_dispatcher(&executor));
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
    assert!(mailbox.enqueue(numbered(1)).is_ok(), "the mailbox is open");
    let run = Mailbox::try_schedule(&mailbox).expect("the mailbox is idle");
    assert!(run.hand_over().is_none(), "the executor takes everything");
    executor.run_all();
    assert!(mailbox.link().is_some(), "the mailbox knows its executor");
    assert_eq!(Arc::strong_count(&executor), 2, "the model and the dispatcher have the executor");
    Self { mailbox, executor, reservations, _manual: manual }
  }
}
