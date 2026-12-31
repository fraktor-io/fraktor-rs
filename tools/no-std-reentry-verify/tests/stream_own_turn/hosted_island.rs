// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor of a real stream island whose turns run on a thread of their own, and stay open until
//! the test closes them.

use std::{
  cell::Cell,
  collections::VecDeque,
  env, mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, Once, OnceLock,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
  },
  dispatch::{
    message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherPrerequisites, Dispatchers, Throughput,
  },
  executor::ShardBoundary,
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::{StreamMaterializer, SubFusingActorMaterializer},
  stage::{callback::AsyncCallback, StageLogic},
  stage_actor::StreamSupervisor,
};
use no_std_reentry_verify::test_host::name_contexts_with;

const STEPPED: &str = "stream-test.stepped";
const LIMIT: Duration = Duration::from_secs(30);

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

/// Who tells the kernel which context calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NamedBy {
  Host,
  /// The execution host names nobody, and the boundary of the system does.
  Boundary,
  Nobody,
}

thread_local! {
  static NAMED_BY: Cell<NamedBy> = const { Cell::new(NamedBy::Nobody) };
  static CONTEXT: usize = {
    static CONTEXTS: AtomicUsize = AtomicUsize::new(1);
    CONTEXTS.fetch_add(1, Ordering::Relaxed)
  };
}

fn name_from(source: NamedBy) -> Option<usize> {
  (NAMED_BY.get() == source).then(|| CONTEXT.with(|context| *context))
}

/// Lets `named_by` name this thread from now on.
fn name_this_thread_by(named_by: NamedBy) {
  static PROBED: Once = Once::new();
  PROBED.call_once(|| name_contexts_with(|| name_from(NamedBy::Host)));
  NAMED_BY.set(named_by);
}

struct Boundary;

impl ShardBoundary for Boundary {
  fn close(&self) {}

  fn reentry_context_id(&self) -> Option<usize> {
    name_from(NamedBy::Boundary)
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

/// No thread of the test waits for the kernel.
struct NoWait;

impl WakeSignal for NoWait {
  fn notify(&self) {}

  fn wait(&self, _max: Duration) -> bool {
    false
  }
}

impl WakeSignalFactory for NoWait {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(Self)
  }
}

/// Queues the mailbox runs of the island. With a throughput of one, a run handles one message.
#[derive(Clone, Default)]
struct StepExecutor(Arc<Mutex<VecDeque<Runnable>>>);

impl StepExecutor {
  fn next(&self) -> Option<Runnable> {
    self.0.lock().unwrap().pop_front()
  }
}

impl DispatcherExecutor for StepExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for StepExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// Keeps the queue of the actor that was created last, which is the island.
#[derive(Clone, Default)]
struct Queues(Arc<Mutex<Option<Arc<UnboundedQueue>>>>);

impl MessageQueueFactory for Queues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let queue = Arc::new(UnboundedQueue::new(locks));
    *self.0.lock().unwrap() = Some(Arc::clone(&queue));
    queue
  }
}

/// What a stage of the island sends to its own island.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
  /// An event of an async callback.
  Input,
  /// The shell of a sub-fused graph.
  Shell,
}

enum Order {
  /// Runs the next message of the island, if there is one.
  RunTurn,
  Send(Event),
  CloseTurn,
}

/// What the callback of the stage gets.
enum Call {
  /// Keeps the turn open until the test closes it.
  Hold,
  Input,
}

/// The stage of the island and the threads meet here.
struct Desk {
  orders: Mutex<Receiver<Order>>,
  done: Mutex<Sender<bool>>,
  callback: OnceLock<AsyncCallback<Call>>,
  materializer: OnceLock<SubFusingActorMaterializer>,
  ran: Mutex<Vec<Event>>,
}

impl Desk {
  fn next(&self) -> Option<Order> {
    self.orders.lock().unwrap().recv().ok()
  }

  /// Tells the test that its order is done. A test that has failed listens no more.
  fn report(&self, ran: bool) {
    self.done.lock().unwrap().send(ran).unwrap_or(());
  }

  fn invoke(&self, call: Call) {
    self.callback.get().expect("the stage is made").invoke(call);
  }

  fn send(self: &Arc<Self>, event: Event) {
    match event {
      | Event::Input => self.invoke(Call::Input),
      | Event::Shell => {
        let host = self.materializer.get().expect("the island has started");
        host.materialize_interpreter(self.sub_fused(), None).expect("the island takes the shell");
      },
    }
  }

  /// A graph of one stage that notes its start and ends.
  fn sub_fused(self: &Arc<Self>) -> GraphInterpreter {
    let mut stage = StageLogic::new(vec![], vec![]);
    let desk = Arc::clone(self);
    stage.set_pre_start(move |cx| {
      desk.ran.lock().unwrap().push(Event::Shell);
      cx.complete_stage();
      Ok(())
    });
    GraphInterpreter::new(vec![stage], vec![])
  }

  /// The stage of the island, which goes on until the system is gone.
  fn root(self: &Arc<Self>) -> GraphInterpreter {
    let mut stage = StageLogic::new(vec![], vec![]);
    let desk = Arc::clone(self);
    let callback = stage.async_callback(move |_, call| {
      desk.obey(call);
      Ok::<_, StreamError>(())
    });
    assert!(self.callback.set(callback).is_ok(), "one root for each island");
    let desk = Arc::clone(self);
    stage.set_pre_start(move |cx| {
      let host = cx.sub_fusing_materializer().expect("a hosted stage has one").clone();
      assert!(desk.materializer.set(host).is_ok(), "the root starts once");
      cx.set_keep_going(true);
      Ok(())
    });
    GraphInterpreter::new(vec![stage], vec![])
  }

  fn obey(self: &Arc<Self>, call: Call) {
    match call {
      | Call::Input => self.ran.lock().unwrap().push(Event::Input),
      | Call::Hold => {
        self.report(true);
        while let Some(order) = self.next() {
          match order {
            | Order::Send(event) => {
              self.send(event);
              self.report(true);
            },
            | Order::CloseTurn => return,
            | Order::RunTurn => panic!("a turn is open"),
          }
        }
      },
    }
  }

  /// Runs the turns of the island on this thread, one for each order.
  fn run_turns(self: &Arc<Self>, executor: &StepExecutor) {
    while let Some(order) = self.next() {
      match order {
        | Order::RunTurn => {
          let ran = executor.next().map(Runnable::run).is_some();
          self.report(ran);
        },
        | Order::Send(event) => {
          self.send(event);
          self.report(true);
        },
        | Order::CloseTurn => panic!("no turn is open"),
      }
    }
  }
}

/// An island whose turns run on a thread of its own. The thread that made it is another context.
pub(crate) struct HostedIsland {
  desk: Arc<Desk>,
  orders: Option<Sender<Order>>,
  done: Receiver<bool>,
  queue: Arc<UnboundedQueue>,
  turns: Option<JoinHandle<()>>,
  _system: ActorSystem,
}

impl HostedIsland {
  /// Starts an island of `materializer` in a system where `named_by` names both threads.
  pub(crate) fn start(materializer: StreamMaterializer, named_by: NamedBy) -> Self {
    name_this_thread_by(named_by);
    let (executor, queues) = (StepExecutor::default(), Queues::default());
    let mut settings = DispatchSettings::new();
    let kind = MailboxKind::Custom(Arc::new(queues.clone()), MailboxSemantics::Unbounded);
    settings.set_mailbox_kind(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME, kind);
    let dispatchers =
      Dispatchers::with_defaults().with_executor(STEPPED, Arc::new(executor.clone()), Throughput::new(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(NoWait)))
      .with_setup(settings)
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("OwnTurn", Arc::new(Boundary), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let materializer = materializer.with_supervisor(&supervisor).with_attributes(Attributes::dispatcher(STEPPED));
    system.run_until_idle();

    let (orders, taken) = mpsc::channel();
    let (reports, done) = mpsc::channel();
    let desk = Arc::new(Desk {
      orders: Mutex::new(taken),
      done: Mutex::new(reports),
      callback: OnceLock::new(),
      materializer: OnceLock::new(),
      ran: Mutex::default(),
    });
    materializer.materialize_interpreter(desk.root(), None).expect("the island starts");
    system.run_until_idle();
    let queue = queues.0.lock().unwrap().take().expect("the island has a mailbox");
    let own = Arc::clone(&desk);
    let turns = thread::spawn(move || {
      name_this_thread_by(named_by);
      own.run_turns(&executor);
    });
    let island = Self { desk, orders: Some(orders), done, queue, turns: Some(turns), _system: system };
    while island.order(Order::RunTurn) {}
    assert!(island.desk.materializer.get().is_some(), "the root has started");
    island
  }

  fn give(&self, order: Order) {
    self.orders.as_ref().expect("the island runs").send(order).expect("the thread of the turns listens");
  }

  fn wait(&self) -> bool {
    self.done.recv_timeout(dilated(LIMIT)).expect("the thread of the turns answers")
  }

  fn order(&self, order: Order) -> bool {
    self.give(order);
    self.wait()
  }

  /// Opens a turn of the island. It stays open until [`close_turn`](Self::close_turn).
  pub(crate) fn open_turn(&self) {
    assert_eq!(self.mailed(), 0, "the message that opens the turn is the next one");
    self.desk.invoke(Call::Hold);
    assert!(self.order(Order::RunTurn), "the island takes the message");
  }

  /// Sends `event` from the context that runs the turns.
  pub(crate) fn send_from_own_context(&self, event: Event) {
    self.order(Order::Send(event));
  }

  /// Sends `event` from this thread, which never runs a turn.
  pub(crate) fn send_from_another_context(&self, event: Event) {
    self.desk.send(event);
  }

  /// Ends the open turn and returns what ran in it.
  pub(crate) fn close_turn(&self) -> Vec<Event> {
    self.order(Order::CloseTurn);
    self.take_ran()
  }

  /// Runs one waiting message in a turn of its own and returns what ran in it, or `None` when no message waits.
  pub(crate) fn run_turn(&self) -> Option<Vec<Event>> {
    self.order(Order::RunTurn).then(|| self.take_ran())
  }

  /// Returns how many messages wait in the mailbox of the island.
  pub(crate) fn mailed(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn take_ran(&self) -> Vec<Event> {
    mem::take(&mut *self.desk.ran.lock().unwrap())
  }
}

impl Drop for HostedIsland {
  /// Without orders the open turn, if there is one, ends, and then the thread.
  fn drop(&mut self) {
    drop(self.orders.take());
    let ended = self.turns.take().expect("dropped once").join();
    assert!(ended.is_ok() || thread::panicking(), "the thread of the turns ends");
  }
}
