// SPDX-License-Identifier: Apache-2.0

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Sender},
    Arc,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::ActorSystemSetup,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, TaskSpawner};
use fraktor_actor_typed::{
  actor_system::ActorSystem as TypedActorSystem,
  behavior::{Behavior, Behaviors},
};

use super::protocol::{await_reply, ActorInit, Address, Backend, Work, Worker, TIMEOUT};

struct TokioDispatcherFactory(TokioSpawner);

struct TokioDispatcher {
  tasks:  TokioSpawner,
  closed: AtomicBool,
}

impl DispatcherExecutor for TokioDispatcher {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    if self.closed.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task));
    }
    drop(self.tasks.spawn(async move { task() }));
    Ok(())
  }

  fn shutdown(&self) {
    self.closed.store(true, Ordering::Release);
  }
}

impl DispatcherExecutorFactory for TokioDispatcherFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(TokioDispatcher { tasks: self.0.clone(), closed: AtomicBool::new(false) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// What runs the default dispatcher's mailboxes.
pub(super) enum Executor {
  /// A `ForkJoinExecutor` of this many threads, as the std default dispatcher.
  ForkJoin(NonZeroUsize),
  /// A `ThreadPoolExecutor` of this many threads.
  ThreadPool(NonZeroUsize),
  /// Tasks spawned on a Tokio runtime.
  Tokio(TokioSpawner),
}

fn setup(executor: Executor) -> ActorSystemSetup {
  let dispatcher: Arc<dyn DispatcherExecutorFactory> = match executor {
    | Executor::Tokio(spawner) => Arc::new(TokioDispatcherFactory(spawner)),
    | Executor::ForkJoin(threads) => Arc::new(ForkJoinExecutorFactory::new(threads)),
    | Executor::ThreadPool(threads) => Arc::new(ThreadPoolExecutorFactory::new(threads)),
  };
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, dispatcher, Throughput::new(5));
  ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

struct SpawnBatch {
  actors: Vec<ActorInit>,
  reply:  Sender<Vec<Address>>,
}

impl SpawnBatch {
  fn spawn(&self, create: impl FnMut(ActorInit) -> Address) {
    let addresses = self.actors.iter().cloned().map(create).collect();
    self.reply.send(addresses).ok().expect("publish fraktor actors");
  }
}

struct ClassicGuardian;

impl Actor for ClassicGuardian {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let batch = message.downcast_ref::<SpawnBatch>().expect("classic spawn batch");
    batch.spawn(|init| {
      let props = Props::new(move || Worker::new(init.clone()));
      let actor = context.actor_of_with_strategy(props, SupervisorStrategy::stopping_strategy());
      let sender = context.dead_letters();
      Arc::new(move |work| actor.tell(work, sender.clone()))
    });
    Ok(())
  }
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let work = message.downcast_ref::<Work>().expect("classic work message");
    if Worker::receive(self, work) {
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

fn typed_guardian() -> Behavior<SpawnBatch> {
  Behaviors::receive(|context, batch: SpawnBatch| {
    batch.spawn(|init| {
      let worker = Worker::new(init);
      let behavior =
        Behaviors::receive_message(
          move |work| {
            if worker.receive(&work) {
              Behaviors::stopped()
            } else {
              Behaviors::same()
            }
          },
        );
      let actor = context.spawn_anonymous(behavior);
      Arc::new(move |work| actor.tell(work))
    });
    Behaviors::same()
  })
}

pub(super) struct FraktorClassic(ActorSystem);

impl FraktorClassic {
  pub fn new(executor: Executor) -> Self {
    let system = ActorSystem::with_guardian(
      "CompareClassic",
      Arc::new(ChannelBoundary::new()),
      setup(executor),
      Props::new(|| ClassicGuardian),
    );
    Self(system)
  }
}

impl Backend for FraktorClassic {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    let (reply, received) = channel();
    self.0.guardian().tell(SpawnBatch { actors, reply }, self.0.dead_letters());
    await_reply(&received, "classic spawn")
  }

  fn shutdown(mut self: Box<Self>) {
    self.0.terminate_and_run().await_result(TIMEOUT).expect("shut down classic system");
  }
}

pub(super) struct FraktorTyped(TypedActorSystem<SpawnBatch>);

impl FraktorTyped {
  pub fn new(executor: Executor) -> Self {
    Self(TypedActorSystem::with_setup(
      typed_guardian(),
      "CompareTyped",
      Arc::new(ChannelBoundary::new()),
      setup(executor),
    ))
  }
}

impl Backend for FraktorTyped {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    let (reply, received) = channel();
    self.0.tell(SpawnBatch { actors, reply });
    await_reply(&received, "typed spawn")
  }

  fn shutdown(mut self: Box<Self>) {
    let terminated = self.0.terminate();
    self.0.run_until_idle();
    terminated.await_result(TIMEOUT).expect("shut down typed system");
  }
}
