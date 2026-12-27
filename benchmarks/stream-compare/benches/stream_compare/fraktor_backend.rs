// SPDX-License-Identifier: Apache-2.0

use std::{
  marker::PhantomData,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::Sender,
    Arc,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, TaskSpawner,
};
use fraktor_stream_kernel::{
  async_map::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage},
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes,
    dsl::{Flow, RunnableGraph, Sink, Source},
    error::StreamError,
    flow_control::queue::{BoundedQueueStage, BoundedSourceQueue, QueueOfferResult},
    graph_ops::{GraphFlow, GraphFragment, GraphStage},
    materializer::{StreamMaterializer, SystemMaterializer},
    operators::{
      recover::RecoverSource, sink::SinkCompletion, AccumulateStage, BatchStage, FlowStage, SourceStage, TypedFlowStage,
    },
    shape::Outlet,
    stage::{CreateContext, StageLogic},
    traversal::{Keep, NotUsed},
  },
};

use super::protocol::{
  keep, scale, transform, Absorb, Backend, Inlet, Tally, Workload, AGGREGATE_BUFFER, BATCH_MAX, BUFFER, ELEMENTS,
  PARALLELISM, TIMEOUT,
};

struct TokioDispatcherFactory(TokioSpawner);

struct TokioDispatcher {
  tasks:  TokioSpawner,
  closed: AtomicBool,
}

impl DispatcherExecutor for TokioDispatcher {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.closed.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task).into());
    }
    drop(self.tasks.spawn(async move { task.run() }));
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

/// What runs the default dispatcher's mailboxes, and with them the stream's actors.
pub(super) enum Executor {
  /// A `ForkJoinExecutor` of this many threads, as the std default dispatcher.
  ForkJoin(NonZeroUsize),
  /// Tasks spawned on a Tokio runtime.
  Tokio(TokioSpawner),
}

fn setup(executor: Executor) -> ActorSystemSetup {
  let dispatcher: Arc<dyn DispatcherExecutorFactory> = match executor {
    | Executor::Tokio(spawner) => Arc::new(TokioDispatcherFactory(spawner)),
    | Executor::ForkJoin(threads) => Arc::new(ForkJoinExecutorFactory::new(threads)),
  };
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, dispatcher, Throughput::new(5));
  ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

/// A source operator of the kernel as a stage of a graph.
struct SourceGraph<S, T>(S, PhantomData<fn() -> T>);

impl<S: SourceStage, T: 'static> GraphStage for SourceGraph<S, T> {
  type Mat = S::Mat;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _inlets: Vec<usize>,
    outlets: Vec<usize>,
    context: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(outlets[0], context)
  }
}

fn source<T: Send + 'static, S: SourceStage>(stage: S) -> Source<T, S::Mat>
where
  S::Mat: Send + 'static, {
  Source::from_graph(GraphFragment::from_stage(SourceGraph(stage, PhantomData)))
}

fn flow<S: TypedFlowStage>(stage: S) -> Flow<S::In, S::Out, S::Mat>
where
  S::In: Send + 'static,
  S::Out: Send + 'static, {
  Flow::from_graph(GraphFlow::from_flow_stage(stage))
}

/// Folds the stream and sends the tally.
fn fold<T: Send + 'static>(absorb: Absorb<T>, done: Sender<Tally>) -> Sink<T, SinkCompletion> {
  let stage = AccumulateStage::fold(Tally::default(), move |tally: &mut Tally, item| *tally = absorb(*tally, item));
  let report = move |tally| done.send(tally).expect("tally receiver disappeared");
  flow(stage).via(Flow::from_function(report)).to_mat(Sink::ignore(), Keep::right)
}

/// An island of its own, whose input buffer holds `size` elements.
fn island(size: u8) -> Attributes {
  let size = size.into();
  Attributes::input_buffer(size, size).expect("valid buffer size").and(&Attributes::async_boundary())
}

/// `BatchStage` does not declare the types of its elements, which a `Flow` needs.
struct Aggregation(BatchStage<u64, Tally>);

impl FlowStage for Aggregation {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    inlet: usize,
    outlet: usize,
    context: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(inlet, outlet, context)
  }
}

impl TypedFlowStage for Aggregation {
  type In = u64;
  type Out = Tally;
}

/// The source, the aggregation and the slow consumer, each in an island of its own.
fn aggregated(elements: Source<u64>, stage: BatchStage<u64, Tally>, done: Sender<Tally>) -> RunnableGraph<NotUsed> {
  let consumer = fold(Tally::merge_slowly, done).add_attributes(island(AGGREGATE_BUFFER));
  elements.via(flow(Aggregation(stage)).add_attributes(island(BUFFER))).to(consumer)
}

fn graph(workload: Workload, done: Sender<Tally>) -> RunnableGraph<NotUsed> {
  let seed = |value| Tally::default().add(value);
  let add = |aggregate: &mut Tally, value| *aggregate = aggregate.add(value);
  let elements = source(RecoverSource::from_iterator(|| 0..ELEMENTS));
  let parallelism = PARALLELISM.into();
  match workload {
    | Workload::LinearPipeline => {
      // The kernel's `filter` belongs to `FlowWithContext`. The context is `()`, which has no size.
      let scaled = Flow::from_function(|(value, ()): (u64, ())| (scale(value), ()));
      let kept = FlowWithContext::from_tuples(scaled).filter(keep).as_flow();
      source(RecoverSource::from_iterator(|| (0..ELEMENTS).map(|value| (value, ()))))
        .via(kept)
        .to(fold(|tally, (value, ())| tally.append(value), done))
    },
    | Workload::BoundedBackpressure => elements.to(fold(Tally::append_slowly, done).add_attributes(island(BUFFER))),
    | Workload::MapAsync => elements
      .via_stage(
        MapAsyncStage::new(parallelism, |value| Ok(async move { Ok(transform(value).await) }))
          .expect("the parallelism is positive"),
      )
      .to(fold(Tally::append, done)),
    | Workload::MapAsyncUnordered => elements
      .via_stage(
        MapAsyncUnorderedStage::new(parallelism, |value| Ok(async move { Ok(transform(value).await) }))
          .expect("the parallelism is positive"),
      )
      .to(fold(Tally::add, done)),
    | Workload::Batch => aggregated(elements, BatchStage::new(BATCH_MAX.into(), seed, add), done),
    | Workload::Conflate => aggregated(elements, BatchStage::conflate_with_seed(seed, add), done),
  }
}

/// The producer's end of a queue, which completes the stream when it is dropped, as a Tokio sender
/// does.
struct Queue(BoundedSourceQueue<u64>);

impl Inlet for Queue {
  fn push(&self, value: u64) {
    let result = self.0.offer(value);
    assert!(matches!(result, QueueOfferResult::Enqueued), "an idle stream has room for an element");
  }
}

impl Drop for Queue {
  fn drop(&mut self) {
    self.0.complete().expect("the stream is still open");
  }
}

pub(super) struct FraktorStream {
  system:       ActorSystem,
  materializer: StreamMaterializer,
}

impl FraktorStream {
  pub fn new(executor: Executor) -> Self {
    let system = ActorSystem::with_setup("CompareStream", Arc::new(ChannelBoundary::new()), setup(executor));
    let materializer = SystemMaterializer::get(&system).materializer().clone();
    Self { system, materializer }
  }
}

impl Backend for FraktorStream {
  fn prepare(&mut self, workload: Workload, done: Sender<Tally>) -> Box<dyn Fn()> {
    let (graph, materializer) = (graph(workload, done), self.materializer.clone());
    Box::new(move || {
      graph.run(&materializer).expect("materialize a stream");
    })
  }

  fn open(&mut self, count: usize, seen: Sender<u64>, done: Sender<Tally>) -> Vec<Box<dyn Inlet>> {
    let inspect = Flow::from_function(move |value: u64| {
      seen.send(value).expect("element receiver disappeared");
      value
    });
    let queue = source(BoundedQueueStage::<u64>::new(BUFFER.into()));
    let graph = queue.via(inspect).to(fold(Tally::append, done));
    (0..count)
      .map(|_| Box::new(Queue(graph.run(&self.materializer).expect("materialize a stream"))) as Box<dyn Inlet>)
      .collect()
  }

  fn shutdown(mut self: Box<Self>) {
    self.system.terminate_and_run().await_result(TIMEOUT);
  }
}
