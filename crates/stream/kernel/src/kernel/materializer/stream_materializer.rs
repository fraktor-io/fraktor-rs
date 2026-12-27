// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Phased-fusing stream materializer (`PhasedFusingActorMaterializer.scala:431-661`).

use alloc::{borrow::Cow, boxed::Box, format, string::String, vec::Vec};
use core::{any::Any, iter};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, error::ActorCreationError, ActorContext, PoisonPill};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::{
  retained_registry::{CleanupFn, Migration, TimeoutFn},
  FlowNames, RegisterShellFn, RetainedRegistry, RetentionHandle,
};
use crate::{
  async_time::{SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{
      Attributes, DispatcherAttribute, InputBufferAttribute, StreamAttributes, SubscriptionTimeoutAttribute,
      SyncProcessingLimitAttribute,
    },
    boundary::FanoutPublisherBridge,
    error::{AbruptTerminationError, MaterializerError, StreamError},
    fusing::{ActorGraphInterpreter, ActorGraphInterpreterCommand, GraphInterpreterShell},
    graph_ops::ClosedGraph,
    interpreter::GraphInterpreter,
    stage::MaterializationEnv,
    stage_actor::{AbortHook, ActorRefName, StreamSupervisor, SupervisorAborts},
    sync::{Arc, LockCell, Weak},
    traversal::{MatValue, MaterializedTraversal, PhaseIsland, Traversal},
  },
};

/// The actor of an island that runs, and its timers.
type SpawnedIsland = (ActorRef, Option<StageTimerRegistry>);

static SHELL_COUNTER: AtomicUsize = AtomicUsize::new(1);

/// Materializer configuring and owning active stream boundaries, attribute defaults,
/// shutdown lifecycle, and the actors that run the islands of a traversal.
#[derive(Clone)]
pub struct StreamMaterializer {
  attributes: StreamAttributes,
  /// Shared by every copy of this materializer, as the copies of a Pekko materializer share
  /// `defaultAttributes` (`PhasedFusingActorMaterializer.scala:431-452`).
  default_attributes: Arc<Attributes>,
  registry: Arc<RetainedRegistry>,
  shutdown_flag: Arc<AtomicBool>,
  supervisor: Option<StreamSupervisor>,
  supervisor_stopped: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
  clock: Option<SharedClock>,
  flow_names: FlowNames,
}

impl StreamMaterializer {
  /// Creates a materializer with explicit [`StreamAttributes`].
  #[must_use]
  pub fn new(attributes: StreamAttributes) -> Self {
    let mut default_attributes = Attributes::defaults();
    if let Ok(buf_attr) = Attributes::input_buffer(attributes.input_buffer().initial(), attributes.input_buffer().max())
    {
      default_attributes = default_attributes.and(&buf_attr);
    }
    default_attributes = default_attributes.and(&Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
      attributes.subscription_timeout_mode(),
      attributes.subscription_timeout_millis(),
    )));
    Self {
      attributes,
      default_attributes: Arc::new(default_attributes),
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      supervisor: None,
      supervisor_stopped: None,
      clock: None,
      flow_names: FlowNames::defaults(),
    }
  }

  /// Creates a materializer with explicit [`Attributes`], merged over Pekko v2.0.0 defaults
  /// (`MaterializerGuardian.scala:68-72`).
  #[must_use]
  pub fn from_attributes(attributes: Attributes) -> Self {
    let merged = Attributes::defaults().and(&attributes);
    let stream_attrs = merged.to_stream_attributes();
    Self {
      attributes: stream_attrs,
      default_attributes: Arc::new(merged),
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      supervisor: None,
      supervisor_stopped: None,
      clock: None,
      flow_names: FlowNames::defaults(),
    }
  }

  /// Creates a materializer whose lifecycle and [`StreamSupervisor`] are bound as a child of the
  /// actor owning `context` (`PhasedFusingActorMaterializer.scala:111-133`,
  /// `Materializer.scala:228-235`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `context` refuses the child supervisor actor or rejects
  /// its dispatcher or mailbox configuration.
  pub fn from_context_with_attributes(
    context: &mut ActorContext<'_>,
    default_attributes: Attributes,
  ) -> Result<Self, ActorCreationError> {
    let merged = Attributes::defaults().and(&default_attributes);
    let have_shut_down = Arc::new(AtomicBool::new(false));
    let supervisor = StreamSupervisor::start_in_context(context, &merged, have_shut_down)?;
    Ok(Self::from_attributes(merged).with_supervisor(&supervisor))
  }

  /// Creates a materializer with Pekko v2.0.0 default attributes.
  #[must_use]
  pub fn defaults() -> Self {
    Self::new(StreamAttributes::defaults())
  }

  /// Returns a derived materializer overriding default attributes with `attributes`
  /// (`Materializer.withAttributes`, `MaterializerGuardian.scala:71`).
  #[must_use]
  pub fn with_attributes(&self, attributes: Attributes) -> Self {
    let merged = self.default_attributes.and(&attributes);
    let stream_attrs = merged.to_stream_attributes();
    Self {
      attributes: stream_attrs,
      default_attributes: Arc::new(merged),
      registry: self.registry.clone(),
      shutdown_flag: self.shutdown_flag.clone(),
      supervisor: self.supervisor.clone(),
      supervisor_stopped: self.supervisor_stopped.clone(),
      clock: self.clock.clone(),
      flow_names: self.flow_names.clone(),
    }
  }

  /// Returns a derived materializer whose spawned flow actors use `name` as their sequential
  /// prefix while sharing the underlying sequence counter
  /// (`PhasedFusingActorMaterializer.scala:452`).
  #[must_use]
  pub fn with_name_prefix(&self, name: &str) -> Self {
    Self {
      attributes: self.attributes,
      default_attributes: self.default_attributes.clone(),
      registry: self.registry.clone(),
      shutdown_flag: self.shutdown_flag.clone(),
      supervisor: self.supervisor.clone(),
      supervisor_stopped: self.supervisor_stopped.clone(),
      clock: self.clock.clone(),
      flow_names: self.flow_names.with_prefix(name),
    }
  }

  /// Attaches the supervisor under which this materializer runs the islands of a graph and with
  /// whose lifetime it ends. A materializer without one cannot materialize a graph.
  ///
  /// The first attachment moves the boundaries retained so far to `supervisor`, and the clones made
  /// before it share that lifecycle from then on, as the copies of a Pekko materializer share
  /// `haveShutDown` and `supervisor` (`PhasedFusingActorMaterializer.scala:431-452`). Attaching a
  /// materializer that has a supervisor moves no boundary: they stay with the supervisor that runs
  /// them. A materializer that has shut down stays closed.
  ///
  /// A factory of a traversal finds the same supervisor in the environment of its context.
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
  /// use fraktor_stream_kernel::kernel::{
  ///   actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  ///   error::StreamError,
  ///   materializer::StreamMaterializer,
  ///   operators::OverflowStrategy,
  ///   shape::InletId,
  ///   stage::{InHandler, StageContext, StageLogic},
  ///   stage_actor::StreamSupervisor,
  ///   traversal::{MatValue, TraversalBuilder},
  /// };
  ///
  /// struct Ignore;
  ///
  /// impl InHandler for Ignore {
  ///   fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  ///     cx.grab::<i32>(InletId::new(0))?;
  ///     cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  ///   }
  /// }
  ///
  /// fn materialize_actor_source(system: &ActorSystem) -> Result<MatValue, StreamError> {
  ///   let supervisor = StreamSupervisor::start(system).map_err(StreamError::from_error)?;
  ///   let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  ///   let mut graph = TraversalBuilder::atomic(1, 0, 1, |_ins, outs, cx| {
  ///     let supervisor = cx.env().supervisor().expect("a materializer with a supervisor");
  ///     let (logic, actor) = ActorRefSource::<i32>::new(
  ///       CompletionMatcher::empty(),
  ///       FailureMatcher::empty(),
  ///       2,
  ///       OverflowStrategy::Fail,
  ///     )
  ///     .try_create_logic(outs[0], cx.inherited(), supervisor)?;
  ///     Ok((logic, MatValue::new(actor)))
  ///   });
  ///   graph.push_atomic(2, 1, 0, |ins, outs, _cx| {
  ///     let mut logic = StageLogic::new(ins, outs);
  ///     logic.set_in_handler(0, Box::new(Ignore));
  ///     logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  ///     Ok((logic, MatValue::not_used()))
  ///   });
  ///   graph.wire_out(0, 0)?;
  ///   graph.add_keep_left();
  ///   graph.complete()?;
  ///   materializer.materialize_traversal(&graph.build_traversal()?)
  /// }
  /// ```
  #[must_use]
  pub fn with_supervisor(mut self, supervisor: &StreamSupervisor) -> Self {
    let actor = supervisor.actor_ref().clone();
    let stopped: Box<dyn Fn() -> bool + Send + Sync> = Box::new(move || actor.is_terminated());
    if self.adopt_lifecycle(supervisor) {
      self.follow(supervisor);
    }
    self.supervisor_stopped = Some(Arc::from(stopped));
    self.flow_names = self.flow_names.with_shared_counter(supervisor.flow_counter());
    self.supervisor = Some(supervisor.clone());
    self
  }

  /// Hands the boundaries of a materializer without a supervisor over to `supervisor`. Returns
  /// `false` when this materializer has shut down and therefore keeps its closed lifecycle.
  fn adopt_lifecycle(&mut self, supervisor: &StreamSupervisor) -> bool {
    if self.supervisor.is_some() {
      return !self.is_shutdown();
    }
    match RetainedRegistry::migrate_into(&self.registry, supervisor) {
      | Migration::Adopted => true,
      | Migration::AlreadyShutDown => false,
      | Migration::AlreadyAdopted(earlier) => {
        self.follow(&earlier);
        !earlier.have_shut_down().load(Ordering::Acquire)
      },
    }
  }

  fn follow(&mut self, supervisor: &StreamSupervisor) {
    self.shutdown_flag = supervisor.have_shut_down().clone();
    self.registry = supervisor.retained_registry();
  }

  /// Returns the supervisor that adopted the lifecycle of this materializer through a clone, while
  /// this materializer has none of its own.
  fn adopter(&self) -> Option<Arc<StreamSupervisor>> {
    if self.supervisor.is_some() {
      return None;
    }
    self.registry.adopter()
  }

  fn current_registry(&self) -> Arc<RetainedRegistry> {
    self.adopter().map_or_else(|| self.registry.clone(), |adopter| adopter.retained_registry())
  }

  pub(crate) fn effective_clock(&self, supervisor: &StreamSupervisor) -> Option<SharedClock> {
    self.clock.clone().or_else(|| supervisor.clock())
  }

  /// Sets the [`SharedClock`] used to back [`StageTimerRegistry`] instances created during
  /// [`materialize_graph`](Self::materialize_graph).
  #[must_use]
  pub fn with_clock(mut self, clock: SharedClock) -> Self {
    self.clock = Some(clock);
    self
  }

  /// Materializes a [`ClosedGraph`] and hosts each execution island inside its own
  /// [`ActorGraphInterpreter`] actor driven automatically by async callbacks, per-island stage
  /// timers, and boundary signals (`PhasedFusingActorMaterializer.scala:475-596,829-875`).
  ///
  /// When a graph spans multiple async islands, each island resolves its own dispatcher and runs
  /// with an isolated [`StageTimerRegistry`]. If hosting any island fails midway through
  /// materialization, every previously spawned island actor is stopped and every island's timer
  /// registry is cleared before returning the error.
  ///
  /// # Errors
  /// Returns an error if an island cannot start, a boundary cannot attach, or the materialized value has the wrong type.
  pub fn materialize_graph<M: Send + 'static>(&self, graph: &ClosedGraph<M>) -> Result<M, StreamError> {
    let value = self.run_islands(graph.traversal(), graph.attributes(), graph.root_attributes(), None)?;
    ClosedGraph::typed(value)
  }

  /// Materializes `graph`, fusing its root island into an existing `ActorGraphInterpreter`
  /// via `register_shell` while spawning any explicit `.async` child islands as separate actors
  /// (`SubFusingActorMaterializerImpl.materialize`, `ActorMaterializerImpl.scala:126-136`,
  /// `PhasedFusingActorMaterializer.scala:855-859`).
  pub(crate) fn materialize_graph_subfused<M: Send + 'static>(
    &self,
    graph: &ClosedGraph<M>,
    register_shell: &RegisterShellFn,
  ) -> Result<M, StreamError> {
    let value =
      self.run_islands(graph.traversal(), graph.attributes(), graph.root_attributes(), Some(register_shell))?;
    ClosedGraph::typed(value)
  }

  /// Materializes a completed [`Traversal`]: visits it once, hosts each island in its own
  /// [`ActorGraphInterpreter`] actor, and returns the materialized value
  /// (`PhasedFusingActorMaterializer.scala:475-596`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when this materializer has no [`StreamSupervisor`] or shuts down
  /// before the islands run, when a factory or a step fails, or when an island actor cannot be
  /// spawned.
  pub fn materialize_traversal(&self, traversal: &Traversal) -> Result<MatValue, StreamError> {
    self.run_islands(traversal, &Attributes::none(), &Attributes::none(), None)
  }

  /// The one way from a traversal to running islands. `register_shell` takes the default island;
  /// without it every island gets an actor of its own.
  fn run_islands(
    &self,
    traversal: &Traversal,
    attributes: &Attributes,
    root_attributes: &Attributes,
    register_shell: Option<&RegisterShellFn>,
  ) -> Result<MatValue, StreamError> {
    let supervisor = self.active_supervisor()?;
    let clock = self.effective_clock(supervisor);
    let env = MaterializationEnv::empty()
      .with_supervisor(supervisor.clone())
      .with_defaults(self.default_attributes().clone())
      .with_materializer(self.clone());
    let run = MaterializedTraversal::run(traversal, attributes, root_attributes, &env, clock.as_ref())?;
    let mut spawned = Vec::with_capacity(run.islands.len());
    let mut islands = run.islands.into_iter().enumerate();
    let fused = register_shell.and_then(|register_shell| islands.next().map(|(_, island)| (island, register_shell)));
    if let Err(err) = self.host_islands(&mut islands, &mut spawned) {
      let remaining = fused.into_iter().map(|(island, _)| island).chain(islands.map(|(_, island)| island));
      run.subscriptions.abort(&err);
      rollback_islands(spawned, remaining, &err);
      return Err(err);
    }
    // The default island joins the running host last: a failed island leaves nothing registered
    // there.
    if let Some((PhaseIsland { interpreter, attributes, timers }, register_shell)) = fused {
      let rollback_timers = timers.clone();
      if let Err(err) = self.materialize_interpreter_subfused(interpreter, timers, &attributes, register_shell) {
        if let Some(timers) = rollback_timers {
          timers.clear_all();
        }
        run.subscriptions.abort(&err);
        rollback_islands(spawned, iter::empty(), &err);
        return Err(err);
      }
    }
    if let Err(err) = self.ensure_open_after_visit() {
      run.subscriptions.abort(&err);
      rollback_islands(spawned, iter::empty(), &err);
      return Err(err);
    }
    run.subscriptions.commit();
    Ok(run.value)
  }

  /// Hosts `islands` in order and records each one that runs in `spawned`.
  fn host_islands(
    &self,
    islands: &mut impl Iterator<Item = (usize, PhaseIsland)>,
    spawned: &mut Vec<SpawnedIsland>,
  ) -> Result<(), StreamError> {
    self.ensure_open_after_visit()?;
    let flow_prefix = self.flow_names.next_name();
    for (island_idx, PhaseIsland { interpreter, attributes, timers }) in islands {
      let rollback_timers = timers.clone();
      match self.host_interpreter(interpreter, timers, &attributes, &flow_prefix, island_idx) {
        | Ok(actor_ref) => spawned.push((actor_ref, rollback_timers)),
        | Err(err) => {
          if let Some(timers) = rollback_timers {
            timers.clear_all();
          }
          return Err(err);
        },
      }
    }
    Ok(())
  }

  /// Fails when the materializer has shut down since the visit of the traversal began
  /// (`PhasedFusingActorMaterializer.scala:583-594`).
  fn ensure_open_after_visit(&self) -> Result<(), StreamError> {
    if self.traversal_is_closed() {
      return Err(StreamError::from_error(MaterializerError::ShutDownDuringMaterialization));
    }
    Ok(())
  }

  /// Wraps `interpreter` in a [`GraphInterpreterShell`] and registers it into an existing
  /// [`ActorGraphInterpreter`] via `register_shell`
  /// (`PhasedFusingActorMaterializer.scala:855-859`).
  pub(crate) fn materialize_interpreter_subfused(
    &self,
    mut interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
    attributes: &Attributes,
    register_shell: &RegisterShellFn,
  ) -> Result<ActorRef, StreamError> {
    let (supervisor, effective_clock) = self.validate_interpreter_host(&mut interpreter, timers.as_ref())?;
    let lifted_name = attributes.name_lifted();
    let input_buffer_max = attributes.get::<InputBufferAttribute>().map_or(16, InputBufferAttribute::max);
    interpreter = interpreter.with_input_buffer_max(input_buffer_max);
    let shell_id = SHELL_COUNTER.fetch_add(1, Ordering::Relaxed) as u64;
    let flow_prefix = self.flow_names.next_name();
    let encoded_name = ActorRefName::for_actor_ref(lifted_name.as_deref(), "anonymous");
    let actor_name = format!("{flow_prefix}-0-{encoded_name}");
    let interpreter = interpreter
      .with_supervisor(supervisor.clone())
      .with_error_log_of(supervisor, supervisor.interpreter_path(&actor_name));
    let mut shell = GraphInterpreterShell::with_interpreter_cow(shell_id, shell_name(lifted_name), interpreter)
      .with_input_buffer_max(input_buffer_max);
    if let Some(timers) = timers {
      shell = shell.with_timers(timers);
    }
    if let Some(clock) = effective_clock {
      shell = shell.with_clock(clock);
    }
    Ok(register_shell(shell))
  }

  /// Hosts a pre-built [`GraphInterpreter`] (and optional [`StageTimerRegistry`]) inside a
  /// supervised [`ActorGraphInterpreter`] actor (`PhasedFusingActorMaterializer.scala:829-875`).
  ///
  /// # Errors
  ///
  /// Fails when the materializer has shut down or its supervisor stopped, when the island actor
  /// cannot be spawned, or when a stage defers cancellation by `AfterDelay` while neither `timers`
  /// nor the materializer supply a clock to time it.
  pub fn materialize_interpreter(
    &self,
    interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
  ) -> Result<ActorRef, StreamError> {
    self.materialize_interpreter_with_attributes(interpreter, timers, &self.default_attributes)
  }

  /// Hosts a pre-built [`GraphInterpreter`] under explicit `attributes` inside a supervised
  /// [`ActorGraphInterpreter`] actor (`PhasedFusingActorMaterializer.scala:829-875`).
  pub(crate) fn materialize_interpreter_with_attributes(
    &self,
    interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
    attributes: &Attributes,
  ) -> Result<ActorRef, StreamError> {
    let flow_prefix = self.flow_names.next_name();
    self.host_interpreter(interpreter, timers, attributes, &flow_prefix, 0)
  }

  /// Starts the actor of an island and retains it until it stops. The actor of an island without
  /// stages stops in its `preStart`, before it hosts any active shell, so it is started but not
  /// retained (`ActorGraphInterpreter.scala:953-967,1003-1010`).
  fn host_interpreter(
    &self,
    mut interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
    attributes: &Attributes,
    flow_prefix: &str,
    island_idx: usize,
  ) -> Result<ActorRef, StreamError> {
    let (supervisor, effective_clock) = self.validate_interpreter_host(&mut interpreter, timers.as_ref())?;
    let lifted_name = attributes.name_lifted();
    let sync_limit = attributes
      .get::<SyncProcessingLimitAttribute>()
      .map_or(SyncProcessingLimitAttribute::DEFAULT_LIMIT, SyncProcessingLimitAttribute::limit);
    let dispatcher = island_dispatcher(attributes);
    let input_buffer_max = attributes.get::<InputBufferAttribute>().map_or(16, InputBufferAttribute::max);
    interpreter = interpreter.with_input_buffer_max(input_buffer_max);
    let shell_id = SHELL_COUNTER.fetch_add(1, Ordering::Relaxed) as u64;
    let encoded_name = ActorRefName::for_actor_ref(lifted_name.as_deref(), "anonymous");
    let actor_name = format!("{flow_prefix}-{island_idx}-{encoded_name}");
    let interpreter = interpreter
      .with_supervisor(supervisor.clone())
      .with_error_log_of(supervisor, supervisor.interpreter_path(&actor_name));
    let has_stages = !interpreter.is_completed();
    let mut shell = GraphInterpreterShell::with_interpreter_cow(shell_id, shell_name(lifted_name), interpreter)
      .with_input_buffer_max(input_buffer_max);
    let rollback_timers = timers.clone();
    if let Some(timers) = timers {
      shell = shell.with_timers(timers);
    }
    if let Some(clock) = effective_clock {
      shell = shell.with_clock(clock);
    }
    let stop_releases = Arc::new(LockCell::new(SupervisorAborts::new()));
    let on_stop = stop_releases.clone();
    let actor = ActorGraphInterpreter::with_materializer_init(dispatcher, sync_limit, shell, self.clone())
      .with_on_stop_cleanup(Box::new(move || {
        for release in on_stop.with(SupervisorAborts::take_all) {
          release();
        }
      }));
    let actor_ref = match supervisor.spawn_interpreter(&actor_name, actor) {
      | Ok(spawned) => spawned,
      | Err(err) => {
        if let Some(timers) = rollback_timers.as_ref() {
          timers.clear_all();
        }
        return Err(err);
      },
    };
    if !has_stages {
      return Ok(actor_ref);
    }
    let stop_ref = actor_ref.clone();
    let on_shutdown: CleanupFn =
      Box::new(move || stop_ref.tell(ActorGraphInterpreterCommand::Shutdown, stop_ref.no_sender()));
    match self.retain_boundary(Arc::new(actor_ref.clone()), Some(on_shutdown), None) {
      | Ok(retention) => {
        release_on_stop(&stop_releases, Box::new(move || retention.release()));
        Ok(actor_ref)
      },
      | Err(err) => {
        if let Some(timers) = rollback_timers.as_ref() {
          timers.clear_all();
        }
        actor_ref.tell(ActorGraphInterpreterCommand::Shutdown, actor_ref.no_sender());
        Err(err)
      },
    }
  }

  fn validate_interpreter_host(
    &self,
    interpreter: &mut GraphInterpreter,
    timers: Option<&StageTimerRegistry>,
  ) -> Result<(&StreamSupervisor, Option<SharedClock>), StreamError> {
    let supervisor = match self.active_supervisor() {
      | Ok(supervisor) => supervisor,
      | Err(err) => {
        if let Some(timers) = timers {
          timers.clear_all();
        }
        interpreter.try_abort(err.clone());
        return Err(err);
      },
    };
    let effective_clock = self.effective_clock(supervisor);
    if timers.is_none() && effective_clock.is_none() && interpreter.defers_cancellation() {
      let err = StreamError::from_error(MaterializerError::NoClock);
      interpreter.try_abort(err.clone());
      return Err(err);
    }
    Ok((supervisor, effective_clock))
  }

  fn active_supervisor(&self) -> Result<&StreamSupervisor, StreamError> {
    if self.traversal_is_closed() {
      return Err(StreamError::from_error(MaterializerError::ShutDown));
    }
    self.supervisor.as_ref().ok_or_else(|| StreamError::from_error(MaterializerError::NoSupervisor))
  }

  /// Returns the [`StreamSupervisor`] attached to this materializer, if any.
  #[must_use]
  pub fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.supervisor.as_ref()
  }

  /// Returns the effective [`StreamAttributes`].
  #[must_use]
  pub const fn attributes(&self) -> &StreamAttributes {
    &self.attributes
  }

  /// Returns the effective default [`Attributes`] stack base.
  #[must_use]
  pub fn default_attributes(&self) -> &Attributes {
    &self.default_attributes
  }

  /// Shuts down this materializer, stopping its [`StreamSupervisor`] via `PoisonPill` and aborting
  /// all active retained boundaries
  /// (`PhasedFusingActorMaterializer.scala:447-448`).
  pub fn shutdown(&self) {
    close(&self.shutdown_flag, self.supervisor.as_ref());
    if let Some(adopter) = self.registry.shutdown_all() {
      close(adopter.have_shut_down(), Some(&adopter));
      adopter.retained_registry().shutdown_all();
    }
  }

  /// Advances all active subscription-timeout timers retained by this materializer to
  /// `elapsed_millis`, firing any expired timeout hooks strictly outside internal locks.
  pub fn advance_subscription_timeouts(&self, elapsed_millis: u64) {
    self.current_registry().advance_timeouts(elapsed_millis);
  }

  /// Creates and retains a [`FanoutPublisherBridge`] configured from merged attributes
  /// (`self.default_attributes().and(attrs)`), wiring both materializer `shutdown()` abort
  /// and `advance_subscription_timeouts` monitoring.
  ///
  /// # Errors
  /// Returns an error if the buffer sizes are invalid or the materializer has shut down.
  pub fn create_fanout_publisher<T: Clone + Send + Sync + 'static>(
    &self,
    attrs: &Attributes,
  ) -> Result<Arc<FanoutPublisherBridge<T>>, StreamError> {
    let merged = self.default_attributes.and(attrs);
    let stream_attrs = merged.to_stream_attributes();
    let bridge = FanoutPublisherBridge::with_timeout(
      stream_attrs.input_buffer().initial(),
      stream_attrs.input_buffer().max(),
      stream_attrs.subscription_timeout_mode(),
      stream_attrs.subscription_timeout_millis(),
    )?;
    let weak_for_shutdown = Arc::downgrade(&bridge);
    let on_shutdown: CleanupFn = Box::new(move || {
      if let Some(b) = weak_for_shutdown.upgrade() {
        b.abort(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
      }
    });
    let weak_for_timeout = Arc::downgrade(&bridge);
    let timeout_fn: Box<dyn Fn(u64) + Send + Sync> = Box::new(move |waited_millis| {
      if let Some(b) = weak_for_timeout.upgrade() {
        b.check_timeout(waited_millis);
      }
    });
    let on_timeout: TimeoutFn = Arc::from(timeout_fn);
    let retention = self.retain_boundary(bridge.clone(), Some(on_shutdown), Some(on_timeout))?;
    bridge.set_retention(retention);
    Ok(bridge)
  }

  /// Returns `true` if this materializer has been shut down
  /// (`PhasedFusingActorMaterializer.scala:450`).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.shutdown_flag.load(Ordering::Acquire)
      || self.adopter().is_some_and(|adopter| adopter.have_shut_down().load(Ordering::Acquire))
  }

  /// Returns the number of currently active boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.current_registry().len()
  }

  fn traversal_is_closed(&self) -> bool {
    self.is_shutdown() || self.supervisor_stopped.as_ref().is_some_and(|stopped| stopped())
  }

  /// Returns a weak handle to the internal retention registry for `RetainedPublisher`.
  #[must_use]
  pub(crate) fn registry_weak(&self) -> Weak<RetainedRegistry> {
    Arc::downgrade(&self.current_registry())
  }

  /// Returns the shared explicit shutdown flag for `RetainedPublisher`.
  #[must_use]
  pub(crate) fn shutdown_flag_arc(&self) -> Arc<AtomicBool> {
    self.adopter().map_or_else(|| self.shutdown_flag.clone(), |adopter| adopter.have_shut_down().clone())
  }

  /// Retains `resource` with an abort hook for `shutdown()` and a hook for the subscription
  /// timeout, until it is released through the returned handle.
  pub(crate) fn retain_boundary(
    &self,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
    on_timeout: Option<TimeoutFn>,
  ) -> Result<Arc<RetentionHandle>, StreamError> {
    match RetainedRegistry::try_retain_with_hooks(&self.registry, resource, on_shutdown, on_timeout) {
      | Ok(retention) => Ok(retention),
      | Err(hook) => {
        if let Some(hook) = hook {
          hook();
        }
        Err(StreamError::from_error(MaterializerError::ShutDown))
      },
    }
  }
}

impl Default for StreamMaterializer {
  fn default() -> Self {
    Self::defaults()
  }
}

/// Sets the shutdown flag and stops `supervisor` when the flag was not set before
/// (`PhasedFusingActorMaterializer.scala:447-448`).
/// The name of the shell of an island: its `Attributes.name`, or a constant.
fn shell_name(lifted_name: Option<String>) -> Cow<'static, str> {
  lifted_name.map_or(Cow::Borrowed("stream-island"), Cow::Owned)
}

/// The dispatcher of an island, owned only when `attributes` select another one than the default.
fn island_dispatcher(attributes: &Attributes) -> Cow<'static, str> {
  match attributes.get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher) {
    | None | Some(DispatcherAttribute::DEFAULT_DISPATCHER) => Cow::Borrowed(DispatcherAttribute::DEFAULT_DISPATCHER),
    | Some(dispatcher) => Cow::Owned(String::from(dispatcher)),
  }
}

fn close(shutdown_flag: &AtomicBool, supervisor: Option<&StreamSupervisor>) {
  if shutdown_flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok() {
    if let Some(supervisor) = supervisor {
      supervisor.actor_ref().tell(PoisonPill, supervisor.actor_ref().no_sender());
    }
  }
}

/// Keeps `release` until the island actor stops, or runs it at once when its `postStop` already ran
/// (a stream can complete while its actor starts, before the materializer publishes its handles).
fn release_on_stop(releases: &LockCell<SupervisorAborts>, release: AbortHook) {
  if let Err(release) = releases.with(|held| held.hold(release)) {
    release();
  }
}

/// Stops every island actor spawned so far and abandons the islands that do not run when a
/// materialization fails partway through.
fn rollback_islands(spawned: Vec<SpawnedIsland>, remaining: impl Iterator<Item = PhaseIsland>, err: &StreamError) {
  for (actor_ref, timers) in spawned.into_iter().rev() {
    if let Some(timers) = timers {
      timers.clear_all();
    }
    actor_ref.tell(ActorGraphInterpreterCommand::Shutdown, actor_ref.no_sender());
  }
  for island in remaining {
    island.abandon(err);
  }
}
