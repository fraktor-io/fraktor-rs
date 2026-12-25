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

use alloc::{boxed::Box, collections::BTreeMap, format, string::String, vec, vec::Vec};
use core::{any::Any, iter, mem};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, error::ActorCreationError, ActorContext, PoisonPill};
use fraktor_stream_kernel_domain::traversal::{MatOpKind, MatStackDelta};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::{
  retained_registry::{CleanupFn, TimeoutFn},
  FlowNames, InterpreterSnapshot, LogicSnapshot, RegisterShellFn, RetainedRegistry, StreamSnapshot,
};
use crate::{
  async_time::{SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{
      Attributes, DispatcherAttribute, InputBufferAttribute, StreamAttributes, SubscriptionTimeoutAttribute,
      SyncProcessingLimitAttribute,
    },
    boundary::FanoutPublisherBridge,
    error::{AbruptTerminationError, StreamError},
    fusing::{ActorGraphInterpreter, ActorGraphInterpreterCommand, GraphInterpreterShell},
    graph_ops::ClosedGraph,
    interpreter::{ConnectionSnapshotState, GraphInterpreter},
    stage::MaterializationEnv,
    stage_actor::{AbortHook, ActorRefName, StreamSupervisor, SupervisorAborts},
    sync::{Arc, LockCell, Weak},
    traversal::{IslandTracking, MatValue, Traversal, TraversalStep},
  },
};

static SHELL_COUNTER: AtomicUsize = AtomicUsize::new(1);

struct SnapshotRegistry {
  next_id: u64,
  entries: BTreeMap<u64, StreamSnapshot>,
}

/// Materializer configuring and owning active stream boundaries, attribute defaults,
/// shutdown lifecycle, and traversal stack evaluation.
#[derive(Clone)]
pub struct StreamMaterializer {
  attributes: StreamAttributes,
  default_attributes: Attributes,
  registry: Arc<RetainedRegistry>,
  shutdown_flag: Arc<AtomicBool>,
  supervisor: Option<StreamSupervisor>,
  supervisor_stopped: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
  clock: Option<SharedClock>,
  snapshots: Arc<LockCell<SnapshotRegistry>>,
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
      default_attributes,
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      supervisor: None,
      supervisor_stopped: None,
      clock: None,
      snapshots: Arc::new(LockCell::new(SnapshotRegistry { next_id: 1, entries: BTreeMap::new() })),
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
      default_attributes: merged,
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      supervisor: None,
      supervisor_stopped: None,
      clock: None,
      snapshots: Arc::new(LockCell::new(SnapshotRegistry { next_id: 1, entries: BTreeMap::new() })),
      flow_names: FlowNames::defaults(),
    }
  }

  /// Creates a materializer whose lifecycle and [`StreamSupervisor`] are bound as a child of the
  /// actor owning `context` (`PhasedFusingActorMaterializer.scala:111-133`, `Materializer.scala:228-235`).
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
      default_attributes: merged,
      registry: self.registry.clone(),
      shutdown_flag: self.shutdown_flag.clone(),
      supervisor: self.supervisor.clone(),
      supervisor_stopped: self.supervisor_stopped.clone(),
      clock: self.clock.clone(),
      snapshots: self.snapshots.clone(),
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
      snapshots: self.snapshots.clone(),
      flow_names: self.flow_names.with_prefix(name),
    }
  }

  /// Associates traversal materialization with the lifetime of its stage supervisor.
  ///
  /// Construct actor-backed stages with the same supervisor in their traversal factories.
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
  ///   stage_actor::StreamSupervisor,
  ///   traversal::{MatValue, TraversalBuilder},
  /// };
  ///
  /// fn materialize_actor_source(system: &ActorSystem) -> Result<MatValue, StreamError> {
  ///   let supervisor = StreamSupervisor::start(system).map_err(StreamError::from_error)?;
  ///   let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  ///   let mut graph = TraversalBuilder::atomic(1, 0, 0, move |attributes| {
  ///     ActorRefSource::<i32>::new(
  ///       CompletionMatcher::empty(),
  ///       FailureMatcher::empty(),
  ///       2,
  ///       OverflowStrategy::Fail,
  ///     )
  ///     .try_create_logic(0, attributes, &supervisor)
  ///     .map(MatValue::new)
  ///   });
  ///   graph.complete()?;
  ///   materializer.materialize_traversal(&graph.build_traversal()?)
  /// }
  /// ```
  #[must_use]
  pub fn with_supervisor(mut self, supervisor: &StreamSupervisor) -> Self {
    let actor = supervisor.actor_ref().clone();
    let stopped: Box<dyn Fn() -> bool + Send + Sync> = Box::new(move || actor.is_terminated());
    self.supervisor_stopped = Some(Arc::from(stopped));
    self.shutdown_flag = supervisor.have_shut_down().clone();
    self.registry = supervisor.retained_registry();
    self.flow_names = self.flow_names.with_shared_counter(supervisor.flow_counter());
    self.supervisor = Some(supervisor.clone());
    self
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
  pub fn materialize_graph<M: Send + 'static>(&self, graph: &ClosedGraph<M>) -> Result<M, StreamError> {
    let supervisor = self.active_supervisor()?;
    let clock = self.effective_clock(supervisor);
    let base_env =
      MaterializationEnv::empty().with_supervisor(supervisor.clone()).with_defaults(self.default_attributes.clone());
    let (islands, mat) = graph.materialize_hosted_islands(&base_env, clock.as_ref())?;
    let flow_prefix = self.flow_names.next_name();
    let mut spawned: Vec<(ActorRef, Option<StageTimerRegistry>)> = Vec::with_capacity(islands.len());
    let mut iter = islands.into_iter().enumerate();
    while let Some((island_idx, (interpreter, island_attrs, timers))) = iter.next() {
      let merged = self.default_attributes.and(&island_attrs);
      let rollback_timers = timers.clone();
      match self.host_interpreter(interpreter, timers, &merged, &flow_prefix, island_idx) {
        | Ok(actor_ref) => spawned.push((actor_ref, rollback_timers)),
        | Err(err) => {
          if let Some(timers) = rollback_timers {
            timers.clear_all();
          }
          rollback_spawned_islands(spawned, iter.map(|(_, island)| island), &err);
          return Err(err);
        },
      }
    }
    Ok(mat)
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
    let supervisor = self.active_supervisor()?;
    let clock = self.effective_clock(supervisor);
    let base_env =
      MaterializationEnv::empty().with_supervisor(supervisor.clone()).with_defaults(self.default_attributes.clone());
    let (islands, mat) = graph.materialize_hosted_islands(&base_env, clock.as_ref())?;
    let flow_prefix = self.flow_names.next_name();
    let mut iter = islands.into_iter().enumerate();
    let root = if graph.has_default_island() { iter.next().map(|(_, island)| island) } else { None };
    let mut spawned: Vec<(ActorRef, Option<StageTimerRegistry>)> = Vec::new();
    // The root joins the running host last: a failed island leaves nothing registered there.
    while let Some((island_idx, (interpreter, island_attrs, timers))) = iter.next() {
      let merged = self.default_attributes.and(&island_attrs);
      let rollback_timers = timers.clone();
      match self.host_interpreter(interpreter, timers, &merged, &flow_prefix, island_idx) {
        | Ok(actor_ref) => spawned.push((actor_ref, rollback_timers)),
        | Err(err) => {
          if let Some(timers) = rollback_timers {
            timers.clear_all();
          }
          rollback_spawned_islands(spawned, root.into_iter().chain(iter.map(|(_, island)| island)), &err);
          return Err(err);
        },
      }
    }
    let Some((interpreter, island_attrs, timers)) = root else {
      return Ok(mat);
    };
    let merged = self.default_attributes.and(&island_attrs);
    let rollback_timers = timers.clone();
    if let Err(err) = self.materialize_interpreter_subfused(interpreter, timers, &merged, register_shell) {
      if let Some(timers) = rollback_timers {
        timers.clear_all();
      }
      rollback_spawned_islands(spawned, iter::empty(), &err);
      return Err(err);
    }
    Ok(mat)
  }

  /// Wraps `interpreter` in a [`GraphInterpreterShell`] and registers it into an existing
  /// [`ActorGraphInterpreter`] via `register_shell` (`PhasedFusingActorMaterializer.scala:855-859`).
  pub(crate) fn materialize_interpreter_subfused(
    &self,
    mut interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
    attributes: &Attributes,
    register_shell: &RegisterShellFn,
  ) -> Result<ActorRef, StreamError> {
    let (supervisor, effective_clock) = self.validate_interpreter_host(&mut interpreter, timers.as_ref())?;
    let stream_name = attributes.name_lifted().unwrap_or_else(|| String::from("stream-island"));
    let input_buffer_max = attributes.get::<InputBufferAttribute>().map_or(16, InputBufferAttribute::max);
    interpreter = interpreter.with_input_buffer_max(input_buffer_max);
    let shell_id = SHELL_COUNTER.fetch_add(1, Ordering::Relaxed) as u64;
    let flow_prefix = self.flow_names.next_name();
    let encoded_name = ActorRefName::for_actor_ref(attributes.name_lifted().as_deref(), "anonymous");
    let actor_name = format!("{flow_prefix}-0-{encoded_name}");
    let interpreter = interpreter
      .with_supervisor(supervisor.clone())
      .with_error_log_of(supervisor, supervisor.interpreter_path(&actor_name));
    let mut shell = GraphInterpreterShell::with_interpreter(shell_id, stream_name, interpreter)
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

  fn host_interpreter(
    &self,
    mut interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
    attributes: &Attributes,
    flow_prefix: &str,
    island_idx: usize,
  ) -> Result<ActorRef, StreamError> {
    let (supervisor, effective_clock) = self.validate_interpreter_host(&mut interpreter, timers.as_ref())?;
    let stream_name = attributes.name_lifted().unwrap_or_else(|| String::from("stream-island"));
    let sync_limit = attributes
      .get::<SyncProcessingLimitAttribute>()
      .map_or(SyncProcessingLimitAttribute::DEFAULT_LIMIT, SyncProcessingLimitAttribute::limit);
    let dispatcher = attributes
      .get::<DispatcherAttribute>()
      .map_or(DispatcherAttribute::DEFAULT_DISPATCHER, DispatcherAttribute::dispatcher);
    let input_buffer_max = attributes.get::<InputBufferAttribute>().map_or(16, InputBufferAttribute::max);
    interpreter = interpreter.with_input_buffer_max(input_buffer_max);
    let topology = hosted_topology(&interpreter);
    let shell_id = SHELL_COUNTER.fetch_add(1, Ordering::Relaxed) as u64;
    let encoded_name = ActorRefName::for_actor_ref(attributes.name_lifted().as_deref(), "anonymous");
    let actor_name = format!("{flow_prefix}-{island_idx}-{encoded_name}");
    let interpreter = interpreter
      .with_supervisor(supervisor.clone())
      .with_error_log_of(supervisor, supervisor.interpreter_path(&actor_name));
    let mut shell = GraphInterpreterShell::with_interpreter(shell_id, stream_name.clone(), interpreter)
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
    let stop_ref = actor_ref.clone();
    let on_shutdown: CleanupFn =
      Box::new(move || stop_ref.tell(ActorGraphInterpreterCommand::Shutdown, stop_ref.no_sender()));
    match self.retain_boundary_with_timeout(stream_name, Arc::new(actor_ref.clone()), Some(on_shutdown), None, topology)
    {
      | Ok((reg_weak, token)) => {
        release_on_stop(
          &stop_releases,
          Box::new(move || {
            if let Some(reg) = reg_weak.upgrade() {
              reg.release(token);
            }
          }),
        );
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
      let err = StreamError::from_message(
        "IllegalStateException: AfterDelay cancellation needs a clock, and the materializer has none",
      );
      interpreter.try_abort(err.clone());
      return Err(err);
    }
    Ok((supervisor, effective_clock))
  }

  fn active_supervisor(&self) -> Result<&StreamSupervisor, StreamError> {
    if self.traversal_is_closed() {
      return Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
    }
    self
      .supervisor
      .as_ref()
      .ok_or_else(|| StreamError::from_message("IllegalStateException: StreamMaterializer has no StreamSupervisor"))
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
  pub const fn default_attributes(&self) -> &Attributes {
    &self.default_attributes
  }

  /// Shuts down this materializer, stopping its [`StreamSupervisor`] via `PoisonPill`, aborting
  /// all active retained boundaries, and clearing registered snapshots
  /// (`PhasedFusingActorMaterializer.scala:447-448`).
  pub fn shutdown(&self) {
    if self.shutdown_flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok() {
      if let Some(supervisor) = &self.supervisor {
        supervisor.actor_ref().tell(PoisonPill, supervisor.actor_ref().no_sender());
      }
    }
    self.registry.shutdown_all();
    let cleared = self.snapshots.with(|reg| mem::take(&mut reg.entries));
    drop(cleared);
  }

  /// Advances all active subscription-timeout timers retained by this materializer to
  /// `elapsed_millis`, firing any expired timeout hooks strictly outside internal locks.
  pub fn advance_subscription_timeouts(&self, elapsed_millis: u64) {
    self.registry.advance_timeouts(elapsed_millis);
  }

  /// Creates and retains a [`FanoutPublisherBridge`] configured from merged attributes
  /// (`self.default_attributes().and(attrs)`), wiring both materializer `shutdown()` abort
  /// and `advance_subscription_timeouts` monitoring.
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
    let created_at = self.registry.elapsed_millis();
    let weak_for_shutdown = Arc::downgrade(&bridge);
    let on_shutdown: CleanupFn = Box::new(move || {
      if let Some(b) = weak_for_shutdown.upgrade() {
        b.abort(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
      }
    });
    let weak_for_timeout = Arc::downgrade(&bridge);
    let timeout_fn: Box<dyn Fn(u64) + Send + Sync> = Box::new(move |now_millis| {
      if let Some(b) = weak_for_timeout.upgrade() {
        b.check_timeout(now_millis.saturating_sub(created_at));
      }
    });
    let on_timeout: TimeoutFn = Arc::from(timeout_fn);
    let name = merged.name_lifted().unwrap_or_else(|| String::from("fanout-publisher"));
    let snapshot = boundary_snapshot(&name);
    let (reg, token) =
      self.retain_boundary_with_timeout(name, bridge.clone(), Some(on_shutdown), Some(on_timeout), snapshot)?;
    bridge.set_retention(reg, token);
    Ok(bridge)
  }

  /// Returns `true` if this materializer has been shut down
  /// (`PhasedFusingActorMaterializer.scala:450`).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.shutdown_flag.load(Ordering::Acquire)
  }

  /// Returns the number of currently active boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.registry.len()
  }

  /// Registers a live [`StreamSnapshot`] for inspection via
  /// [`MaterializerState`](super::MaterializerState).
  #[must_use]
  pub fn register_stream_snapshot(&self, snapshot: StreamSnapshot) -> u64 {
    let mut pending = Some(snapshot);
    let (id, prev) = self.snapshots.with(|reg| {
      let id = reg.next_id;
      reg.next_id = reg.next_id.saturating_add(1);
      let prev = pending.take().and_then(|s| reg.entries.insert(id, s));
      (id, prev)
    });
    drop(pending);
    drop(prev);
    id
  }

  /// Removes a previously registered [`StreamSnapshot`].
  pub fn unregister_stream_snapshot(&self, id: u64) {
    let removed = self.snapshots.with(|reg| reg.entries.remove(&id));
    drop(removed);
  }

  /// Captures snapshots of all streams currently registered in this materializer.
  #[must_use]
  pub fn stream_snapshots(&self) -> Vec<StreamSnapshot> {
    self.snapshots.with(|reg| reg.entries.values().cloned().collect())
  }

  fn traversal_is_closed(&self) -> bool {
    self.is_shutdown() || self.supervisor_stopped.as_ref().is_some_and(|stopped| stopped())
  }

  /// Executes a completed [`Traversal`] on this materializer, enforcing the shutdown guard,
  /// attribute scoping stack, island nesting, and `matValueStack` invariants
  /// (`PhasedFusingActorMaterializer.scala:475-596`).
  pub fn materialize_traversal(&self, traversal: &Traversal) -> Result<MatValue, StreamError> {
    if self.traversal_is_closed() {
      return Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
    }
    let mut attr_stack = vec![self.default_attributes.clone()];
    let mut island_tracking = IslandTracking::new();
    let mut mat_stack: Vec<MatValue> = Vec::new();
    let mut depth: u32 = 0;

    for step in traversal.steps() {
      depth = self.execute_traversal_step(
        step,
        depth,
        traversal.wires(),
        &mut attr_stack,
        &mut island_tracking,
        &mut mat_stack,
      )?;
    }

    if self.traversal_is_closed() {
      return Err(StreamError::from_message("IllegalStateException: Materializer shut down during materialization"));
    }
    if island_tracking.nesting_depth() != 0 || attr_stack.len() != 1 {
      return Err(StreamError::from_message("unbalanced island or attribute nesting in Traversal"));
    }
    if mat_stack.len() != 1 {
      return Err(StreamError::from_message("matValueStack must contain exactly one final materialized value"));
    }
    mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack unexpectedly empty"))
  }

  fn execute_traversal_step(
    &self,
    step: &TraversalStep,
    depth: u32,
    explicit_wires: &[(usize, usize)],
    attr_stack: &mut Vec<Attributes>,
    island_tracking: &mut IslandTracking,
    mat_stack: &mut Vec<MatValue>,
  ) -> Result<u32, StreamError> {
    match step {
      | TraversalStep::MaterializeAtomic { inlets, input_offset, factory, .. } => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::MaterializeAtomic)
          .ok_or_else(|| StreamError::from_message("matValueStack overflow"))?;
        wire_atomic_inputs(island_tracking, *inlets, *input_offset, explicit_wires)?;
        let current_attrs = attr_stack.last().unwrap_or(&self.default_attributes);
        let value = factory(current_attrs)?;
        mat_stack.push(value);
        Ok(next_depth)
      },
      | TraversalStep::Pop => pop_materialized(depth, mat_stack),
      | TraversalStep::PushNotUsed => push_not_used(depth, mat_stack),
      | TraversalStep::Transform(transform) => transform_materialized(depth, mat_stack, transform.as_ref()),
      | TraversalStep::Compose { combine, reverse } => {
        compose_materialized(depth, mat_stack, combine.as_ref(), *reverse)
      },
      | TraversalStep::PushAttributes(attrs) => {
        let current = attr_stack.last().unwrap_or(&self.default_attributes);
        attr_stack.push(current.and(attrs));
        Ok(depth)
      },
      | TraversalStep::PopAttributes => {
        if attr_stack.len() <= 1 {
          return Err(StreamError::from_message("attribute stack underflow on PopAttributes"));
        }
        let popped = attr_stack.pop();
        drop(popped);
        Ok(depth)
      },
      | TraversalStep::EnterIsland(island_id) => {
        island_tracking.enter_island(*island_id);
        Ok(depth)
      },
      | TraversalStep::ExitIsland => {
        let _exited = island_tracking.exit_island()?;
        Ok(depth)
      },
    }
  }

  /// Returns a weak handle to the internal retention registry for `RetainedPublisher`.
  #[must_use]
  pub(crate) fn registry_weak(&self) -> Weak<RetainedRegistry> {
    Arc::downgrade(&self.registry)
  }

  /// Returns the shared explicit shutdown flag for `RetainedPublisher`.
  #[must_use]
  pub(crate) fn shutdown_flag_arc(&self) -> Arc<AtomicBool> {
    self.shutdown_flag.clone()
  }

  /// Retains `resource` with a shutdown abort hook and live [`StreamSnapshot`] tied to
  /// its lifecycle until released via `(Weak<RetainedRegistry>, token)` or `shutdown()`.
  pub(crate) fn retain_boundary(
    &self,
    stream_name: String,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
  ) -> Result<(Weak<RetainedRegistry>, u64), StreamError> {
    let snapshot = boundary_snapshot(&stream_name);
    self.retain_boundary_with_timeout(stream_name, resource, on_shutdown, None, snapshot)
  }

  /// Retains `resource` and publishes `snapshot` as its live stream until it is released.
  fn retain_boundary_with_timeout(
    &self,
    stream_name: String,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
    on_timeout: Option<TimeoutFn>,
    snapshot: InterpreterSnapshot,
  ) -> Result<(Weak<RetainedRegistry>, u64), StreamError> {
    let snap_id = self.register_stream_snapshot(StreamSnapshot::new(stream_name, vec![snapshot], Vec::new()));
    let snapshots_weak = Arc::downgrade(&self.snapshots);
    let on_release: CleanupFn = Box::new(move || {
      if let Some(snaps) = snapshots_weak.upgrade() {
        let removed = snaps.with(|reg| reg.entries.remove(&snap_id));
        drop(removed);
      }
    });
    match self.registry.try_retain_with_hooks(resource, on_shutdown, Some(on_release), on_timeout) {
      | Ok(token) => Ok((Arc::downgrade(&self.registry), token)),
      | Err((sh, rel)) => {
        if let Some(hook) = sh {
          hook();
        }
        if let Some(release_hook) = rel {
          release_hook();
        }
        Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"))
      },
    }
  }
}

impl Default for StreamMaterializer {
  fn default() -> Self {
    Self::defaults()
  }
}

fn wire_atomic_inputs(
  island_tracking: &mut IslandTracking,
  inlets: usize,
  input_offset: isize,
  explicit_wires: &[(usize, usize)],
) -> Result<(), StreamError> {
  let base_slot = island_tracking.global_offset();
  for _ in 0..inlets {
    let _local_slot = island_tracking.wire_in()?;
  }
  let after_slot = island_tracking.global_offset();
  let mut applied_explicit = false;
  for &(_out_slot, in_slot) in explicit_wires {
    let in_u32 =
      u32::try_from(in_slot).map_err(|_| StreamError::from_message("explicit wire target slot exceeds u32"))?;
    if in_u32 >= base_slot && in_u32 < after_slot {
      let _locality = island_tracking.wire_out(in_u32)?;
      applied_explicit = true;
    }
  }
  if !applied_explicit && inlets > 0 && !(input_offset == -1 && base_slot == 0) {
    wire_relative_input(island_tracking, base_slot, after_slot, input_offset)?;
  }
  Ok(())
}

fn wire_relative_input(
  island_tracking: &mut IslandTracking,
  base_slot: u32,
  after_slot: u32,
  input_offset: isize,
) -> Result<(), StreamError> {
  let delta = i32::try_from(input_offset).map_err(|_| StreamError::from_message("wiring input_offset out of range"))?;
  let target_slot =
    base_slot.checked_add_signed(delta).ok_or_else(|| StreamError::from_message("wiring input_offset overflow"))?;
  if target_slot < after_slot {
    let _locality = island_tracking.wire_out(target_slot)?;
  }
  Ok(())
}

fn pop_materialized(depth: u32, mat_stack: &mut Vec<MatValue>) -> Result<u32, StreamError> {
  let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Pop)
    .ok_or_else(|| StreamError::from_message("matValueStack underflow on Pop"))?;
  let popped = mat_stack.pop();
  drop(popped);
  Ok(next_depth)
}

fn push_not_used(depth: u32, mat_stack: &mut Vec<MatValue>) -> Result<u32, StreamError> {
  let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::PushNotUsed)
    .ok_or_else(|| StreamError::from_message("matValueStack overflow on PushNotUsed"))?;
  mat_stack.push(MatValue::not_used());
  Ok(next_depth)
}

fn transform_materialized(
  depth: u32,
  mat_stack: &mut Vec<MatValue>,
  transform: &dyn Fn(MatValue) -> Result<MatValue, StreamError>,
) -> Result<u32, StreamError> {
  let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Transform)
    .ok_or_else(|| StreamError::from_message("matValueStack underflow on Transform"))?;
  let top = mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack empty on Transform"))?;
  let transformed = transform(top)?;
  mat_stack.push(transformed);
  Ok(next_depth)
}

fn compose_materialized(
  depth: u32,
  mat_stack: &mut Vec<MatValue>,
  combine: &dyn Fn(MatValue, MatValue) -> Result<MatValue, StreamError>,
  reverse: bool,
) -> Result<u32, StreamError> {
  let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Compose)
    .ok_or_else(|| StreamError::from_message("matValueStack underflow on Compose"))?;
  let first = mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack empty on Compose"))?;
  let second =
    mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack missing second operand on Compose"))?;
  let combined = if reverse { combine(second, first)? } else { combine(first, second)? };
  mat_stack.push(combined);
  Ok(next_depth)
}

/// The snapshot of a retained boundary that hosts no interpreter of its own: the boundary as one
/// logic with one connection.
fn boundary_snapshot(name: &str) -> InterpreterSnapshot {
  InterpreterSnapshot::Running {
    logics: vec![LogicSnapshot::new(0, name, false)],
    connections: vec![ConnectionSnapshotState::ShouldPull],
    stopped_logics: Vec::new(),
  }
}

/// The stages and connections of `interpreter` as its island starts hosting it.
fn hosted_topology(interpreter: &GraphInterpreter) -> InterpreterSnapshot {
  let snapshot = interpreter.to_snapshot();
  let logics: Vec<LogicSnapshot> = snapshot
    .stage_labels
    .into_iter()
    .enumerate()
    .map(|(index, label)| LogicSnapshot::new(index, label, interpreter.stage(index).is_finalized()))
    .collect();
  let stopped_logics = logics.iter().filter(|logic| logic.is_stopped()).cloned().collect();
  InterpreterSnapshot::Running {
    logics,
    connections: snapshot.connections.into_iter().map(|(_, _, state)| state).collect(),
    stopped_logics,
  }
}

/// Keeps `release` until the island actor stops, or runs it at once when its `postStop` already ran
/// (a stream can complete while its actor starts, before the materializer publishes its handles).
fn release_on_stop(releases: &LockCell<SupervisorAborts>, release: AbortHook) {
  if let Err(release) = releases.with(|held| held.hold(release)) {
    release();
  }
}

/// Stops every island actor spawned so far and clears all island timer registries and remaining
/// interpreters when multi-island materialization fails partway through.
fn rollback_spawned_islands(
  spawned: Vec<(ActorRef, Option<StageTimerRegistry>)>,
  remaining: impl Iterator<Item = (GraphInterpreter, Attributes, Option<StageTimerRegistry>)>,
  err: &StreamError,
) {
  for (actor_ref, timers) in spawned.into_iter().rev() {
    if let Some(timers) = timers {
      timers.clear_all();
    }
    actor_ref.tell(ActorGraphInterpreterCommand::Shutdown, actor_ref.no_sender());
  }
  for (mut interpreter, _attrs, timers) in remaining {
    if let Some(timers) = timers {
      timers.clear_all();
    }
    interpreter.try_abort(err.clone());
  }
}
