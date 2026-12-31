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

//! Runs a [`Traversal`] and returns its islands (`PhasedFusingActorMaterializer.scala:486-596,739-827`).

use alloc::{boxed::Box, collections::BTreeMap, format, vec, vec::Vec};
use core::{any::Any, mem};

use fraktor_stream_domain::{
  graph_ops::PortName,
  traversal::{AssignedPort, IslandPhase},
};

use super::{
  mat_value_stack::MatValueStack,
  pending_islands::PendingIslands,
  pending_subscriptions::PendingSubscriptions,
  phase_island::PhaseIsland,
  traversal_wiring::{Port, TraversalWiring},
  wire_end::WireEnd,
  IslandTag, MatValue, Traversal, TraversalStep,
};
use crate::kernel::{
  async_time::SharedClock,
  attributes::{Attributes, InputBufferAttribute},
  boundary::{IslandInputBoundary, IslandOutputBoundary, Publisher, PublisherOutputBoundary, RetainedPublisher},
  error::StreamError,
  interpreter::GraphInterpreter,
  io::IllegalStateError,
  stage::{CreateContext, MaterializationEnv, StageLogic},
  sync::Arc,
};

const DEFAULT_INPUT_BUFFER_MAX: u32 = 16;

type ErasedSource = Arc<dyn Publisher<Box<dyn Any + Send>>>;
type TakePublisherFn = Box<dyn FnOnce(ErasedSource) -> Result<(), StreamError> + Send>;

/// The islands of a traversal, which are ready but do not run yet, and its materialized value.
pub(crate) struct MaterializedTraversal {
  /// The islands in the order in which the traversal enters them, always starting with the default
  /// island even when every stage lies in an explicit island
  /// (`PhasedFusingActorMaterializer.scala:586,829-871`).
  pub(crate) islands: Vec<PhaseIsland>,
  /// Whether `islands[0]` is a synthesized empty default island omitted by `TraversalWiring`.
  pub(crate) empty_default_island: bool,
  pub(crate) cross_island_wire_count: usize,
  pub(crate) value: MatValue,
  pub(crate) subscriptions: PendingSubscriptions,
}

struct Visit {
  attributes: Vec<Attributes>,
  /// The effective attributes of the default island and of each entered one.
  entered: Vec<Attributes>,
  logics: Vec<Vec<StageLogic>>,
  /// The input buffer of each atomic module.
  input_buffers: Vec<u32>,
  unbatched_inputs: Vec<bool>,
  /// The publisher of each source module and the consumer of each sink module, by atomic module.
  sources: BTreeMap<usize, ErasedSource>,
  sinks: BTreeMap<usize, TakePublisherFn>,
  values: MatValueStack,
}

impl MaterializedTraversal {
  /// Visits `traversal` once: each atomic module gives its logic to the current island and its
  /// materialized value to the stack.
  ///
  /// Every module inherits the defaults of `env` and `attributes`. `root_attributes` belong to the
  /// default island alone.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of the first factory or operation that fails, or of a traversal that is
  /// not balanced.
  pub(crate) fn run(
    traversal: &Traversal,
    attributes: &Attributes,
    root_attributes: &Attributes,
    env: &MaterializationEnv,
    clock: Option<&SharedClock>,
  ) -> Result<Self, StreamError> {
    let wiring = TraversalWiring::of(traversal)?;
    let pending = PendingIslands::new(wiring.islands.len(), env, clock);
    let defaults = env.defaults().map_or_else(Attributes::none, Clone::clone);
    let subscriptions = PendingSubscriptions::new();
    let mut visit = Visit {
      attributes: vec![defaults.and(attributes)],
      entered: vec![defaults.and(root_attributes).and(attributes)],
      logics: (0..wiring.islands.len()).map(|island| Vec::with_capacity(wiring.stage_count(island))).collect(),
      input_buffers: Vec::with_capacity(wiring.atomics.len()),
      unbatched_inputs: Vec::with_capacity(wiring.atomics.len()),
      sources: BTreeMap::new(),
      sinks: BTreeMap::new(),
      values: MatValueStack::default(),
    };
    let value = match visit.run(traversal, &wiring, &pending).and_then(|value| {
      visit.connect_boundaries(&wiring, env, &subscriptions)?;
      Ok(value)
    }) {
      | Ok(value) => value,
      | Err(err) => {
        subscriptions.abort(&err);
        visit.abort_all(&err);
        return Err(err);
      },
    };

    let mut islands: Vec<PhaseIsland> = mem::take(&mut visit.logics)
      .into_iter()
      .zip(pending.into_timers())
      .enumerate()
      .map(|(island, (logics, timers))| PhaseIsland {
        interpreter: GraphInterpreter::new(logics, wiring.connections(island)),
        attributes: visit.entered[wiring.islands[island]].clone(),
        timers,
      })
      .collect();
    let empty_default_island = wiring.islands.first() != Some(&0);
    if empty_default_island {
      // Pekko calls `onIslandReady()` on the default island even when it has no logics
      // (`PhasedFusingActorMaterializer.scala:586,829-871`).
      islands.insert(
        0,
        PhaseIsland {
          interpreter: GraphInterpreter::new(Vec::new(), Vec::new()),
          attributes: visit.entered[0].clone(),
          timers: None,
        },
      );
    }
    Ok(Self {
      subscriptions,
      islands,
      empty_default_island,
      cross_island_wire_count: wiring.cross_island_wire_count(),
      value,
    })
  }
}

/// Refuses an island that the materializer cannot run (`phases(tag)`,
/// `PhasedFusingActorMaterializer.scala:248`).
fn require_phase(tag: IslandTag) -> Result<(), StreamError> {
  match IslandPhase::of_tag(tag.name().as_bytes()) {
    | Some(IslandPhase::GraphStage) => Ok(()),
    | None => Err(StreamError::from_message(format!("no phase for the island tag {}", tag.name()))),
  }
}

impl Visit {
  fn run(
    &mut self,
    traversal: &Traversal,
    wiring: &TraversalWiring,
    pending: &PendingIslands,
  ) -> Result<MatValue, StreamError> {
    for step in traversal.steps() {
      let visit = self.input_buffers.len();
      self.step(step, wiring, pending)?;
      if self.input_buffers.len() > visit {
        wiring.assigned_ports[visit].iter().try_for_each(|port| self.require_handler(*port, traversal, wiring))?;
      }
    }
    if self.attributes.len() != 1 {
      return Err(StreamError::from_message("unbalanced attribute nesting in Traversal"));
    }
    mem::take(&mut self.values).finish()
  }

  /// Fails unless the stage of `port` has a handler for it (`PhasedFusingActorMaterializer.scala:777-793,809`).
  /// The port of a source or sink module needs none (`:911-915,946-948`).
  fn require_handler(
    &self,
    port: AssignedPort,
    traversal: &Traversal,
    wiring: &TraversalWiring,
  ) -> Result<(), StreamError> {
    let &Port { atomic, index } = match port {
      | AssignedPort::Inlet(slot) => &wiring.inlets[slot],
      | AssignedPort::Outlet(slot) => &wiring.outlets[slot],
    };
    let place = &wiring.atomics[atomic];
    let Some(logic) = place.island.map(|island| &self.logics[island][place.stage_id]) else {
      return Ok(());
    };
    let handled = match port {
      | AssignedPort::Inlet(_) => logic.has_in_handler(index),
      | AssignedPort::Outlet(_) => logic.has_out_handler(index),
    };
    if handled {
      return Ok(());
    }
    Err(missing_handler(logic, traversal.port_names(atomic)))
  }

  /// Aborts every stage created so far through `GraphInterpreter::try_abort`, releasing owned
  /// registrations, actors, callbacks, and boundary-abort hooks without starting uninitialized
  /// stages.
  fn abort_all(&mut self, error: &StreamError) {
    for logics in mem::take(&mut self.logics) {
      if !logics.is_empty() {
        GraphInterpreter::new(logics, Vec::new()).try_abort(error.clone());
      }
    }
  }

  fn step(
    &mut self,
    step: &TraversalStep,
    wiring: &TraversalWiring,
    pending: &PendingIslands,
  ) -> Result<(), StreamError> {
    match step {
      | TraversalStep::MaterializeAtomic { factory, .. } => {
        let place = &wiring.atomics[self.input_buffers.len()];
        let Some(island) = place.island else {
          return Err(StreamError::from_message("a stage must have an island"));
        };
        let effective = self.effective_attributes();
        let cx = CreateContext::new(effective, pending.env(island)).with_stage_id(place.stage_id);
        let (logic, value) = factory(place.in_connections.clone(), place.out_connections.clone(), &cx)?;
        if logic.in_connections() != place.in_connections || logic.out_connections() != place.out_connections {
          self.logics[island].push(logic);
          return Err(StreamError::from_message("the logic of an atomic module must keep its connections"));
        }
        self.push_input_buffer();
        self.logics[island].push(logic);
        self.values.push_atomic(value)
      },
      | TraversalStep::MaterializeSource(module) => {
        let (publisher, value) = module.create(&self.enter_module(pending))?;
        self.sources.insert(self.input_buffers.len(), publisher);
        self.push_input_buffer();
        self.values.push_atomic(value)
      },
      | TraversalStep::MaterializeSink(module) => {
        let (take, value) = module.create(&self.enter_module(pending))?;
        self.sinks.insert(self.input_buffers.len(), take);
        self.push_input_buffer();
        self.values.push_atomic(value)
      },
      | TraversalStep::Pop => self.values.pop(),
      | TraversalStep::PushNotUsed => self.values.push_not_used(),
      | TraversalStep::Transform(transform) => self.values.transform(transform.as_ref()),
      | TraversalStep::Compose { combine, reverse } => self.values.compose(combine.as_ref(), *reverse),
      | TraversalStep::PushAttributes(attributes) => {
        self.attributes.push(self.effective_attributes().and(attributes));
        Ok(())
      },
      | TraversalStep::PopAttributes => {
        if self.attributes.len() == 1 {
          return Err(StreamError::from_message("attribute stack underflow on PopAttributes"));
        }
        drop(self.attributes.pop());
        Ok(())
      },
      | TraversalStep::EnterIsland(tag) => {
        require_phase(*tag)?;
        self.entered.push(self.effective_attributes().clone());
        Ok(())
      },
      | TraversalStep::ExitIsland => Ok(()),
    }
  }

  /// Records the island of a source or sink module and returns the context that creates it.
  fn enter_module<'a>(&'a mut self, pending: &'a PendingIslands) -> CreateContext<'a> {
    self.entered.push(self.effective_attributes().clone());
    CreateContext::new(self.effective_attributes(), pending.module_env())
  }

  fn push_input_buffer(&mut self) {
    let effective = self.effective_attributes();
    let unbatched = effective.is_unbatched_input();
    let attribute = effective.get::<InputBufferAttribute>();
    self.input_buffers.push(attribute.map_or(DEFAULT_INPUT_BUFFER_MAX, InputBufferAttribute::max));
    self.unbatched_inputs.push(unbatched);
  }

  /// Bridges each wire that leaves an island (`createPublisher`, `takePublisher`): by an output and an
  /// input boundary between two actors, by one boundary next to a source or sink module, and by a
  /// direct subscription between two modules.
  fn connect_boundaries(
    &mut self,
    wiring: &TraversalWiring,
    env: &MaterializationEnv,
    subscriptions: &PendingSubscriptions,
  ) -> Result<(), StreamError> {
    let retained =
      |publisher: ErasedSource| RetainedPublisher::new(publisher, env.materializer(), subscriptions.tracker());
    for wire in &wiring.boundary_wires {
      match (wire.from, wire.to) {
        | (WireEnd::Stage { island: from, connection: out }, WireEnd::Stage { island: to, connection }) => {
          let (output, output_logic, to_upstream) = if self.unbatched_inputs[wire.to_atomic] {
            IslandOutputBoundary::build_with_batching(out, true)
          } else {
            IslandOutputBoundary::build(out)
          };
          let (input, input_logic, to_downstream) =
            IslandInputBoundary::build(connection, self.input_buffers[wire.to_atomic]);
          output.connect_downstream(to_downstream);
          input.connect_upstream(to_upstream);
          self.logics[from].push(output_logic);
          self.logics[to].push(input_logic);
        },
        | (WireEnd::Module(source), WireEnd::Stage { island, connection }) => {
          let (input, input_logic, to_stage) =
            IslandInputBoundary::build(connection, self.input_buffers[wire.to_atomic]);
          if let Some(publisher) = self.sources.remove(&source) {
            let publisher: Box<dyn Publisher<Box<dyn Any + Send>>> = Box::new(retained(publisher).for_island());
            input.connect_publisher(Arc::from(publisher), to_stage);
          }
          self.logics[island].push(input_logic);
        },
        | (WireEnd::Stage { island, connection }, WireEnd::Module(sink)) => {
          let (output_logic, publisher) = PublisherOutputBoundary::build(connection);
          self.logics[island].push(output_logic);
          self.attach(sink, Some(publisher))?;
        },
        | (WireEnd::Module(source), WireEnd::Module(sink)) => {
          let publisher = self.sources.remove(&source).map(|publisher| -> ErasedSource {
            let publisher: Box<dyn Publisher<Box<dyn Any + Send>>> = Box::new(retained(publisher));
            Arc::from(publisher)
          });
          self.attach(sink, publisher)?;
        },
      }
    }
    Ok(())
  }

  fn attach(&mut self, sink: usize, publisher: Option<ErasedSource>) -> Result<(), StreamError> {
    if let Some((take, publisher)) = self.sinks.remove(&sink).zip(publisher) {
      take(publisher)?;
    }
    Ok(())
  }

  /// The top of the attribute stack, which `PopAttributes` never empties.
  fn effective_attributes(&self) -> &Attributes {
    &self.attributes[self.attributes.len() - 1]
  }
}

impl Drop for Visit {
  fn drop(&mut self) {
    if self.logics.iter().any(|logics| !logics.is_empty()) {
      self.abort_all(&StreamError::from_message("materialization aborted during unwind"));
    }
  }
}

/// The error for the first port of `logic` without a handler, inlets first, whichever port the materializer
/// was about to connect (`failOnMissingHandler`, `PhasedFusingActorMaterializer.scala:873-886`).
///
/// A port without a name goes by its number, which counts the inlets and then the outlets.
fn missing_handler(logic: &StageLogic, names: &[PortName]) -> StreamError {
  let inlets = logic.in_connections().len();
  let missing = logic.first_missing_handler();
  let side = if missing < inlets { "in" } else { "out" };
  let port = match names.get(missing) {
    | Some(name) if missing < inlets => format!("in port [{name}]"),
    // Pekko leaves this bracket open.
    | Some(name) => format!("out port [{name}"),
    | None => format!("{side} port id [{missing}]"),
  };
  StreamError::from_error(IllegalStateError::new(format!(
    "No handler defined in stage [{}] for {port}. All inlets and outlets must be assigned a handler with setHandler in \
     the constructor of your graph stage logic.",
    logic.log_name()
  )))
}
