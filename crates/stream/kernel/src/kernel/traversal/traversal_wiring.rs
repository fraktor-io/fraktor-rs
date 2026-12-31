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

//! Islands, slots, and connections of a [`Traversal`]
//! (`PhasedFusingActorMaterializer.scala:175-418,756-827`).
//!
//! Pekko creates a logic first and assigns its ports to connections while it goes on. A logic of this
//! crate takes the ids of its connections when it is created, so this visit finds them before the first
//! factory runs. It gives out the same slots: an inlet takes the next local slot of its island, and a
//! connection to an output boundary comes behind all of them.

use alloc::{collections::BTreeSet, vec, vec::Vec};

use fraktor_stream_domain::traversal::WireLocality;

use super::{
  assigned_port::AssignedPort, atomic_wiring::AtomicWiring, boundary_wire::BoundaryWire,
  island_tracking::IslandTracking, wire_end::WireEnd, Traversal, TraversalStep,
};
use crate::kernel::{error::StreamError, interpreter::Connection};

type Owner = Option<(usize, usize)>;

struct Port {
  atomic: usize,
  index: usize,
}

/// The ports of a traversal in the order of its visit. A stage holds the number of the island that it
/// entered until the empty islands are left out.
#[derive(Default)]
struct VisitedPorts {
  atomics: Vec<AtomicWiring>,
  inlets: Vec<Port>,
  outlets: Vec<Port>,
  /// `(outlet, inlet)` that a linear traversal wires without an explicit wire.
  linear: Vec<(usize, usize)>,
}

/// The atomic modules of a traversal placed in its islands, and the connections between them.
///
/// An island without a stage is left out, except for the default island of an empty traversal: the
/// island of a source or sink module has no actor.
pub(crate) struct TraversalWiring {
  pub(crate) atomics: Vec<AtomicWiring>,
  /// For each island the number of the `EnterIsland` that made it, or `0` for the default island.
  pub(crate) islands: Vec<usize>,
  pub(crate) boundary_wires: Vec<BoundaryWire>,
  /// The wired ports of the stages in the order in which they get their connections.
  pub(crate) assigned_ports: Vec<AssignedPort>,
  /// For each island the number of its stages, with its boundary stages.
  stage_counts: Vec<usize>,
  connections: Vec<Vec<(Owner, Owner)>>,
}

impl TraversalWiring {
  /// Places every module and port of `traversal`.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the islands are not balanced, there are too many slots, or two wires
  /// share a port.
  pub(crate) fn of(traversal: &Traversal) -> Result<Self, StreamError> {
    let mut tracking = IslandTracking::new();
    let mut ports = visit(traversal, &mut tracking)?;
    let wires = resolve_wires(traversal.wires(), &ports)?;
    let assigned_ports = assigned_ports(&ports, &wires);

    let entered: BTreeSet<usize> = ports.atomics.iter().filter_map(|atomic| atomic.island).collect();
    let islands: Vec<usize> = if ports.atomics.is_empty() { vec![0] } else { entered.into_iter().collect() };
    let mut connections: Vec<Vec<(Owner, Owner)>> = islands.iter().map(|_| Vec::new()).collect();
    let mut logics = vec![0_usize; islands.len()];
    let raw_islands: Vec<Option<usize>> = ports.atomics.iter().map(|atomic| atomic.island).collect();
    for atomic in &mut ports.atomics {
      atomic.island = atomic.island.map(|raw| islands.partition_point(|&island| island < raw));
      if let Some(island) = atomic.island {
        logics[island] += 1;
      }
    }
    for inlet in &ports.inlets {
      let atomic = &ports.atomics[inlet.atomic];
      if let Some(island) = atomic.island {
        connections[island].push((None, Some((atomic.stage_id, inlet.index))));
      }
    }

    let mut boundary_wires = Vec::new();
    let mut open = vec![true; ports.outlets.len()];
    for (out, input) in wires {
      open[out] = false;
      let (from, to) = (&ports.outlets[out], &ports.inlets[input]);
      if let Some(raw_island) = raw_islands[from.atomic] {
        if tracking.wire_between(slot(raw_island)?, slot(input)?)? == WireLocality::SameIslandFused {
          let sink = &ports.atomics[to.atomic];
          let in_connection = sink.in_connections[to.index];
          let source = &mut ports.atomics[from.atomic];
          source.out_connections[from.index] = in_connection;
          if let Some(island) = source.island {
            connections[island][in_connection].0 = Some((source.stage_id, from.index));
          }
          continue;
        }
      }
      let source = &mut ports.atomics[from.atomic];
      let from_end = match source.island {
        | Some(island) => {
          let connection = connections[island].len();
          source.out_connections[from.index] = connection;
          connections[island].push((Some((source.stage_id, from.index)), Some((logics[island], 0))));
          logics[island] += 1;
          WireEnd::Stage { island, connection }
        },
        | None => WireEnd::Module(from.atomic),
      };
      let sink = &ports.atomics[to.atomic];
      let to_end = match sink.island {
        | Some(island) => {
          let connection = sink.in_connections[to.index];
          connections[island][connection].0 = Some((logics[island], 0));
          logics[island] += 1;
          WireEnd::Stage { island, connection }
        },
        | None => WireEnd::Module(to.atomic),
      };
      boundary_wires.push(BoundaryWire { from: from_end, to: to_end, to_atomic: to.atomic });
    }
    // Pekko leaves a port without a partner unassigned and does not report it (`:356-405`).
    for (outlet, _) in ports.outlets.iter().zip(open).filter(|(_, open)| *open) {
      let source = &mut ports.atomics[outlet.atomic];
      if let Some(island) = source.island {
        let own = &mut connections[island];
        source.out_connections[outlet.index] = own.len();
        own.push((Some((source.stage_id, outlet.index)), None));
      }
    }
    Ok(Self { atomics: ports.atomics, islands, boundary_wires, assigned_ports, stage_counts: logics, connections })
  }

  /// The number of wires between two islands that an actor runs.
  pub(crate) fn cross_island_wire_count(&self) -> usize {
    self.boundary_wires.iter().filter(|wire| wire.joins_actors()).count()
  }

  /// The number of stages that `island` runs, with its boundary stages.
  pub(crate) fn stage_count(&self, island: usize) -> usize {
    self.stage_counts[island]
  }

  /// Creates the connections of `island`.
  pub(crate) fn connections(&self, island: usize) -> Vec<Connection> {
    self.connections[island].iter().map(|&(out_owner, in_owner)| Connection::new(out_owner, in_owner)).collect()
  }
}

fn slot(index: usize) -> Result<u32, StreamError> {
  u32::try_from(index).map_err(|_| StreamError::from_message("a traversal has more slots or islands than u32"))
}

fn visit(traversal: &Traversal, tracking: &mut IslandTracking) -> Result<VisitedPorts, StreamError> {
  let mut ports = VisitedPorts::default();
  let mut logics: Vec<usize> = vec![0];
  for step in traversal.steps() {
    match step {
      | TraversalStep::MaterializeAtomic { inlets, outlets, input_offset, .. } => {
        let atomic = ports.atomics.len();
        let island = tracking.current_island().island_id as usize;
        if *inlets > 0 {
          let source = ports.outlets.len().checked_add_signed(*input_offset);
          ports.linear.extend(source.map(|source| (source, ports.inlets.len())));
        }
        let mut in_connections = Vec::with_capacity(*inlets);
        for index in 0..*inlets {
          in_connections.push(tracking.wire_in()? as usize);
          ports.inlets.push(Port { atomic, index });
        }
        ports.outlets.extend((0..*outlets).map(|index| Port { atomic, index }));
        ports.atomics.push(AtomicWiring {
          island: Some(island),
          stage_id: logics[island],
          in_connections,
          out_connections: vec![0; *outlets],
        });
        logics[island] += 1;
      },
      | TraversalStep::MaterializeSource(_) => {
        // The outlet of a source module takes no inlet slot, so the tracker need not enter the island.
        logics.push(0);
        ports.outlets.push(Port { atomic: ports.atomics.len(), index: 0 });
        ports.atomics.push(AtomicWiring::module());
      },
      | TraversalStep::MaterializeSink(_) => {
        tracking.enter_island(slot(logics.len())?);
        logics.push(0);
        let source = ports.outlets.len().checked_sub(1);
        ports.linear.extend(source.map(|source| (source, ports.inlets.len())));
        tracking.wire_in()?;
        ports.inlets.push(Port { atomic: ports.atomics.len(), index: 0 });
        ports.atomics.push(AtomicWiring::module());
        tracking.exit_island()?;
      },
      | TraversalStep::EnterIsland(_) => {
        tracking.enter_island(slot(logics.len())?);
        logics.push(0);
      },
      | TraversalStep::ExitIsland => {
        tracking.exit_island()?;
      },
      | _ => {},
    }
  }
  if tracking.nesting_depth() != 0 {
    return Err(StreamError::from_message("unbalanced island nesting in Traversal"));
  }
  Ok(ports)
}

/// The ports of the stages that are wired, by the visit that gives them their connection. A visit starts with
/// the inlets of its module, each followed by the outlet of an earlier module that leads to it, and ends with
/// the outlets of its module that lead back (`PhasedFusingActorMaterializer.scala:275-405,535-541`).
///
/// An outlet without a wire is not among them.
fn assigned_ports(ports: &VisitedPorts, wires: &[(usize, usize)]) -> Vec<AssignedPort> {
  let (mut sources, mut targets) = (vec![None; ports.inlets.len()], vec![None; ports.outlets.len()]);
  for &(out, input) in wires {
    sources[input] = Some(&ports.outlets[out]);
    targets[out] = Some(&ports.inlets[input]);
  }
  let mut assigned = Vec::with_capacity(ports.inlets.len() + wires.len());
  let mut assign = |port: &Port, assigned_port| {
    if ports.atomics[port.atomic].island.is_some() {
      assigned.push(assigned_port);
    }
  };
  for (inlet, source) in ports.inlets.iter().zip(sources) {
    let visit = inlet.atomic;
    assign(inlet, AssignedPort::Inlet { atomic: visit, index: inlet.index });
    if let Some(from) = source.filter(|from| from.atomic < visit) {
      assign(from, AssignedPort::Outlet { atomic: from.atomic, index: from.index, visit });
    }
  }
  for (outlet, target) in ports.outlets.iter().zip(targets) {
    let visit = outlet.atomic;
    if target.is_some_and(|to| to.atomic <= visit) {
      assign(outlet, AssignedPort::Outlet { atomic: visit, index: outlet.index, visit });
    }
  }
  assigned.sort_by_key(AssignedPort::visit);
  assigned
}

/// The explicit wires between visited ports, then the linear ones between ports that are still open.
fn resolve_wires(explicit: &[(usize, usize)], ports: &VisitedPorts) -> Result<Vec<(usize, usize)>, StreamError> {
  let mut open_outlets = vec![true; ports.outlets.len()];
  let mut open_inlets = vec![true; ports.inlets.len()];
  let mut wires = Vec::with_capacity(explicit.len());
  let visited = |&&(out, input): &&(usize, usize)| out < ports.outlets.len() && input < ports.inlets.len();
  for &(out, input) in explicit.iter().filter(visited) {
    if !(open_outlets[out] && open_inlets[input]) {
      return Err(StreamError::from_message("two wires of a Traversal share a port"));
    }
    (open_outlets[out], open_inlets[input]) = (false, false);
    wires.push((out, input));
  }
  for &(out, input) in &ports.linear {
    if open_inlets[input] && open_outlets.get(out).is_some_and(|open| *open) {
      (open_outlets[out], open_inlets[input]) = (false, false);
      wires.push((out, input));
    }
  }
  Ok(wires)
}
