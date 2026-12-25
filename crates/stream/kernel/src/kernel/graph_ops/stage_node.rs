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

//! One stage blueprint added to a [`GraphDsl`](super::GraphDsl), waiting for materialization.

use alloc::{boxed::Box, vec, vec::Vec};
use core::any::type_name;

use fraktor_stream_kernel_domain::graph_ops::PortSlot;

use super::{mat_op::AnyMat, GraphStage, StageRef};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, MaterializationEnv, StageLogic},
  sync::Arc,
};

type BoxedNodeFactory =
  Box<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, AnyMat), StreamError> + Send + Sync>;
type NodeFactory =
  Arc<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, AnyMat), StreamError> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct StageNode {
  factory: NodeFactory,
  inlets: Vec<PortSlot>,
  outlets: Vec<PortSlot>,
  attributes: Attributes,
  island_id: usize,
}

impl StageNode {
  pub(crate) fn from_stage_ref<G: GraphStage>(stage: StageRef<G>, attributes: Attributes, island_id: usize) -> Self {
    let inlets = vec![PortSlot::new(); stage.inlet_count()];
    let outlets = vec![PortSlot::new(); stage.outlet_count()];
    let factory_fn: BoxedNodeFactory = Box::new(move |ins, outs, cx| {
      let (mut logic, mat) = stage.create_logic_and_materialized_value(ins, outs, cx)?;
      logic.complete_with(type_name::<G>(), cx.inherited());
      Ok((logic, Box::new(mat) as AnyMat))
    });
    let factory: NodeFactory = Arc::from(factory_fn);
    Self { factory, inlets, outlets, attributes, island_id }
  }

  pub(crate) const fn island_id(&self) -> usize {
    self.island_id
  }
  pub(crate) fn set_island_id(&mut self, island_id: usize) {
    self.island_id = island_id;
  }
  pub(crate) const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  pub(crate) fn inlet_slot(&self, port: usize) -> PortSlot {
    self.inlets[port]
  }

  pub(crate) fn outlet_slot(&self, port: usize) -> PortSlot {
    self.outlets[port]
  }

  pub(crate) fn set_inlet_slot(&mut self, port: usize, slot: PortSlot) {
    self.inlets[port] = slot;
  }

  pub(crate) fn set_outlet_slot(&mut self, port: usize, slot: PortSlot) {
    self.outlets[port] = slot;
  }

  pub(crate) fn inlet_count(&self) -> usize {
    self.inlets.len()
  }

  pub(crate) fn outlet_count(&self) -> usize {
    self.outlets.len()
  }

  pub(crate) fn all_settled(&self) -> bool {
    self.inlets.iter().chain(self.outlets.iter()).all(|slot| slot.is_settled())
  }

  pub(crate) fn conceal_ports(&mut self) {
    for slot in self.inlets.iter_mut().chain(self.outlets.iter_mut()) {
      *slot = PortSlot { wired: slot.wired, exposed: false };
    }
  }

  pub(crate) fn prepend_attributes(&mut self, inherited: &Attributes) {
    self.attributes = inherited.and(&self.attributes);
  }

  pub(crate) fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    inherited: &Attributes,
    env: &MaterializationEnv,
    stage_id: usize,
  ) -> Result<(StageLogic, AnyMat), StreamError> {
    // Layers stack least specific first: materializer defaults, then the inherited subgraph and
    // closed-graph attributes, then the stage's own. `Attributes::get` resolves the stacked list
    // through the proven most-specific lookup, so the stage's own attributes win.
    let defaults = env.defaults().map_or_else(Attributes::none, Clone::clone);
    let effective = defaults.and(inherited).and(&self.attributes);
    let cx = CreateContext::new(&effective, env).with_stage_id(stage_id);
    (self.factory)(in_connections, out_connections, &cx)
  }
}
