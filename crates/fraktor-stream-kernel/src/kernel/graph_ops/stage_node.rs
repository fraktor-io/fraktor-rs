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

//! One stage added to a [`GraphDsl`](super::GraphDsl), waiting for its connection ids.

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_stream_kernel_domain::graph_ops::PortSlot;

use super::GraphStage;
use crate::kernel::stage::StageLogic;

type LogicFactory = Box<dyn FnOnce(Vec<usize>, Vec<usize>) -> StageLogic + Send>;

pub(crate) struct StageNode {
  factory: LogicFactory,
  inlets: Vec<PortSlot>,
  outlets: Vec<PortSlot>,
}

impl StageNode {
  pub(crate) fn from_stage<G: GraphStage>(stage: G) -> Self {
    let inlets = vec![PortSlot::new(); stage.inlet_count()];
    let outlets = vec![PortSlot::new(); stage.outlet_count()];
    let factory: LogicFactory = Box::new(move |ins, outs| stage.create_logic(ins, outs));
    Self { factory, inlets, outlets }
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

  pub(crate) fn into_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    (self.factory)(in_connections, out_connections)
  }
}
