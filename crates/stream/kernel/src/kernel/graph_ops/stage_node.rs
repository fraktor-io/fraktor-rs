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

//! Ports of one stage of a [`GraphDsl`](super::GraphDsl).

use alloc::{vec, vec::Vec};

use fraktor_stream_kernel_domain::graph_ops::{MatOwnerCheck, PortSlot};

/// The wiring state of the ports of a stage, and the slots of its first inlet and first outlet in the
/// traversal of the builder.
#[derive(Clone)]
pub(crate) struct StageNode {
  inlets: Vec<PortSlot>,
  outlets: Vec<PortSlot>,
  first_in_slot: usize,
  first_out_slot: usize,
}

impl StageNode {
  pub(crate) fn new(inlets: usize, outlets: usize, first_in_slot: usize, first_out_slot: usize) -> Self {
    Self {
      inlets: vec![PortSlot::new(); inlets],
      outlets: vec![PortSlot::new(); outlets],
      first_in_slot,
      first_out_slot,
    }
  }

  /// The same stage embedded behind `in_slots` inlets and `out_slots` outlets, with its open ports
  /// hidden, or `None` when a slot overflows.
  pub(crate) fn embedded(&self, in_slots: usize, out_slots: usize) -> Option<Self> {
    let conceal =
      |slots: &[PortSlot]| slots.iter().map(|slot| PortSlot { wired: slot.wired, exposed: false }).collect();
    Some(Self {
      inlets: conceal(&self.inlets),
      outlets: conceal(&self.outlets),
      first_in_slot: MatOwnerCheck::reindex(self.first_in_slot, in_slots)?,
      first_out_slot: MatOwnerCheck::reindex(self.first_out_slot, out_slots)?,
    })
  }

  pub(crate) const fn in_slot(&self, port: usize) -> usize {
    self.first_in_slot + port
  }

  pub(crate) const fn out_slot(&self, port: usize) -> usize {
    self.first_out_slot + port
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
}
