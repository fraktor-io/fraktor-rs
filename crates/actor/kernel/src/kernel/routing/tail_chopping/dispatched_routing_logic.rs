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

//! Tail-chopping logic of a router that names its own dispatcher.

use alloc::boxed::Box;

use super::{TailChoppingRoutees, TailChoppingRoutingLogic};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{CustomRoutee, Routee, RoutingLogic};
use crate::kernel::sync::Arc;

/// Asks the routees of `logic` and runs its deadlines on `context`.
///
/// `TailChoppingPool.createRouter` and `TailChoppingGroup.createRouter` give
/// the logic `system.dispatchers.lookup(routerDispatcher)` as its execution
/// context (`TailChopping.scala:202-204, 296-298`).
pub(crate) struct DispatchedTailChoppingRoutingLogic {
  logic: TailChoppingRoutingLogic,
  context: Arc<dyn TaskExecutor>,
}

impl DispatchedTailChoppingRoutingLogic {
  pub(crate) fn new(logic: TailChoppingRoutingLogic, context: Arc<dyn TaskExecutor>) -> Self {
    Self { logic, context }
  }
}

impl RoutingLogic for DispatchedTailChoppingRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      return SelectedRoutee::None;
    }
    let (within, interval) = (self.logic.within(), self.logic.interval());
    let routees = TailChoppingRoutees::new(routees, within, interval, Some(Arc::clone(&self.context)));
    SelectedRoutee::Owned(Routee::Custom(Arc::from(Box::new(routees) as Box<dyn CustomRoutee>)))
  }
}
