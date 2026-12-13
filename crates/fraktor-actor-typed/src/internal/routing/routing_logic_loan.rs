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

//! The routing logic of a pool, out of its lock while the pool routes.

use alloc::boxed::Box;

use spin::Mutex;

use crate::internal::routing::RoutingLogic;

/// Holds the routing logic of a pool taken out of its lock, and puts it back
/// when dropped, also when the routing panics.
///
/// A consistent hashing logic calls the hash key mapping of the user, so the
/// pool routes without its lock held. A supervisor that resumes the pool after
/// such a call panicked finds the logic back, as Pekko's `PoolRouterImpl`
/// keeps its fields when `onMessage` throws.
pub(crate) struct RoutingLogicLoan<'a, T> {
  slot: &'a Mutex<Option<Box<dyn RoutingLogic<T>>>>,
  logic: Option<Box<dyn RoutingLogic<T>>>,
}

impl<'a, T> RoutingLogicLoan<'a, T> {
  /// Takes the logic out of `slot`.
  ///
  /// # Panics
  ///
  /// Panics when the logic is already out, which an actor that handles one
  /// input at a time never does.
  pub(crate) fn take(slot: &'a Mutex<Option<Box<dyn RoutingLogic<T>>>>) -> Self {
    let logic = slot.lock().take();
    assert!(logic.is_some(), "a pool router handles one input at a time");
    Self { slot, logic }
  }

  /// Returns the logic.
  pub(crate) fn logic(&mut self) -> &mut dyn RoutingLogic<T> {
    self.logic.as_deref_mut().expect("the loan holds the logic until it is dropped")
  }
}

impl<T> Drop for RoutingLogicLoan<'_, T> {
  fn drop(&mut self) {
    if let Some(logic) = self.logic.take() {
      let previous = self.slot.lock().replace(logic);
      drop(previous);
    }
  }
}
