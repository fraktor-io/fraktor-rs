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

//! Where the rules of the dead letters publish.

use core::any::Any;

use crate::kernel::{
  event::EventStreamBusWeak,
  executor::SharedTables,
  message::Message,
  sync::{Arc, Weak},
};

/// The subscribers of the dead letters of one system, and the system itself.
///
/// A publication that waits needs both. They sit behind one handle, so that a refused message
/// costs one clone for them (#985).
pub(super) struct LetterStream {
  bus: spin::Once<EventStreamBusWeak>,
  owner: Arc<spin::Once<Weak<SharedTables>>>,
}

impl LetterStream {
  /// `owner` leads to the system, once it exists.
  pub(super) const fn new(owner: Arc<spin::Once<Weak<SharedTables>>>) -> Self {
    Self { bus: spin::Once::new(), owner }
  }

  /// Records the subscription table. A later call keeps the first one.
  pub(super) fn set_bus(&self, bus: EventStreamBusWeak) {
    self.bus.call_once(|| bus);
  }

  /// Returns whether the system has built its event stream.
  pub(super) fn has_bus(&self) -> bool {
    self.bus.is_completed()
  }

  /// Hands `event`, which was made from an `E`, to the subscribers of its class.
  pub(super) fn deliver<E: Any>(&self, event: &Message) {
    if let Some(bus) = self.bus.get() {
      bus.deliver::<E>(event);
    }
  }

  /// Names the context of the caller as the reports of the system do, while it is there.
  pub(super) fn context(&self) -> Option<usize> {
    self.system_tables()?.effective_context_id()
  }

  /// Returns the system, while it is there.
  pub(super) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    self.owner.get()?.upgrade()
  }
}
