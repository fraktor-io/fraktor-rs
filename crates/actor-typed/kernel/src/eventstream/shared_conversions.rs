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

//! The conversions that the subscriptions of a typed event stream share.

use alloc::sync::Arc;
use core::mem;

use spin::Mutex;

use crate::eventstream::EventConversions;

/// The [`EventConversions`] of one stream. A publication reads them on its own
/// thread, while the actor of the stream may be declaring a link.
///
/// A declaration only adds: [`EventConversions::declare`] never changes a route
/// that is there. So a subscriber that was picked for an event finds the
/// conversion of its subscription, whatever is declared before its turn.
///
/// The lock guards one pointer. No code of the user runs and nothing is dropped
/// under it.
#[derive(Clone, Default)]
pub(crate) struct SharedConversions {
  current: Arc<Mutex<Arc<EventConversions>>>,
}

impl SharedConversions {
  /// Returns the conversions declared so far.
  pub(crate) fn current(&self) -> Arc<EventConversions> {
    Arc::clone(&self.current.lock())
  }

  /// Adds what `declare` declares. Only the actor of the stream calls this, so
  /// no other change is lost in between.
  pub(crate) fn extend(&self, declare: impl FnOnce(&mut EventConversions)) {
    let mut conversions = EventConversions::clone(&self.current());
    declare(&mut conversions);
    let replaced = mem::replace(&mut *self.current.lock(), Arc::new(conversions));
    drop(replaced);
  }
}
