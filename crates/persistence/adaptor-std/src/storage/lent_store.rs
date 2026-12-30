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

//! The open store of a plugin actor, from its first start to its end.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

#[cfg(test)]
#[path = "lent_store_test.rs"]
mod tests;

/// Gives one open store to each incarnation of a plugin actor in turn.
///
/// The recipe of the actor holds this, and the cell keeps the recipe until after the parent and the watchers
/// know that the actor has stopped. So only the incarnations own the store: the last one closes it in its
/// `post_stop`, as `LeveldbStore.scala:216-219` does. A restart makes the next incarnation before the one
/// before is dropped, so the store stays open in between.
pub(super) struct LentStore<T> {
  first: Mutex<Option<Arc<T>>>,
  lent: Weak<T>,
}

impl<T> LentStore<T> {
  pub(super) fn new(store: Arc<T>) -> Self {
    let lent = Arc::downgrade(&store);
    Self { first: Mutex::new(Some(store)), lent }
  }

  /// Returns the store for the next incarnation.
  ///
  /// # Errors
  ///
  /// Fails when the last incarnation has closed the store.
  pub(super) fn lend(&self) -> Result<Arc<T>, ExtensionError> {
    let first = self.first.lock().unwrap_or_else(PoisonError::into_inner).take();
    first
      .or_else(|| self.lent.upgrade())
      .ok_or_else(|| ExtensionError::new("PluginShutdown", "the plugin has closed its store"))
  }
}
