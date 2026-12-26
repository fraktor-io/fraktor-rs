// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A list that clones share.

use alloc::{sync::Arc, vec::Vec};
use core::iter::from_fn;

/// A list that ends with the latest entry. Adding one to a clone costs the same for any number of
/// entries, and every command clones the state of a controller.
pub(super) struct SharedList<E> {
  latest: Option<Arc<Node<E>>>,
}

struct Node<E> {
  entry: E,
  previous: Option<Arc<Node<E>>>,
}

impl<E> SharedList<E> {
  pub(super) const fn new() -> Self {
    Self { latest: None }
  }

  pub(super) const fn is_empty(&self) -> bool {
    self.latest.is_none()
  }

  pub(super) fn push(&mut self, entry: E) {
    self.latest = Some(Arc::new(Node { entry, previous: self.latest.take() }));
  }

  pub(super) fn oldest(&self) -> Option<&E> {
    self.newest_first().last()
  }

  pub(super) fn oldest_first(&self) -> Vec<&E> {
    let mut entries: Vec<&E> = self.newest_first().collect();
    entries.reverse();
    entries
  }

  fn newest_first(&self) -> impl Iterator<Item = &E> {
    let mut next = self.latest.as_deref();
    from_fn(move || {
      let node = next?;
      next = node.previous.as_deref();
      Some(&node.entry)
    })
  }
}

impl<E> Clone for SharedList<E> {
  fn clone(&self) -> Self {
    Self { latest: self.latest.clone() }
  }
}

impl<E> Drop for Node<E> {
  /// Frees the earlier entries one after another. A nested drop would use stack for each entry.
  fn drop(&mut self) {
    let mut next = self.previous.take();
    while let Some(node) = next {
      next = Arc::into_inner(node).and_then(|mut node| node.previous.take());
    }
  }
}
