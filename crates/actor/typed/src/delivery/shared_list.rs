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

#[cfg(test)]
#[path = "shared_list_test.rs"]
mod tests;

/// A list that ends with the latest entry. Adding one to a clone and looking at the oldest one cost
/// the same for any number of entries. Every command clones the state of a controller, and every
/// request looks at the oldest unconfirmed message.
pub(super) struct SharedList<E> {
  ends: Option<Ends<E>>,
}

/// Both ends of a list that has entries. They are the same node when it has one.
struct Ends<E> {
  latest: Arc<Node<E>>,
  oldest: Arc<Node<E>>,
}

struct Node<E> {
  entry: E,
  previous: Option<Arc<Node<E>>>,
}

impl<E> SharedList<E> {
  pub(super) const fn new() -> Self {
    Self { ends: None }
  }

  pub(super) const fn is_empty(&self) -> bool {
    self.ends.is_none()
  }

  pub(super) fn push(&mut self, entry: E) {
    let (previous, oldest) = self.ends.take().map(|ends| (ends.latest, ends.oldest)).unzip();
    let latest = Arc::new(Node { entry, previous });
    let oldest = oldest.unwrap_or_else(|| Arc::clone(&latest));
    self.ends = Some(Ends { latest, oldest });
  }

  pub(super) fn oldest(&self) -> Option<&E> {
    self.ends.as_ref().map(|ends| &ends.oldest.entry)
  }

  pub(super) fn oldest_first(&self) -> Vec<&E> {
    let mut entries: Vec<&E> = self.newest_first().collect();
    entries.reverse();
    entries
  }

  fn newest_first(&self) -> impl Iterator<Item = &E> {
    let mut next = self.ends.as_ref().map(|ends| &*ends.latest);
    from_fn(move || {
      let node = next?;
      next = node.previous.as_deref();
      Some(&node.entry)
    })
  }
}

impl<E: Clone> SharedList<E> {
  /// Removes the entries that `keep` refuses. Clones keep theirs.
  pub(super) fn retain(&mut self, keep: impl Fn(&E) -> bool) {
    let mut kept = Self::new();
    for entry in self.oldest_first() {
      if keep(entry) {
        kept.push(entry.clone());
      }
    }
    *self = kept;
  }
}

impl<E> Clone for SharedList<E> {
  fn clone(&self) -> Self {
    let ends = self.ends.as_ref();
    Self { ends: ends.map(|ends| Ends { latest: Arc::clone(&ends.latest), oldest: Arc::clone(&ends.oldest) }) }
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
