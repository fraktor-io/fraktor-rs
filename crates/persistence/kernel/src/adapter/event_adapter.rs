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

//! Read and write event transformation pipeline (`EventAdapter.scala`).

use alloc::{string::String, vec, vec::Vec};

/// Transforms domain events to and from journal representations.
///
/// Mirrors Apache Pekko's `EventAdapter` (`ReadEventAdapter` + `WriteEventAdapter`):
/// writes produce an adapted event, query tags, and an optional manifest; reads expand
/// one persisted event into zero, one, or multiple domain events.
pub trait EventAdapter<E>: Send + Sync + 'static {
  /// Returns the manifest string recorded alongside `event` in the journal.
  fn manifest(&self, _event: &E) -> String {
    String::new()
  }

  /// Adapts a domain event before writing, returning `(adapted_event, tags)`.
  fn adapt_to_journal(&self, event: E) -> (E, Vec<String>) {
    (event, Vec::new())
  }

  /// Adapts a journal event back into zero, one, or multiple domain events on replay.
  fn adapt_from_journal(&self, event: E, _manifest: &str) -> Vec<E> {
    vec![event]
  }
}
