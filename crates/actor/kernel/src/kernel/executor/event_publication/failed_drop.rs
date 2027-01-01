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

//! What the system publishes when a value that nobody has taken panics in its `Drop`.

use alloc::string::String;

use fraktor_actor_port::PanicPayload;

use super::super::executor_value::SharedTables;
use crate::kernel::{
  actor::{
    actor_system::configuration::{system_log_source, SYSTEM_LOG_CLASS},
    logging::Error,
    supervision::ErrorCause,
  },
  execution_host::{catch_unwind, describe_panic_payload, ignore_unwind},
  sync::Arc,
};

/// The text of a value that panicked as it was dropped.
const FAILED_DROP: &str = "swallowing the panic of a value that was dropped because nobody has taken it";

impl SharedTables {
  /// Drops `value`, which nobody has taken, and keeps a panic of its `Drop` from the caller.
  ///
  /// The `system` that is there logs the panic once. Where none is left, nobody can log it, and it
  /// stays inside without a word, as the drop of a message for a stopped actor does then. Nothing that
  /// a subscriber or a sink raises about that line reaches the caller either: in Pekko there is no line.
  pub(crate) fn drop_untaken<T>(value: T, system: impl FnOnce() -> Option<Arc<Self>>) {
    if let Err(payload) = catch_unwind(|| drop(value)) {
      ignore_unwind(|| match system() {
        | Some(system) => system.report_failed_drop(payload),
        | None => drop(payload),
      });
    }
  }

  /// Logs the `payload` of a value that panicked as it was dropped.
  ///
  /// It goes the way of a dispatch failure. So when whoever reads the line makes another value panic in
  /// its drop, that one goes to the standard output, and the reports never call each other without end.
  #[cold]
  fn report_failed_drop(&self, payload: PanicPayload) {
    let mut described = None;
    ignore_unwind(|| described = self.failure_descriptions.describe(payload.as_ref()));
    let (cause_type, cause_message) =
      described.map_or_else(|| describe_panic_payload(payload.as_ref()), |(name, text)| (name, Some(text)));
    let source = system_log_source(self.root.root().address().system());
    let error = Error::with_cause_and_message(
      String::from(cause_type),
      cause_message,
      source,
      SYSTEM_LOG_CLASS,
      Some(FAILED_DROP),
    );
    self.report_dispatch_failure(error.with_captured_cause(ErrorCause::from_payload(payload)));
  }
}
