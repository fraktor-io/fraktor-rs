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

//! The filter a log publisher asks before it publishes an event.

use crate::kernel::actor::logging::actor_log_class::ActorLogClass;
use crate::kernel::actor::logging::log_marker::LogMarker;

/// Decides, for the source of a log event, which levels are published.
///
/// Mirrors `org.apache.pekko.event.LoggingFilter` together with
/// `LoggingFilterWithMarker`. A publisher asks it before it builds an event,
/// so an event of a level the filter turns down is never made. Pekko passes
/// the class of the source; a publisher here passes the type of the actor it
/// is bound to, or `None` for a publisher built from an event stream, and the
/// text of the source.
///
/// Pekko's `LoggingFilterWithMarker` adds the same four questions with a
/// marker, answered by default without it; Rust has no overloads, so they are
/// the `*_with_marker` methods here, with the same default.
pub trait LoggingFilter: Send + Sync {
  /// Whether an error from `log_source` is published.
  fn is_error_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool;

  /// Whether a warning from `log_source` is published.
  fn is_warning_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool;

  /// Whether an informational event from `log_source` is published.
  fn is_info_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool;

  /// Whether a debug event from `log_source` is published.
  fn is_debug_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool;

  /// Whether an error with `marker` is published. Mirrors
  /// `LoggingFilterWithMarker.isErrorEnabled(logClass, logSource, marker)`.
  fn is_error_enabled_with_marker(
    &self,
    log_class: Option<ActorLogClass>,
    log_source: &str,
    _marker: &LogMarker,
  ) -> bool {
    self.is_error_enabled(log_class, log_source)
  }

  /// Whether a warning with `marker` is published.
  fn is_warning_enabled_with_marker(
    &self,
    log_class: Option<ActorLogClass>,
    log_source: &str,
    _marker: &LogMarker,
  ) -> bool {
    self.is_warning_enabled(log_class, log_source)
  }

  /// Whether an informational event with `marker` is published.
  fn is_info_enabled_with_marker(
    &self,
    log_class: Option<ActorLogClass>,
    log_source: &str,
    _marker: &LogMarker,
  ) -> bool {
    self.is_info_enabled(log_class, log_source)
  }

  /// Whether a debug event with `marker` is published.
  fn is_debug_enabled_with_marker(
    &self,
    log_class: Option<ActorLogClass>,
    log_source: &str,
    _marker: &LogMarker,
  ) -> bool {
    self.is_debug_enabled(log_class, log_source)
  }
}
