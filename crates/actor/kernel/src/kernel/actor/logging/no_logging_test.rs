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

use core::fmt::{Debug, Display, Formatter, Result};
use core::sync::atomic::{AtomicUsize, Ordering};

use super::NoLogging;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::sync::Arc;

struct CountingArg<'a>(&'a AtomicUsize);

impl Debug for CountingArg<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("counting")
  }
}

impl Display for CountingArg<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("counting")
  }
}

struct CountingCause(Arc<AtomicUsize>);

impl Debug for CountingCause {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("cause")
  }
}

impl Display for CountingCause {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("cause")
  }
}

#[test]
fn instance_disables_all_log_levels_and_has_empty_mdc() {
  let logger = NoLogging::instance();

  assert_eq!(logger, NoLogging);
  assert!(!logger.is_error_enabled());
  assert!(!logger.is_warning_enabled());
  assert!(!logger.is_info_enabled());
  assert!(!logger.is_debug_enabled());
  for level in [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug] {
    assert!(!logger.is_enabled(level));
  }
  assert!(logger.mdc().is_empty());
}

#[test]
fn logging_calls_do_not_format_arguments_or_causes() {
  let logger = NoLogging::instance();
  let formatted = Arc::new(AtomicUsize::new(0));
  let arg = CountingArg(formatted.as_ref());
  let cause = Arc::new(CountingCause(Arc::clone(&formatted)));

  for level in [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug] {
    logger.log(level, "value={}", &[&arg]);
  }
  logger.error(Arc::clone(&cause), "err={}", &[&arg]);
  logger.warning("warn={}", &[&arg]);
  logger.warning_with_cause(cause, "warn-cause={}", &[&arg]);
  logger.info("info={}", &[&arg]);
  logger.debug("debug={}", &[&arg]);

  assert_eq!(formatted.load(Ordering::SeqCst), 0);
}
