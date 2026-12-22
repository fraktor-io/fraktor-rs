// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/java/org/apache/pekko/japi/JavaAPITestBase.java
//
// The original suite has two cases:
//   1. `mustBeAbleToGetNoLogging` (L27-31): ported here.
//   2. `mustBeAbleToUseCurrentSystem` (L33-44): JVM-specific
//      `JavaSerializer.currentSystem` test; intentionally left unported in
//      #1777 and tracked in `ledger/nodes.yaml`.

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, NoLogging};

#[test]
fn must_be_able_to_get_no_logging() {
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
