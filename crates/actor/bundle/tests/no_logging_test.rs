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

use core::fmt::{Debug, Display, Formatter, Result};
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::logging::{Debug as DebugEvent, Error, Info, LogLevel, NoLogging, Warning};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

struct PanicDisplay;

impl Debug for PanicDisplay {
  fn fmt(&self, _f: &mut Formatter<'_>) -> Result {
    panic!("NoLogging must not format Debug")
  }
}

impl Display for PanicDisplay {
  fn fmt(&self, _f: &mut Formatter<'_>) -> Result {
    panic!("NoLogging must not format Display")
  }
}

#[test]
fn no_logging_emits_nothing_even_when_event_stream_subscribes_all_levels() {
  let mut spec = FraktorSpec::new("NoLoggingEmitsNothing");
  let stream = spec.system().event_stream();
  stream.set_log_level(LogLevel::Debug);

  let mut probe = TestProbe::new(spec.system_mut());
  let seen = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("no-logging-listener", move |_sender, _message| {
    counter.fetch_add(1, Ordering::SeqCst);
  });

  for class in
    [EventClass::of::<Error>(), EventClass::of::<Warning>(), EventClass::of::<Info>(), EventClass::of::<DebugEvent>()]
  {
    assert!(stream.subscribe(Some(probe.ref_handle()), class));
    assert!(stream.subscribe(Some(listener.clone()), class));
  }

  let logger = NoLogging::instance();
  let cause = Arc::new(PanicDisplay);
  for level in [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug] {
    logger.log(level, "ignored {}", &[PanicDisplay]);
  }
  logger.error(Arc::clone(&cause), "ignored error {}", &[PanicDisplay]);
  logger.warning("ignored warning {}", &[PanicDisplay]);
  logger.warning_with_cause(cause, "ignored warning cause {}", &[PanicDisplay]);
  logger.info("ignored info {}", &[PanicDisplay]);
  logger.debug("ignored debug {}", &[PanicDisplay]);

  probe.expect_no_message(spec.test_kit_settings().dilated(Duration::from_millis(50)));
  assert_eq!(seen.load(Ordering::SeqCst), 0);
  spec.terminate();
}
