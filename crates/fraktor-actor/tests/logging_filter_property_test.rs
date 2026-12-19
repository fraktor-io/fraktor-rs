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

// Property-based test of the level decisions of the logging filter (#1160),
// against Pekko v2.0.0 `DefaultLoggingFilter`
// (actor/src/main/scala/org/apache/pekko/event/Logging.scala:1621-1630):
// `isXEnabled` is `logLevel() >= XLevel` whatever the log class and source,
// and `LoggingFilterWithMarker.wrap` answers the same with any marker.
//
// Each case draws a stream level (Off included), a log class, a source and a
// marker with or without properties, sets the level on a real system's
// stream, and asks all eight methods of the filter the system's
// `LoggingFilterSetup` built and of a `DefaultLoggingFilter` made from the
// stream. These are not ports of Pekko cases and are not counted in the
// ledger. The inputs come from a fixed-seed SplitMix64, so a failure repeats;
// every failure message names the seed and the case.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{
  logging::{
    filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
    ActorLogClass, LogLevel, LogMarker, Mdc, MdcValue,
  },
  setup::ActorSystemSetup,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

use crate::support::SplitMix64;

const SEEDS: [u64; 4] = [0x1160, 0x0f11_7e40, 0xfeed_face, 0x7777_0000_1111];
const CASES: usize = 200;

struct SomeActor;
struct OtherActor;

/// Pekko's level ids: Off is below every level.
fn id(level: LogLevel) -> i64 {
  match level {
    | LogLevel::Off => i64::MIN,
    | LogLevel::Error => 1,
    | LogLevel::Warning => 2,
    | LogLevel::Info => 3,
    | LogLevel::Debug => 4,
  }
}

const LEVELS: [LogLevel; 5] = [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];

fn pick<T: Copy>(rng: &mut SplitMix64, items: &[T]) -> T {
  items[usize::try_from(rng.below(items.len() as u64)).expect("an index")]
}

fn draw_marker(rng: &mut SplitMix64) -> LogMarker {
  match rng.below(3) {
    | 0 => LogMarker::security(),
    | 1 => LogMarker::new(pick(rng, &["audit", "", "m"])),
    | _ => {
      let mut properties = Mdc::new();
      properties.insert(String::from("p"), MdcValue::from(pick(rng, &[1_i32, -7])));
      LogMarker::with_properties("withProperties", properties)
    },
  }
}

/// The eight answers of `filter`, in the order error, warning, info, debug,
/// then the same with `marker`.
fn answers(filter: &dyn LoggingFilter, class: Option<ActorLogClass>, source: &str, marker: &LogMarker) -> [bool; 8] {
  [
    filter.is_error_enabled(class, source),
    filter.is_warning_enabled(class, source),
    filter.is_info_enabled(class, source),
    filter.is_debug_enabled(class, source),
    filter.is_error_enabled_with_marker(class, source, marker),
    filter.is_warning_enabled_with_marker(class, source, marker),
    filter.is_info_enabled_with_marker(class, source, marker),
    filter.is_debug_enabled_with_marker(class, source, marker),
  ]
}

/// Pekko's answers for a stream at `level`.
fn pekko_answers(level: LogLevel) -> [bool; 8] {
  let current = id(level);
  let plain = [1, 2, 3, 4].map(|asked| asked <= current);
  [plain[0], plain[1], plain[2], plain[3], plain[0], plain[1], plain[2], plain[3]]
}

#[test]
fn logging_filter_enables_a_level_exactly_when_pekko_does() {
  for seed in SEEDS {
    let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|stream| {
      let filter: Arc<dyn LoggingFilter> = Arc::new(DefaultLoggingFilter::new(stream));
      filter
    }));
    let mut spec = FraktorSpec::with_setup("LoggingFilterProperty", setup);
    let stream = spec.system().event_stream();
    let direct = DefaultLoggingFilter::new(&stream);
    let mut rng = SplitMix64::new(seed);
    for case in 0..CASES {
      let level = pick(&mut rng, &LEVELS);
      let class = match rng.below(3) {
        | 0 => None,
        | 1 => Some(ActorLogClass::of::<SomeActor>()),
        | _ => Some(ActorLogClass::of::<OtherActor>()),
      };
      let source = pick(&mut rng, &["", "pekko://sys/user/a", "src"]);
      let marker = draw_marker(&mut rng);
      stream.set_log_level(level);
      let expected = pekko_answers(level);
      let system_filter = stream.logging_filter();
      assert_eq!(
        answers(system_filter.as_ref(), class, source, &marker),
        expected,
        "seed {seed:#x} case {case}: the system's filter at {level:?} for {source:?} with {}",
        marker.name()
      );
      assert_eq!(
        answers(&direct, class, source, &marker),
        expected,
        "seed {seed:#x} case {case}: a DefaultLoggingFilter at {level:?} for {source:?} with {}",
        marker.name()
      );
    }
    spec.terminate();
  }
}
