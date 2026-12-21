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

use super::EventFilterSource;

#[test]
fn registry_source_and_dead_letter_ownership_follow_spec_stream() {
  assert_eq!(EventFilterSource::for_registry(None), EventFilterSource::Sink);
  assert_eq!(EventFilterSource::for_registry(Some(42)), EventFilterSource::EventStream(42));
  assert!(EventFilterSource::handles_routed_dead_letters(None));
  assert!(!EventFilterSource::handles_routed_dead_letters(Some(42)));
  assert!(!EventFilterSource::owns_stream_dead_letter_output(None, 42));
  assert!(EventFilterSource::owns_stream_dead_letter_output(Some(42), 42));
  assert!(!EventFilterSource::owns_stream_dead_letter_output(Some(42), 7));
}

#[test]
fn accepts_and_counts_match_sink_and_stream_rules() {
  let sink = EventFilterSource::Sink;
  let stream_a = EventFilterSource::EventStream(1);
  let stream_b = EventFilterSource::EventStream(2);

  assert!(sink.accepts_filter(sink));
  assert!(sink.accepts_filter(stream_a));
  assert!(sink.counts_for(sink));
  assert!(!sink.counts_for(stream_a));

  assert!(!stream_a.accepts_filter(sink));
  assert!(stream_a.accepts_filter(stream_a));
  assert!(!stream_a.accepts_filter(stream_b));

  assert!(!stream_a.counts_for(sink));
  assert!(stream_a.counts_for(stream_a));
  assert!(!stream_a.counts_for(stream_b));
}
