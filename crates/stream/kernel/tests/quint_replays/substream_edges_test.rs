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

//! Edges of `GroupByStage` and `SplitStage` that `specs/substream_groupby_split.qnt` leaves out.

use fraktor_stream_kernel::kernel::substream::{SplitDecision, SplitStage, SubstreamEvent, TooManySubstreamsOpenError};

use crate::substream_probe::{Item, Stage, SubstreamProbe};

#[test]
fn group_by_skips_the_elements_of_a_closed_key() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let first = probe.push_open(Item::Key(1));
  probe.cancel(&first);
  probe.push(Item::Key(1));
  assert!(first.is_closed() && probe.take_handle().is_none() && probe.observe().parent_in_pulled);
  let second = probe.push_open(Item::Key(2));
  probe.push(Item::Key(3));
  let error = probe.failure().expect("beyond the budget");
  assert_eq!(error.downcast_ref::<TooManySubstreamsOpenError>().expect("too many substreams").max_substreams(), 2);
  assert!(second.is_closed());
}

#[test]
fn split_when_puts_the_splitting_element_into_the_next_substream() {
  assert_eq!(SplitStage::when(|_: &Item| Ok(true)).decision(), SplitDecision::SplitBefore);
  let mut probe = SubstreamProbe::new(Stage::SplitWhen);
  let first = probe.push_open(Item::Key(1));
  probe.pull(&first);
  probe.pull(&first);
  let second = probe.push_open(Item::Split);
  probe.pull(&second);
  assert!(matches!(first.poll_event(), Some(SubstreamEvent::Element(Item::Key(1)))));
  assert!(matches!(first.poll_event(), Some(SubstreamEvent::Complete)));
  assert!(matches!(second.poll_event(), Some(SubstreamEvent::Element(Item::Split))));
  probe.finish();
  assert!(second.is_closed());
}

#[test]
fn split_after_ends_a_substream_whose_first_element_splits() {
  let mut probe = SubstreamProbe::new(Stage::SplitAfter);
  let first = probe.push_open(Item::Split);
  probe.pull_out();
  probe.pull(&first);
  assert!(first.is_closed() && probe.observe().parent_in_pulled);
  assert!(!probe.push_open(Item::Key(7)).is_closed());
}

#[test]
fn split_after_completes_with_its_last_substream_once_downstream_cancelled() {
  let mut probe = SubstreamProbe::new(Stage::SplitAfter);
  let first = probe.push_open(Item::Split);
  probe.cancel_out();
  probe.pull(&first);
  assert!(first.is_closed() && probe.observe().stage_completed);
}

#[test]
fn group_by_skips_a_new_key_once_downstream_cancelled() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let first = probe.push_open(Item::Key(1));
  probe.pull(&first);
  probe.cancel_out();
  probe.pull(&first);
  probe.push(Item::Key(2));
  assert!(probe.observe().parent_in_pulled);
  probe.complete_in();
  assert!(first.is_closed() && probe.observe().stage_completed);
}
