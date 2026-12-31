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

//! The bytes around the end of a message.

use super::{FrameStep, LengthPrefix};

#[test]
fn a_message_is_answered_once_all_of_it_came() {
  let prefix = Some(LengthPrefix::of_length(258));
  assert_eq!(FrameStep::after(2, prefix), FrameStep::WaitForMore);
  assert_eq!(FrameStep::after(259, prefix), FrameStep::WaitForMore);
  assert_eq!(FrameStep::after(260, prefix), FrameStep::Answer);
  assert_eq!(FrameStep::after(261, prefix), FrameStep::AnswerAndGoOn(260));
}

#[test]
fn a_prefix_that_is_not_complete_is_not_read() {
  assert_eq!(FrameStep::after(0, None), FrameStep::WaitForMore);
  assert_eq!(FrameStep::after(1, None), FrameStep::WaitForMore);
}

#[test]
fn an_empty_message_ends_with_its_prefix() {
  let prefix = Some(LengthPrefix::of_length(0));
  assert_eq!(FrameStep::after(2, prefix), FrameStep::Answer);
  assert_eq!(FrameStep::after(3, prefix), FrameStep::AnswerAndGoOn(2));
}
