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

//! Unit tests for [`TcpSettings`](super::TcpSettings).

use alloc::string::ToString;
use core::num::NonZeroU32;

use super::TcpSettings;

/// `Tcp.scala:636`.
#[test]
fn the_selectors_share_the_channels() {
  let shared = |channels, selectors| {
    let settings = TcpSettings::new().with_max_channels(NonZeroU32::new(channels));
    let selectors = NonZeroU32::new(selectors).expect("a test has a selector");
    settings.with_nr_of_selectors(selectors).max_channels_per_selector().map(NonZeroU32::get)
  };
  assert_eq!([shared(4, 1), shared(7, 2), shared(1, 3), shared(0, 2)], [Some(4), Some(3), Some(1), None]);
}

/// `Tcp.scala:646-651`: 0 is a size, and 2 GiB is none.
#[test]
fn a_size_is_below_two_gibibytes() {
  let most = u32::try_from(i32::MAX).expect("it is positive");
  for bytes in [0, most - 1] {
    assert_eq!(TcpSettings::new().with_direct_buffer_size(bytes).map(|set| set.direct_buffer_size), Ok(bytes));
    let limited = TcpSettings::new().with_max_received_message_size(Some(bytes));
    assert_eq!(limited.map(|set| set.max_received_message_size), Ok(bytes));
  }
  for bytes in [most, u32::MAX] {
    let error = TcpSettings::new().with_direct_buffer_size(bytes).expect_err("the size is too large");
    assert_eq!((error.key(), error.to_string().as_str()), ("direct-buffer-size", "direct-buffer-size must be < 2 GiB"));
    let error = TcpSettings::new().with_max_received_message_size(Some(bytes)).expect_err("the size is too large");
    assert_eq!(error.key(), "max-received-message-size");
  }
  let unlimited = TcpSettings::new().with_max_received_message_size(None).expect("it is a setting");
  assert_eq!(unlimited, TcpSettings::new());
}
