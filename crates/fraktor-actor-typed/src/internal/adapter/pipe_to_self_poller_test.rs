// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::string::String;
use core::cell::Cell;

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

use super::{PipeToSelfPoller, IN_PROGRESS_RETRIES};

fn in_progress() -> ExtensionError {
  ExtensionError::new("ExtensionInProgress", String::from("extension is being created"))
}

#[test]
fn a_request_answered_in_progress_every_time_gives_up_after_the_last_retry() {
  let requests = Cell::new(0_u32);
  let got: Option<()> = PipeToSelfPoller::retried_while_in_progress(|| {
    requests.set(requests.get() + 1);
    Err(in_progress())
  });
  assert!(got.is_none(), "the retries did not give up");
  assert_eq!(requests.get(), IN_PROGRESS_RETRIES);
}

#[test]
fn a_request_answered_once_the_creation_ends_gets_the_extension() {
  let requests = Cell::new(0_u32);
  let got = PipeToSelfPoller::retried_while_in_progress(|| {
    requests.set(requests.get() + 1);
    if requests.get() < 3 {
      Err(in_progress())
    } else {
      Ok(7)
    }
  });
  assert_eq!((got, requests.get()), (Some(7), 3));
}

#[test]
fn a_request_that_fails_otherwise_is_not_retried() {
  let requests = Cell::new(0_u32);
  let got: Option<()> = PipeToSelfPoller::retried_while_in_progress(|| {
    requests.set(requests.get() + 1);
    Err(ExtensionError::new("ExtensionCreationTimedOut", String::from("took too long")))
  });
  assert_eq!((got, requests.get()), (None, 1));
}
