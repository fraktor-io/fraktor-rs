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

use std::{env, sync::mpsc::channel};

use super::*;

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|factor| factor.parse().ok()).unwrap_or(1.0);
  duration.mul_f64(factor)
}

/// `TcpOutgoingConnection.scala:58,99-100`: the connect timeout runs while the name is resolved.
#[test]
fn a_stalled_lookup_ends_with_the_connect_timeout() {
  let (release, stalled) = channel::<()>();
  let lookup = move || {
    // Ends when the test does.
    stalled.recv().map(|()| Vec::new()).map_err(Error::other)
  };
  let deadline = Deadline::after(dilated(Duration::from_millis(20)));
  let error = deadline.wait_for(lookup).expect_err("the lookup is stalled");
  assert_eq!(error.kind(), ErrorKind::TimedOut);
  assert!(error.to_string().contains("connect timeout of"), "{error}");
  drop(release);
}

#[test]
fn a_lookup_in_time_gives_its_outcome() {
  let deadline = Deadline::after(dilated(Duration::from_secs(10)));
  let address = SocketAddr::from(([127, 0, 0, 1], 1));
  assert_eq!(deadline.wait_for(move || Ok(vec![address])).expect("addresses"), [address]);
  let failed = deadline.wait_for(|| Err(ErrorKind::NotFound.into())).expect_err("no such host");
  assert_eq!(failed.kind(), ErrorKind::NotFound);
}
