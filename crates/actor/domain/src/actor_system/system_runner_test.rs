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

use crate::actor_system::SystemRunner;

#[test]
fn an_attached_driver_runs_the_system_whatever_its_dispatchers_are() {
  for (pooled, off_thread) in [(false, false), (false, true), (true, false), (true, true)] {
    assert!(SystemRunner::classify(true, pooled, off_thread) == SystemRunner::Host, "{pooled} {off_thread}");
  }
}

#[test]
fn without_a_driver_only_a_pool_of_other_threads_runs_the_system() {
  assert!(SystemRunner::classify(false, true, true) == SystemRunner::Pool);
  for (pooled, off_thread) in [(false, false), (false, true), (true, false)] {
    assert!(SystemRunner::classify(false, pooled, off_thread) == SystemRunner::Caller, "{pooled} {off_thread}");
  }
}
