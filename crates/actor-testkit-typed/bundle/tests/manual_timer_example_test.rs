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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/src/test/java/jdocs/org/apache/pekko/actor/testkit/typed/javadsl/ManualTimerExampleTest.java`.
//!
//! Its only case is ported here.

use std::time::Duration;

use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

#[derive(Clone, Debug)]
struct Tick;

#[derive(Debug)]
struct Tock;

// ManualTimerExampleTest.java L45-67: testScheduleNonRepeatedTicks
#[test]
fn test_schedule_non_repeated_ticks() {
  let mut kit = ActorTestKit::with_setup("ManualTimerExampleTest", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let probe = kit.create_test_probe::<Tock>();
  let probe_ref = probe.actor_ref().clone();
  let behavior = Behaviors::with_timers(move |timer| {
    timer.start_single_timer("tick", Tick, Duration::from_millis(10)).expect("the scheduler takes the timer");
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |_: Tick| {
      probe_ref.tell(Tock);
      Behaviors::same()
    })
  });

  kit.spawn(behavior);

  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);

  manual_time.time_passes(Duration::from_millis(2));
  probe.receive_message();

  manual_time.expect_no_message_for(Duration::from_secs(10), &probe);

  kit.shutdown_test_kit();
}
