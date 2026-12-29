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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TerminatedSpec.scala.

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::behavior::{ChildFailed, Signal};
use fraktor_testkit_typed::behavior_test_kit::TestInbox;

// Child Failed must "should be pattern matchable".
#[test]
fn child_failed_must_be_pattern_matchable() {
  let probe = TestInbox::<String>::new();
  let ex = FailureCause::from(ActorError::custom("oh dear"));
  let child_failed = Signal::ChildFailed(ChildFailed::new(probe.actor_ref(), ex.clone()));

  let terminated = match child_failed.terminated() {
    | Some(terminated) => terminated.actor_ref().clone(),
    | None => panic!("Unexpected: {child_failed:?}"),
  };
  assert_eq!(terminated, *probe.actor_ref());

  let (actor_ref, cause) = match &child_failed {
    | Signal::ChildFailed(failed) => (failed.actor_ref().clone(), failed.cause().clone()),
    | unexpected => panic!("Unexpected: {unexpected:?}"),
  };
  assert_eq!(actor_ref, *probe.actor_ref());
  assert_eq!(cause, ex);
}
