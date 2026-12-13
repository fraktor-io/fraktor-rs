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

use alloc::boxed::Box;
use alloc::{string::String, vec, vec::Vec};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::supervision::CauseLink;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureKind;

#[derive(Debug, PartialEq, Eq)]
struct Thrown(u32);

fn thrown(value: u32) -> FailureCause {
  FailureCause::thrown(
    FailureKind::MessageHandling,
    Some(String::from("thrown")),
    Some(ErrorCause::from_payload(Box::new(Thrown(value)))),
  )
}

#[test]
fn a_decider_reads_the_value_the_actor_threw() {
  let cause = thrown(7);

  assert_eq!(cause.kind(), FailureKind::MessageHandling);
  assert_eq!(cause.message(), Some("thrown"));
  assert!(cause.is::<Thrown>());
  assert!(!cause.is::<String>());
  assert_eq!(cause.with_ref::<Thrown, _>(|value| value.0), Ok(Some(7)));
  assert_eq!(cause.with_ref::<String, _>(String::len), Ok(None));
  assert!(cause.cause().is_none() && cause.original_cause().is_none() && cause.actor_path().is_none());
}

#[test]
fn a_clone_shares_the_one_value() {
  let cause = thrown(1);
  let escalated = cause.clone();

  let nested = cause.with_ref::<Thrown, _>(|_| escalated.with_ref::<Thrown, _>(|value| value.0));

  assert!(nested.expect("the outer read takes the value").expect("the value is a Thrown").is_err());
  assert_eq!(escalated.with_ref::<Thrown, _>(|value| value.0), Ok(Some(1)));
}

// PostRestartException(actor, cause, originalCause) (Actor.scala:247-252).
#[test]
fn a_failed_restart_wraps_its_own_cause_and_the_original() {
  let path = ActorPath::from_string("pekko://test/user/child").expect("the test path is valid");
  let cause = FailureCause::from_chain(vec![
    CauseLink::wrapping(
      FailureKind::PostRestart,
      String::from("pekko://test/user/child: exception in postRestart(class Thrown)"),
      path.clone(),
      thrown(2),
    ),
    CauseLink::thrown(
      FailureKind::MessageHandling,
      Some(String::from("thrown")),
      Some(ErrorCause::from_payload(Box::new(Thrown(1)))),
    ),
  ]);

  assert_eq!(cause.kind(), FailureKind::PostRestart);
  assert!(!cause.is::<Thrown>());
  assert_eq!(cause.actor_path(), Some(&path));
  assert_eq!(cause.cause().and_then(|inner| inner.with_ref::<Thrown, _>(|value| value.0).ok().flatten()), Some(2));
  let original = cause.original_cause().expect("the failed restart wraps its original cause");
  assert_eq!(original.with_ref::<Thrown, _>(|value| value.0), Ok(Some(1)));
  assert!(original.original_cause().is_none());
}

// A chain of failed restarts grows by one cause per failure; walking it and
// dropping it use no stack per cause.
#[test]
fn a_deep_chain_is_walked_and_dropped_without_recursion() {
  const DEPTH: usize = 200_000;
  let path = ActorPath::from_string("pekko://test/user/child").expect("the test path is valid");
  let mut chain: Vec<CauseLink> =
    (0..DEPTH).map(|_| CauseLink::wrapping(FailureKind::PostRestart, String::new(), path.clone(), thrown(0))).collect();
  chain.push(CauseLink::thrown(FailureKind::MessageHandling, None, None));
  let cause = FailureCause::from_chain(chain);

  let mut links = 1;
  let mut current = cause.original_cause();
  while let Some(next) = current {
    links += 1;
    current = next.original_cause();
  }

  assert_eq!(links, DEPTH + 1);
  drop(cause);
}
