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

//! Unit tests for [`ScatterGatherFirstCompletedRoutingLogic`](super::ScatterGatherFirstCompletedRoutingLogic).

use core::time::Duration;

use super::ScatterGatherFirstCompletedRoutingLogic;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{Routee, RoutingLogic};

#[test]
fn the_routee_it_selects_is_a_routee_and_not_a_reference() {
  let logic = ScatterGatherFirstCompletedRoutingLogic::new(Duration::from_secs(1));

  let selected = logic.select(&Message::new("question"), &[Routee::NoRoutee]);

  // Pekko's `ScatterGatherFirstCompletedRoutees` extends `Routee` and is no
  // `ActorRef` (`routing/ScatterGatherFirstCompleted.scala:54-57`), so nothing
  // can address it, start a selection from it, or watch it. A
  // `Routee::Custom` holds no `ActorRef` to take out.
  assert!(matches!(selected, SelectedRoutee::Owned(Routee::Custom(_))), "the selected routee is {selected:?}");
}
