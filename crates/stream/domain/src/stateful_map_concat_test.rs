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

use super::{StatefulMapConcatRecovery, StatefulMapConcatStep};
use crate::supervision::SupervisionDirective;

#[test]
fn a_demand_is_served_from_the_iterator_first() {
  assert_eq!(StatefulMapConcatStep::on_demand(true, false), StatefulMapConcatStep::Push);
  assert_eq!(StatefulMapConcatStep::on_demand(true, true), StatefulMapConcatStep::Push);
  assert_eq!(StatefulMapConcatStep::on_demand(false, false), StatefulMapConcatStep::Pull);
  assert_eq!(StatefulMapConcatStep::on_demand(false, true), StatefulMapConcatStep::Finish);
}

#[test]
fn the_last_elements_follow_an_empty_iterator_behind_the_end() {
  assert_eq!(StatefulMapConcatStep::after_push(false, true), StatefulMapConcatStep::Finish);
  assert_eq!(StatefulMapConcatStep::after_push(true, true), StatefulMapConcatStep::Wait);
  assert_eq!(StatefulMapConcatStep::after_push(false, false), StatefulMapConcatStep::Wait);
  assert_eq!(StatefulMapConcatStep::on_upstream_finish(false), StatefulMapConcatStep::Finish);
  assert_eq!(StatefulMapConcatStep::on_upstream_finish(true), StatefulMapConcatStep::Wait);
}

#[test]
fn a_failure_behind_the_end_finishes_unless_the_decider_stops() {
  for ended in [false, true] {
    assert_eq!(StatefulMapConcatRecovery::resolve(SupervisionDirective::Stop, ended), StatefulMapConcatRecovery::Fail);
  }
  for directive in [SupervisionDirective::Resume, SupervisionDirective::Restart] {
    assert_eq!(StatefulMapConcatRecovery::resolve(directive, true), StatefulMapConcatRecovery::Finish);
  }
  assert_eq!(
    StatefulMapConcatRecovery::resolve(SupervisionDirective::Resume, false),
    StatefulMapConcatRecovery::Resume
  );
  assert_eq!(
    StatefulMapConcatRecovery::resolve(SupervisionDirective::Restart, false),
    StatefulMapConcatRecovery::Restart
  );
}
