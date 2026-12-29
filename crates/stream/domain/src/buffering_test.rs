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

use super::OverflowStrategyKind;

#[test]
fn an_actor_ref_source_refuses_only_the_backpressure_strategy() {
  let verdicts = [
    (OverflowStrategyKind::DropHead, true),
    (OverflowStrategyKind::DropTail, true),
    (OverflowStrategyKind::DropBuffer, true),
    (OverflowStrategyKind::Backpressure, false),
    (OverflowStrategyKind::Fail, true),
  ];
  for (strategy, accepted) in verdicts {
    assert_eq!(strategy.fits_actor_ref_source(), accepted, "{strategy:?}");
  }
}
