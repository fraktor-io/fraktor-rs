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

//! The bound of the draws for one question.

use super::IdDraws;

#[test]
fn one_question_has_as_many_draws_as_there_are_ids() {
  let mut draws = IdDraws::for_one_question();
  let mut taken = 0;
  while let Some(rest) = draws.take() {
    draws = rest;
    taken += 1;
  }
  assert_eq!(taken, 65_536);
  assert_eq!(draws.take(), None);
}
