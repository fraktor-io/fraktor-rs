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

use super::SettingRetention::{self, Kept, Replaced};
use crate::actor::MergeShape::{DelayedMerge, Object, Scalar, Substitution};

#[test]
fn a_setting_stays_when_it_waits_or_reads_as_the_field() {
  let cases = [
    (None, Replaced, Replaced),
    (Some(Scalar), Replaced, Kept),
    (Some(Object), Replaced, Kept),
    (Some(Substitution), Kept, Kept),
    (Some(DelayedMerge), Kept, Kept),
  ];
  for (written, otherwise, reads_as_field) in cases {
    assert_eq!(SettingRetention::decide(written, false), otherwise, "{written:?}, another value");
    assert_eq!(SettingRetention::decide(written, true), reads_as_field, "{written:?}, the same value");
  }
}
