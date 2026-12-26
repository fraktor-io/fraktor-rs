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

use super::{ClassStanding, ManifestClass, ParseVerdict};

const STRANGER: ClassStanding = ClassStanding { is_listed: false, has_listed_parent: false, is_bound: false };

#[test]
fn one_ground_is_enough() {
  for standing in [
    ClassStanding { is_listed: true, ..STRANGER },
    ClassStanding { has_listed_parent: true, ..STRANGER },
    ClassStanding { is_bound: true, ..STRANGER },
  ] {
    assert_eq!(ParseVerdict::of(ManifestClass::Known(standing), true), ParseVerdict::Parses);
    assert_eq!(ParseVerdict::of(ManifestClass::Known(standing), false), ParseVerdict::NoParser);
  }
}

#[test]
fn a_parser_does_not_allow_its_class() {
  for has_parser in [false, true] {
    assert_eq!(ParseVerdict::of(ManifestClass::Known(STRANGER), has_parser), ParseVerdict::NotAllowed);
    assert_eq!(ParseVerdict::of(ManifestClass::Unknown, has_parser), ParseVerdict::UnknownClass);
    assert_eq!(ParseVerdict::of(ManifestClass::Absent, has_parser), ParseVerdict::NoManifest);
  }
}
