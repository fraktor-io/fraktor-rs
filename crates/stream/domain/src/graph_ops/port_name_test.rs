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

use alloc::string::ToString;

use super::PortName;

struct MapStage<T>(T);
struct Detacher;
struct Stage;

#[test]
fn a_stage_type_names_its_ports() {
  assert_eq!(PortName::of_stage::<MapStage<Option<u8>>>("in", 0, 1).to_string(), "Map.in");
  assert_eq!(PortName::of_stage::<Detacher>("out", 0, 1).to_string(), "Detacher.out");
  assert_eq!(PortName::of_stage::<Detacher>("out", 1, 2).to_string(), "Detacher.out1");
  assert_eq!(PortName::of_stage::<Stage>("in", 0, 1).to_string(), "Stage.in");
}

#[test]
fn the_owner_is_the_name_of_the_stage() {
  assert_eq!(PortName::new("IterableSource", "out").owner(), "IterableSource");
  assert_eq!(PortName::numbered("Merge", "in", 0).to_string(), "Merge.in0");
}
