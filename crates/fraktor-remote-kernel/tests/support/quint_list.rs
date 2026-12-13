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

/// The integers of `List(1, 2)`.
pub(crate) fn int_list(text: &str) -> Vec<i64> {
  let inner = text.trim().strip_prefix("List(").and_then(|rest| rest.strip_suffix(')')).expect("a Quint list");
  inner.split(',').filter(|item| !item.trim().is_empty()).map(|item| item.trim().parse().expect("integer")).collect()
}
