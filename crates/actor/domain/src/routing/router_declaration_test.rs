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

use alloc::vec::Vec;

use super::RouterDeclaration;

#[test]
fn only_a_checked_router_that_the_code_lacks_is_warned_of() {
  let flags = [false, true];
  let all = flags.into_iter().flat_map(|checked| {
    flags.into_iter().flat_map(move |in_code| flags.into_iter().map(move |in_config| (checked, in_code, in_config)))
  });
  let warned: Vec<_> = all
    .filter(|&(checked, in_code, in_config)| RouterDeclaration { in_code, in_config }.warns_of_ignored_router(checked))
    .collect();
  assert_eq!(warned, [(true, false, true)]);
}
