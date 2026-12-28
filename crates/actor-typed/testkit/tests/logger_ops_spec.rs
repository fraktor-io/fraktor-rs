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

//! Ported from Pekko's `LoggerOpsSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/LoggerOpsSpec.scala`).

use std::fmt;

use fraktor_actor_typed_kernel::logging::LoggerOps;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

struct Value1(i32);
struct Value2(i32);
struct Value3(i32);

impl fmt::Display for Value1 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Value1({})", self.0)
  }
}

impl fmt::Display for Value2 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Value2({})", self.0)
  }
}

impl fmt::Display for Value3 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Value3({})", self.0)
  }
}

#[test]
fn logger_ops_must_provide_extension_method_for_2_arguments() {
  let mut kit = ActorTestKit::new("LoggerOpsSpec");
  let log = kit.system().log();

  LoggingTestKit::info("[template a b]").expect(kit.system(), || {
    log.info2("[template {} {}]", "a", "b");
  });
  LoggingTestKit::info("[template a 2]").expect(kit.system(), || {
    log.info2("[template {} {}]", "a", 2);
  });
  LoggingTestKit::info("[template 1 2]").expect(kit.system(), || {
    log.info2("[template {} {}]", 1, 2);
  });
  LoggingTestKit::info("[template 1 b]").expect(kit.system(), || {
    log.info2("[template {} {}]", 1, "b");
  });
  LoggingTestKit::info("[template a Value2(2)]").expect(kit.system(), || {
    log.info2("[template {} {}]", "a", Value2(2));
  });
  LoggingTestKit::info("[template Value1(1) Value1(1)]").expect(kit.system(), || {
    log.info2("[template {} {}]", Value1(1), Value1(1));
  });
  LoggingTestKit::info("[template Value1(1) Value2(2)]").expect(kit.system(), || {
    log.info2("[template {} {}]", Value1(1), Value2(2));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logger_ops_must_provide_extension_method_for_vararg_arguments() {
  let mut kit = ActorTestKit::new("LoggerOpsSpec");
  let log = kit.system().log();

  LoggingTestKit::info("[template a b c]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&"a", &"b", &"c"]);
  });
  LoggingTestKit::info("[template a b 3]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&"a", &"b", &3]);
  });
  LoggingTestKit::info("[template a 2 c]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&"a", &2, &"c"]);
  });
  LoggingTestKit::info("[template 1 2 3]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&1, &2, &3]);
  });
  LoggingTestKit::info("[template 1 b c]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&1, &"b", &"c"]);
  });
  LoggingTestKit::info("[template a Value2(2) Value3(3)]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&"a", &Value2(2), &Value3(3)]);
  });
  LoggingTestKit::info("[template Value1(1) Value1(1) Value1(1)]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&Value1(1), &Value1(1), &Value1(1)]);
  });
  LoggingTestKit::info("[template Value1(1) Value2(2) Value3(3)]").expect(kit.system(), || {
    log.info_n("[template {} {} {}]", &[&Value1(1), &Value2(2), &Value3(3)]);
  });

  kit.shutdown_test_kit();
}
