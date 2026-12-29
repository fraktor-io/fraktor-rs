// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! All settings, serializers and classes.

use alloc::vec::Vec;

use super::SerializerWarnings;

const BOTH: [bool; 2] = [false, true];

#[test]
fn a_java_serializer_is_warned_about_unless_a_setting_or_the_class_exempts_it() {
  let mut due = Vec::new();
  for usage in BOTH {
    for no_verification in BOTH {
      for java in BOTH {
        for exempt in BOTH {
          for marked in BOTH {
            if SerializerWarnings::new(usage, no_verification).is_java_due(java, exempt, marked) {
              due.push((usage, no_verification, java, exempt, marked));
            }
          }
        }
      }
    }
  }
  assert_eq!(
    due,
    [(true, false, true, false, false), (true, true, true, false, false), (true, true, true, false, true),]
  );
}

#[test]
fn only_a_foreign_serializer_of_a_pekko_class_is_warned_about() {
  for pekko_class in BOTH {
    for pekko_serializer in BOTH {
      let expected = (pekko_class, pekko_serializer) == (true, false);
      assert_eq!(SerializerWarnings::is_foreign_due(pekko_class, pekko_serializer), expected);
    }
  }
}
