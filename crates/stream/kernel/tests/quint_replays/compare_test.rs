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

//! Tests how a replay compares the states of the model and the implementation.

use serde_json::json;

use crate::mbt_support_test::compare;

#[test]
fn a_missing_field_differs_from_null() {
  let model = json!({ "result": null });
  assert_eq!(compare(&model, &model), Ok(()));
  assert_eq!(compare(&model, &json!({})), Err("result: expected null, got no field".into()));
}
