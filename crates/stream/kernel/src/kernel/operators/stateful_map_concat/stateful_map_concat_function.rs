// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A function as an accumulator (`StatefulMapConcatAccumulatorFactory`, `StatefulMapConcatAccumulator.scala:85-101`).

use super::{StatefulMapConcatAccumulator, StatefulMapConcatElements};
use crate::kernel::error::StreamError;

/// Emits what its function returns, and nothing behind the last element.
pub(crate) struct StatefulMapConcatFunction<F>(pub(crate) F);

impl<In, Out, F> StatefulMapConcatAccumulator<In, Out> for StatefulMapConcatFunction<F>
where
  Out: 'static,
  F: FnMut(In) -> Result<StatefulMapConcatElements<Out>, StreamError> + Send,
{
  fn apply(&mut self, element: In) -> Result<StatefulMapConcatElements<Out>, StreamError> {
    (self.0)(element)
  }
}
