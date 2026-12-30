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

//! The state and the functions of one `statefulMapConcat` (`StatefulMapConcatAccumulator.scala:29-36`).

use alloc::boxed::Box;
use core::iter;

use crate::kernel::error::StreamError;

/// The elements that an accumulator emits, one for each demand.
///
/// An `Err` among the elements of [`apply`](StatefulMapConcatAccumulator::apply) goes to the supervision strategy
/// once it is reached. The elements of [`on_complete`](StatefulMapConcatAccumulator::on_complete) are different: once
/// they wait for a demand, an `Err` among them fails the stage, also under `Resume` and `Restart`
/// (`EmittingIterator.onPull`, `GraphStage.scala:1354-1363`, outside the `catch` of `Ops.scala:2597-2599`).
pub type StatefulMapConcatElements<Out> = Box<dyn Iterator<Item = Result<Out, StreamError>> + Send>;

/// An accumulator that can also emit elements once the upstream has completed.
///
/// Every materialization has its own one. `Restart` replaces it by a new one as long as the upstream is open.
pub trait StatefulMapConcatAccumulator<In, Out: 'static>: Send {
  /// Turns `element` into the elements to emit.
  ///
  /// # Errors
  /// Returns the error that the supervision strategy decides about.
  fn apply(&mut self, element: In) -> Result<StatefulMapConcatElements<Out>, StreamError>;

  /// Returns the elements to emit behind the last one, by default none.
  ///
  /// It is called once the upstream has completed and everything before is emitted. After an error under
  /// `Resume` or `Restart` it may be called a second time.
  ///
  /// # Errors
  /// Returns the error that fails the stage. Only if the call follows a demand of the downstream, the
  /// supervision strategy decides about it first.
  fn on_complete(&mut self) -> Result<StatefulMapConcatElements<Out>, StreamError> {
    Ok(Box::new(iter::empty()))
  }
}
