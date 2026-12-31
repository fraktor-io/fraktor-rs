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

use core::marker::PhantomData;
use core::ops::Deref;

use super::activity::CellActivity;

/// One frame of a message delivery or a lifecycle hook of an actor, counted
/// in its [`CellActivity`] from [`enter`](Self::enter) until the guard is
/// dropped, unwinding included. A delivery borrows the record from its cell.
/// A hook takes the whole cell as `&mut`, so its guard shares the record.
///
/// Only the run that has the cell makes a frame, and it drops the frame before
/// it gives the cell back: the count has one writer. The guard cannot go to
/// another thread.
pub(crate) struct CellFrame<A: Deref<Target = CellActivity>> {
  activity: A,
  previous_context: usize,
  stays_on_its_thread: PhantomData<*const ()>,
}

impl<A: Deref<Target = CellActivity>> CellFrame<A> {
  /// Enters a frame that `context` runs, the caller's
  /// [`effective_context_id`](crate::kernel::executor::Executor::effective_context_id).
  pub(crate) fn enter(activity: A, context: Option<usize>) -> Self {
    let previous_context = activity.enter_frame(context);
    Self { activity, previous_context, stays_on_its_thread: PhantomData }
  }
}

impl<A: Deref<Target = CellActivity>> Drop for CellFrame<A> {
  fn drop(&mut self) {
    self.activity.exit_frame(self.previous_context);
  }
}
