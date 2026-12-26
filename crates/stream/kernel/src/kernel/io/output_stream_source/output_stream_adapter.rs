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

//! The writer of `asOutputStream` (`OutputStreamAdapter`, `OutputStreamSourceStage.scala:77-122`).

use core::task::{Context, Poll};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

use super::{AdapterToStageMessage, PermitPool};
use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  stage::callback::{AsyncCallback, AsyncFeedback},
  sync::Arc,
};

#[cfg(test)]
#[path = "output_stream_adapter_test.rs"]
mod tests;

/// Writes byte chunks to an [`OutputStreamSourceStage`](super::OutputStreamSourceStage) without
/// blocking: where `OutputStream.write` waits for a buffer permit, [`poll_send`](Self::poll_send)
/// returns [`Poll::Pending`] and wakes the context's waker once downstream pulls a chunk or the
/// stage stops.
pub struct OutputStreamAdapter {
  permits: Arc<PermitPool>,
  send_to_stage: AsyncCallback<AdapterToStageMessage>,
  is_closed: bool,
}

impl OutputStreamAdapter {
  pub(super) const fn new(permits: Arc<PermitPool>, send_to_stage: AsyncCallback<AdapterToStageMessage>) -> Self {
    Self { permits, send_to_stage, is_closed: false }
  }

  /// Acquires one buffer permit and sends `data` to the stage (`sendData`,
  /// `OutputStreamSourceStage.scala:84-93`), returning the [`AsyncFeedback`] that completes once
  /// the stage has accepted the chunk.
  ///
  /// # Errors
  ///
  /// Returns [`StreamDetachedError`] when the adapter has already been closed or the stage has
  /// stopped.
  pub fn poll_send(&mut self, cx: &mut Context<'_>, data: &ByteString) -> Poll<Result<AsyncFeedback, StreamError>> {
    if self.is_closed {
      return Poll::Ready(Err(StreamError::from_error(StreamDetachedError)));
    }
    match self.permits.poll_acquire(cx) {
      | Poll::Pending => Poll::Pending,
      | Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
      | Poll::Ready(Ok(())) => {
        Poll::Ready(Ok(self.send_to_stage.invoke_with_feedback(AdapterToStageMessage::Send(data.clone()))))
      },
    }
  }

  /// Sends `Close` to the stage (`close()`, `OutputStreamSourceStage.scala:115-121`), returning
  /// the [`AsyncFeedback`] that completes once the stage has processed the close signal.
  #[must_use]
  pub fn close(&mut self) -> AsyncFeedback {
    self.is_closed = true;
    self.send_to_stage.invoke_with_feedback(AdapterToStageMessage::Close)
  }

  #[cfg(test)]
  pub(super) fn available_permits(&self) -> usize {
    self.permits.available()
  }
}
