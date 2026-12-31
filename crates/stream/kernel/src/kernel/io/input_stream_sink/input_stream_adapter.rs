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

//! The reader of `asInputStream` (`InputStreamAdapter`, `InputStreamSinkStage.scala:123-256`).

use alloc::format;
use core::{
  mem,
  task::{Context, Poll},
};

use fraktor_stream_domain::converters::ReadRequest;

use super::{AdapterToStageMessage, SharedBuffer, StreamToAdapterMessage};
use crate::kernel::{
  error::StreamError,
  io::{IllegalArgumentError, IllegalStateError},
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "input_stream_adapter_test.rs"]
mod tests;

const TERMINATED: &str = "Reactive stream is terminated, no reads are possible";

/// Reads the bytes an [`InputStreamSinkStage`](super::InputStreamSinkStage) received, without
/// blocking: where `InputStream.read` waits, the polls return [`Poll::Pending`] and wake the
/// context's waker once the stage queues the next entry.
pub struct InputStreamAdapter {
  shared: Arc<LockCell<SharedBuffer>>,
  send_to_stage: AsyncCallback<AdapterToStageMessage>,
  is_initialized: bool,
  is_active: bool,
  is_stage_alive: bool,
  detached_chunk: Option<(Arc<[u8]>, usize)>,
}

impl InputStreamAdapter {
  pub(super) const fn new(
    shared: Arc<LockCell<SharedBuffer>>,
    send_to_stage: AsyncCallback<AdapterToStageMessage>,
  ) -> Self {
    Self { shared, send_to_stage, is_initialized: false, is_active: true, is_stage_alive: true, detached_chunk: None }
  }

  /// Returns `true` once the stage's start notification was taken.
  #[must_use]
  pub const fn is_initialized(&self) -> bool {
    self.is_initialized
  }

  /// Waits for the stage's start notification, the queue's first entry (`waitIfNotInitialized`,
  /// `InputStreamSinkStage.scala:229-237`).
  ///
  /// # Errors
  ///
  /// Returns the stage failure if it stopped before starting, or [`IllegalArgumentError`] for
  /// any other unexpected first entry.
  pub fn poll_initialized(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamError>> {
    if self.is_initialized {
      return Poll::Ready(Ok(()));
    }
    if !self.is_stage_alive {
      return Poll::Ready(Err(StreamError::from_message(TERMINATED)));
    }
    Poll::Ready(match self.poll_entry(cx) {
      | None => return Poll::Pending,
      | Some(StreamToAdapterMessage::Initialized) => {
        self.is_initialized = true;
        Ok(())
      },
      | Some(StreamToAdapterMessage::Failed(error)) => {
        self.is_stage_alive = false;
        Err(error)
      },
      | Some(entry) => Err(StreamError::from_error(IllegalArgumentError::requirement_failed(&format!(
        "First message must be Initialized notification, got {entry:?}"
      )))),
    })
  }

  /// Reads at most `length` bytes into `array` from `begin` on (`read(array, begin, length)`,
  /// `InputStreamSinkStage.scala:155-189`).
  ///
  /// Resolves to `Some(n)` with the bytes read, `Some(0)` for a zero `length`, or `None` once
  /// upstream completed (`-1`). A read that consumes the chunk it started in acknowledges it, so the
  /// stage may pull the next element.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`] when `begin` and `length` do not fit into a non-empty
  /// `array`, the stream's failure once upstream failed or the stage stopped abruptly, and an
  /// error once the adapter is closed.
  pub fn poll_read(
    &mut self,
    cx: &mut Context<'_>,
    array: &mut [u8],
    begin: usize,
    length: usize,
  ) -> Poll<Result<Option<usize>, StreamError>> {
    self.poll_read_with_progress(cx, array, begin, length).map_err(|(_, error)| error)
  }

  /// Reads as [`Self::poll_read`] does, preserving progress if the read fails.
  ///
  /// # Errors
  ///
  /// Returns the number of bytes copied into this range before the error and the original
  /// error. A failure before the first byte reports zero, and the next valid nonempty read
  /// yields EOF. Behind a failure that reports copied bytes the next one is pending for ever.
  pub fn poll_read_with_progress(
    &mut self,
    cx: &mut Context<'_>,
    array: &mut [u8],
    begin: usize,
    length: usize,
  ) -> Poll<Result<Option<usize>, (usize, StreamError)>> {
    if !valid_read(array.len(), begin, length) {
      return Poll::Ready(Err((
        0,
        StreamError::from_error(IllegalArgumentError::requirement_failed(
          "array size must be > 0, begin and length >= 0 and begin + length <= array length",
        )),
      )));
    }
    if length == 0 {
      return Poll::Ready(Ok(Some(0)));
    }
    if !self.is_active {
      return Poll::Ready(Err((0, StreamError::from_message(TERMINATED))));
    }
    if !self.is_stage_alive {
      return Poll::Ready(Ok(None));
    }
    match self.poll_initialized(cx) {
      | Poll::Ready(Ok(())) => {},
      | Poll::Ready(Err(error)) => return Poll::Ready(Err((0, error))),
      | Poll::Pending => return Poll::Pending,
    }
    if self.detached_chunk.is_none() {
      let Some(entry) = self.poll_entry(cx) else {
        return Poll::Pending;
      };
      self.detach(entry).map_err(|error| (0, error))?;
      if !self.is_stage_alive {
        return Poll::Ready(Ok(None));
      }
    }
    Poll::Ready(self.read_bytes(array, begin, length).map(Some))
  }

  /// Closes the reader: a live stage completes, and the chunk being read is dropped without an
  /// acknowledgement (`close()`, `InputStreamSinkStage.scala:200-207`).
  pub fn close(&mut self) {
    if mem::replace(&mut self.is_active, false) && self.is_stage_alive {
      self.send_to_stage.invoke(AdapterToStageMessage::Close);
    }
    self.detached_chunk = None;
  }

  fn poll_entry(&self, cx: &Context<'_>) -> Option<StreamToAdapterMessage> {
    let mut fresh = Some(cx.waker().clone());
    let (entry, previous) = self.shared.with(|buffer| buffer.poll(&mut fresh));
    drop(previous);
    drop(fresh);
    entry
  }

  fn detach(&mut self, entry: StreamToAdapterMessage) -> Result<(), StreamError> {
    match entry {
      | StreamToAdapterMessage::Data(data) => self.detached_chunk = Some((data.to_array_unsafe(), 0)),
      | StreamToAdapterMessage::Finished => self.is_stage_alive = false,
      | StreamToAdapterMessage::Failed(error) => {
        self.is_stage_alive = false;
        return Err(error);
      },
      | StreamToAdapterMessage::Initialized => {
        return Err(StreamError::from_error(IllegalStateError::new("message 'Initialized' must come first")));
      },
    }
    Ok(())
  }

  fn read_bytes(&mut self, array: &mut [u8], begin: usize, length: usize) -> Result<usize, (usize, StreamError)> {
    let available_in_chunk = self.detached_chunk.as_ref().map_or(0, |(bytes, offset)| bytes.len() - offset);
    let mut read = 0;
    while let Some((bytes, offset)) = self.detached_chunk.take() {
      let count = (bytes.len() - offset).min(length - read);
      array[begin + read..begin + read + count].copy_from_slice(&bytes[offset..offset + count]);
      read += count;
      if offset + count < bytes.len() {
        self.detached_chunk = Some((bytes, offset + count));
        break;
      }
      if read == length {
        break;
      }
      let Some(entry) = self.shared.with(SharedBuffer::try_poll) else {
        break;
      };
      // Behind a failure in mid-read the stage still counts as alive, so the next read waits
      // (`grabDataChunk`, `InputStreamSinkStage.scala:240-255`).
      if let StreamToAdapterMessage::Failed(error) = entry {
        return Err((read, error));
      }
      self.detach(entry).map_err(|error| (read, error))?;
    }
    if read >= available_in_chunk {
      self.send_to_stage.invoke(AdapterToStageMessage::ReadElementAcknowledgement);
    }
    Ok(read)
  }
}

fn valid_read(size: usize, begin: usize, length: usize) -> bool {
  match (i32::try_from(size), i32::try_from(begin), i32::try_from(length)) {
    | (Ok(size), Ok(begin), Ok(length)) => ReadRequest::new(size, begin, length).is_valid(),
    | _ => size > 0 && begin <= size && length <= size - begin,
  }
}
