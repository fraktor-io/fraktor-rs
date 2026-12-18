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

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::converters::ReadRequest;

use super::{AdapterToStageMessage, SharedBuffer, StreamToAdapterMessage};
use crate::kernel::{
  error::StreamError,
  io::{IllegalArgumentError, IllegalStateError},
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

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
  detached_chunk: Option<ByteString>,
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
  /// Returns [`IllegalArgumentError`] when the first entry is not the start notification.
  pub fn poll_initialized(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamError>> {
    if self.is_initialized {
      return Poll::Ready(Ok(()));
    }
    Poll::Ready(match self.poll_entry(cx) {
      | None => return Poll::Pending,
      | Some(StreamToAdapterMessage::Initialized) => {
        self.is_initialized = true;
        Ok(())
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
    let request = ReadRequest::new(saturating_i32(array.len()), saturating_i32(begin), saturating_i32(length));
    if !request.is_valid() {
      return Poll::Ready(Err(StreamError::from_error(IllegalArgumentError::requirement_failed(
        "array size must be > 0, begin and length >= 0 and begin + length <= array length",
      ))));
    }
    if length == 0 {
      return Poll::Ready(Ok(Some(0)));
    }
    if !self.is_active {
      return Poll::Ready(Err(StreamError::from_message(TERMINATED)));
    }
    match self.poll_initialized(cx) {
      | Poll::Ready(Ok(())) => {},
      | Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
      | Poll::Pending => return Poll::Pending,
    }
    if !self.is_stage_alive {
      return Poll::Ready(Ok(None));
    }
    if self.detached_chunk.is_none() {
      match self.poll_entry(cx) {
        | None => return Poll::Pending,
        | Some(StreamToAdapterMessage::Data(data)) => self.detached_chunk = Some(data),
        | Some(StreamToAdapterMessage::Finished) => {
          self.is_stage_alive = false;
          return Poll::Ready(Ok(None));
        },
        | Some(StreamToAdapterMessage::Failed(error)) => {
          self.is_stage_alive = false;
          return Poll::Ready(Err(error));
        },
        | Some(StreamToAdapterMessage::Initialized) => {
          return Poll::Ready(Err(StreamError::from_error(IllegalStateError::new(
            "message 'Initialized' must come first",
          ))));
        },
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

  fn read_bytes(&mut self, array: &mut [u8], begin: usize, length: usize) -> Result<usize, StreamError> {
    let available_in_chunk = self.detached_chunk.as_ref().map_or(0, ByteString::len);
    let read = self.get_data(array, begin, length)?;
    if read >= available_in_chunk {
      self.send_to_stage.invoke(AdapterToStageMessage::ReadElementAcknowledgement);
    }
    Ok(read)
  }

  fn get_data(&mut self, array: &mut [u8], mut begin: usize, mut length: usize) -> Result<usize, StreamError> {
    let mut got = 0;
    while let Some(data) = self.grab_data_chunk()? {
      let size = data.len();
      if size > length {
        data.copy_to_array(array, begin, length);
        self.detached_chunk = Some(data.drop(length));
        return Ok(got + length);
      }
      data.copy_to_array(array, begin, size);
      self.detached_chunk = None;
      got += size;
      if size == length {
        break;
      }
      begin += size;
      length -= size;
    }
    Ok(got)
  }

  fn grab_data_chunk(&mut self) -> Result<Option<ByteString>, StreamError> {
    if let Some(chunk) = &self.detached_chunk {
      return Ok(Some(chunk.clone()));
    }
    match self.shared.with(SharedBuffer::try_poll) {
      | Some(StreamToAdapterMessage::Data(data)) => {
        self.detached_chunk = Some(data.clone());
        Ok(Some(data))
      },
      | Some(StreamToAdapterMessage::Finished) => {
        self.is_stage_alive = false;
        Ok(None)
      },
      | Some(StreamToAdapterMessage::Failed(error)) => Err(error),
      | Some(StreamToAdapterMessage::Initialized) | None => Ok(None),
    }
  }
}

fn saturating_i32(value: usize) -> i32 {
  i32::try_from(value).unwrap_or(i32::MAX)
}
