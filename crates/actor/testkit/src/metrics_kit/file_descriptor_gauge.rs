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

#[cfg(unix)]
use libc::{getrlimit, rlimit, RLIMIT_NOFILE};
#[cfg(unix)]
use std::fs;
use std::io::{self, Result};

use super::FileDescriptorValue;

#[cfg(test)]
#[path = "file_descriptor_gauge_test.rs"]
mod tests;

#[derive(Clone, Copy)]
pub(super) struct FileDescriptorReads {
  pub(super) open: fn() -> io::Result<u64>,
  pub(super) max: fn() -> io::Result<u64>,
  #[cfg(not(unix))]
  pub(super) is_os: bool,
}

impl FileDescriptorReads {
  #[cfg(unix)]
  pub(super) const OS: Self = Self { open: read_open_file_descriptors, max: read_max_file_descriptors };

  #[cfg(not(unix))]
  pub(super) const OS: Self = Self { open: read_open_file_descriptors, max: read_max_file_descriptors, is_os: true };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FileDescriptorGaugeKind {
  Open,
  Max,
  Ratio,
}

/// Gauge reading open file descriptors, soft descriptor limits, or their ratio.
#[derive(Clone)]
pub struct FileDescriptorGauge {
  kind: FileDescriptorGaugeKind,
  reads: FileDescriptorReads,
}

impl FileDescriptorGauge {
  pub(super) fn open(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorGaugeKind::Open, reads }
  }

  pub(super) fn max(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorGaugeKind::Max, reads }
  }

  pub(super) fn ratio(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorGaugeKind::Ratio, reads }
  }

  pub(super) fn kind(&self) -> FileDescriptorGaugeKind {
    self.kind
  }

  /// Reads the current file descriptor measurement from the configured reader.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of the operating system when the open descriptors
  /// cannot be listed or the descriptor limit cannot be read, whichever this
  /// gauge needs. On non-Unix platforms, the open and the maximum gauge return
  /// [`io::ErrorKind::Unsupported`], and the ratio gauge returns `NaN`.
  pub fn value(&self) -> Result<FileDescriptorValue> {
    match self.kind {
      | FileDescriptorGaugeKind::Open => (self.reads.open)().map(FileDescriptorValue::Open),
      | FileDescriptorGaugeKind::Max => (self.reads.max)().map(FileDescriptorValue::Max),
      | FileDescriptorGaugeKind::Ratio => {
        #[cfg(not(unix))]
        if self.reads.is_os {
          return Ok(FileDescriptorValue::Ratio(f64::NAN));
        }
        let open = (self.reads.open)()?;
        let max = (self.reads.max)()?;
        let ratio = if max == 0 { f64::NAN } else { open as f64 / max as f64 };
        Ok(FileDescriptorValue::Ratio(ratio))
      },
    }
  }
}

#[cfg(unix)]
fn read_open_file_descriptors() -> io::Result<u64> {
  #[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
  ))]
  let entries = fs::read_dir("/dev/fd")?;

  #[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
  )))]
  let entries = fs::read_dir("/proc/self/fd").or_else(|_err| fs::read_dir("/dev/fd"))?;

  let mut count: u64 = 0;
  for entry in entries {
    let _entry = entry?;
    count = count.saturating_add(1);
  }
  Ok(count.saturating_sub(1))
}

#[cfg(not(unix))]
fn read_open_file_descriptors() -> io::Result<u64> {
  Err(io::Error::new(
    io::ErrorKind::Unsupported,
    "reading open file descriptor count is only supported on Unix platforms",
  ))
}

#[cfg(unix)]
fn read_max_file_descriptors() -> io::Result<u64> {
  let mut limit = rlimit { rlim_cur: 0, rlim_max: 0 };
  // SAFETY: `limit` is a valid, properly aligned, writable `libc::rlimit`.
  let rc = unsafe { getrlimit(RLIMIT_NOFILE, &mut limit) };
  if rc != 0 {
    return Err(io::Error::last_os_error());
  }
  #[expect(clippy::unnecessary_cast, reason = "rlim_t width varies by platform")]
  let max_fds = limit.rlim_cur as u64;
  Ok(max_fds)
}

#[cfg(not(unix))]
fn read_max_file_descriptors() -> io::Result<u64> {
  Err(io::Error::new(
    io::ErrorKind::Unsupported,
    "reading max file descriptor limit is only supported on Unix platforms",
  ))
}
