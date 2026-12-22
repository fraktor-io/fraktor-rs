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

#[cfg(windows)]
use std::env;
#[cfg(unix)]
use std::ffi::CStr;
#[cfg(unix)]
use std::mem::MaybeUninit;
#[cfg(unix)]
use std::ptr;

#[cfg(windows)]
use windows_sys::Win32::Foundation::{GetLastError, ERROR_INSUFFICIENT_BUFFER};
#[cfg(windows)]
use windows_sys::Win32::System::WindowsProgramming::GetUserNameW;

#[cfg(test)]
#[path = "process_user_test.rs"]
mod tests;

/// Returns the OS user name of the current process for settings redaction,
/// or `None` on platforms where user-name lookup is unsupported.
#[must_use]
pub fn user_name() -> Option<String> {
  #[cfg(any(unix, windows))]
  {
    Some(platform_user_name())
  }
  #[cfg(not(any(unix, windows)))]
  {
    None
  }
}

#[cfg(unix)]
fn platform_user_name() -> String {
  const DEFAULT_BUF_SIZE: usize = 4096;
  const MAX_BUF_SIZE: usize = 1024 * 1024;

  // SAFETY: `sysconf(_SC_GETPW_R_SIZE_MAX)` has no preconditions and returns -1 if indeterminate.
  let sysconf_size = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
  let mut buf_size = if sysconf_size > 0 {
    usize::try_from(sysconf_size).unwrap_or(DEFAULT_BUF_SIZE).min(MAX_BUF_SIZE)
  } else {
    DEFAULT_BUF_SIZE
  };

  // SAFETY: `geteuid` has no preconditions and always succeeds.
  let uid = unsafe { libc::geteuid() };

  loop {
    let mut pwd = MaybeUninit::<libc::passwd>::uninit();
    let mut buf = vec![0u8; buf_size];
    let mut result: *mut libc::passwd = ptr::null_mut();

    // SAFETY: `pwd`, `buf` (of length `buf.len()`), and `result` are valid writable pointers
    // for the duration of the `getpwuid_r` call.
    let rc = unsafe {
      libc::getpwuid_r(uid, pwd.as_mut_ptr(), buf.as_mut_ptr().cast::<libc::c_char>(), buf.len(), &mut result)
    };

    if rc == 0 {
      if result.is_null() {
        return "?".to_string();
      }

      // SAFETY: `rc == 0` and `!result.is_null()` guarantees `pwd` was initialized by `getpwuid_r`.
      let pwd = unsafe { pwd.assume_init() };
      if pwd.pw_name.is_null() {
        return "?".to_string();
      }

      // SAFETY: `pwd.pw_name` points to a NUL-terminated string inside `buf`, which is still live.
      return unsafe { CStr::from_ptr(pwd.pw_name) }.to_string_lossy().into_owned();
    }

    if rc == libc::ERANGE && buf_size < MAX_BUF_SIZE {
      buf_size = buf_size.saturating_mul(2).min(MAX_BUF_SIZE);
      continue;
    }

    return "?".to_string();
  }
}

#[cfg(windows)]
fn platform_user_name() -> String {
  if let Ok(value) = env::var("USERNAME") {
    if !value.is_empty() {
      return value;
    }
  }

  let mut buf = vec![0u16; 257];
  let mut len: u32 = 257;

  // SAFETY: `buf` has space for `len` UTF-16 code units and `len` is a valid mutable pointer.
  let mut ok = unsafe { GetUserNameW(buf.as_mut_ptr(), &mut len) };
  if ok == 0 {
    // SAFETY: `GetLastError` retrieves the calling thread's last-error code.
    if unsafe { GetLastError() } == ERROR_INSUFFICIENT_BUFFER {
      if let Ok(required) = usize::try_from(len) {
        if required > 0 {
          buf.resize(required, 0);
          // SAFETY: `buf` was resized to `required` (== `len`) UTF-16 code units.
          ok = unsafe { GetUserNameW(buf.as_mut_ptr(), &mut len) };
        }
      }
    }
  }

  if ok == 0 {
    return "unknown".to_string();
  }

  let written = usize::try_from(len).unwrap_or(0).min(buf.len());
  let slice = &buf[..written];
  let slice = slice.strip_suffix(&[0]).unwrap_or(slice);
  String::from_utf16_lossy(slice)
}
