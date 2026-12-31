// SPDX-License-Identifier: Apache-2.0

//! Lets a test decide when the operating system refuses to hand over a connection.
//!
//! No socket option makes `accept` fail on demand, and a limit of file descriptors would hit every test of the
//! process. So this test program defines the function `accept` (macOS) or `accept4` (Linux) itself. The linker
//! prefers it to the one of the C library, and the gateway with its Tokio listener runs unchanged. A call goes on to
//! the operating system unless a test has asked for a failure of that listener.

use std::{
  collections::BTreeMap,
  io::{Error, ErrorKind},
  mem::{take, ManuallyDrop},
  net::{SocketAddr, TcpListener},
  os::fd::FromRawFd,
  sync::{Mutex, PoisonError},
};
#[cfg(target_os = "macos")]
use std::{ffi::c_void, mem::transmute};

use libc::{c_int, sockaddr, socklen_t};

/// Watched listeners by their address. Another listener may get the same descriptor once one is closed.
static WATCHED: Mutex<BTreeMap<SocketAddr, Watched>> = Mutex::new(BTreeMap::new());

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
  /// The next call fails, as when a device has given its connection up.
  NextAborts,
  /// The next call fails as on Windows when a device has given its connection up.
  NextResets,
  /// Every call fails, as when the process has no file descriptor left.
  Exhausted,
}

/// How the calls for one listener ended. A call that found nobody waiting does not count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tries {
  pub(crate) accepted: usize,
  pub(crate) failed: usize,
}

#[derive(Default)]
struct Watched {
  fault: Option<Fault>,
  tries: Tries,
}

impl Watched {
  /// Returns the error number that the next call must fail with.
  fn next_failure(&mut self) -> Option<c_int> {
    match self.fault? {
      | Fault::NextAborts => {
        self.fault = None;
        Some(libc::ECONNABORTED)
      },
      | Fault::NextResets => {
        self.fault = None;
        Some(libc::ECONNRESET)
      },
      | Fault::Exhausted => Some(libc::EMFILE),
    }
  }
}

/// Watches the listener at one address until it is dropped.
pub(crate) struct AcceptFaults(SocketAddr);

impl AcceptFaults {
  pub(crate) fn watch(address: SocketAddr) -> Self {
    with_watched(|watched| watched.insert(address, Watched::default()));
    Self(address)
  }

  pub(crate) fn set(&self, fault: Option<Fault>) {
    self.with(|watched| watched.fault = fault);
  }

  /// Returns the calls since the last time.
  pub(crate) fn take_tries(&self) -> Tries {
    self.with(|watched| take(&mut watched.tries))
  }

  fn with<R>(&self, read: impl FnOnce(&mut Watched) -> R) -> R {
    with_watched(|watched| watched.get_mut(&self.0).map(read)).expect("the listener is watched")
  }
}

impl Drop for AcceptFaults {
  fn drop(&mut self) {
    with_watched(|watched| watched.remove(&self.0));
  }
}

fn with_watched<R>(read: impl FnOnce(&mut BTreeMap<SocketAddr, Watched>) -> R) -> R {
  read(&mut WATCHED.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Answers a call for `socket`: with the failure that a test has asked for, or as `system` does.
fn answer(socket: c_int, system: impl FnOnce() -> c_int) -> c_int {
  // SAFETY: the caller owns the open `socket` during the call, and `ManuallyDrop` leaves it open.
  let listener = ManuallyDrop::new(unsafe { TcpListener::from_raw_fd(socket) });
  let address = listener.local_addr().ok();
  let of_listener = |read: &dyn Fn(&mut Watched) -> Option<c_int>| {
    with_watched(|watched| address.and_then(|address| watched.get_mut(&address)).and_then(read))
  };
  let (answer, failure) = match of_listener(&Watched::next_failure) {
    | Some(number) => (-1, Some(Error::from_raw_os_error(number))),
    | None => {
      let answer = system();
      (answer, (answer < 0).then(Error::last_os_error))
    },
  };
  let has_failed = failure.as_ref().is_some_and(|error| error.kind() != ErrorKind::WouldBlock);
  of_listener(&|watched| {
    watched.tries.accepted += usize::from(answer >= 0);
    watched.tries.failed += usize::from(has_failed);
    None
  });
  if let Some(number) = failure.and_then(|error| error.raw_os_error()) {
    // SAFETY: the C library returns the valid address of the error number of this thread.
    unsafe { *error_number() = number };
  }
  answer
}

#[cfg(target_os = "linux")]
unsafe fn error_number() -> *mut c_int {
  // SAFETY: the function has no precondition.
  unsafe { libc::__errno_location() }
}

#[cfg(target_os = "macos")]
unsafe fn error_number() -> *mut c_int {
  // SAFETY: the function has no precondition.
  unsafe { libc::__error() }
}

/// Stands for the function of the C library, which only wraps this system call.
#[cfg(target_os = "linux")]
#[no_mangle]
unsafe extern "C" fn accept4(socket: c_int, address: *mut sockaddr, length: *mut socklen_t, flags: c_int) -> c_int {
  // SAFETY: the arguments are the ones of the caller, who keeps the rules of the system call.
  let system = || unsafe { libc::syscall(libc::SYS_accept4, socket, address, length, flags) };
  answer(socket, || c_int::try_from(system()).expect("a descriptor or -1"))
}

/// Stands for the function of the C library, which it finds behind this program.
#[cfg(target_os = "macos")]
#[no_mangle]
unsafe extern "C" fn accept(socket: c_int, address: *mut sockaddr, length: *mut socklen_t) -> c_int {
  type Accept = unsafe extern "C" fn(c_int, *mut sockaddr, *mut socklen_t) -> c_int;

  answer(socket, || {
    // SAFETY: the name is a C string.
    let next = unsafe { libc::dlsym(libc::RTLD_NEXT, c"accept".as_ptr()) };
    assert!(!next.is_null(), "the C library has the function");
    // SAFETY: the C library declares the function with this signature.
    let next = unsafe { transmute::<*mut c_void, Accept>(next) };
    // SAFETY: the arguments are the ones of the caller, who keeps the rules of the function.
    unsafe { next(socket, address, length) }
  })
}
