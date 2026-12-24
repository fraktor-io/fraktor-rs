// SPDX-License-Identifier: Apache-2.0

//! A final Wasm module that starts a real actor system.

use std::{
  collections::{hash_map::RandomState, VecDeque},
  hash::{BuildHasher, Hasher},
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

#[cfg(not(empty))]
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem, executor::ShardBoundary, message::Envelope, serialization::SerializationExtension,
};
#[cfg(any(good, reverse, partial, missing, duplicate, empty))]
use fraktor_actor_kernel::wasm_library_extensions;
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};
#[cfg(not(empty))]
use fraktor_stream_kernel::kernel::{framing::JsonObjectParser, materializer::SystemMaterializerId};

// Simulate a broken final constructor that declares three addresses but only
// collects the first and stream's SystemMaterializer. The second rlib also
// lacks its fallback constructor.
#[cfg(lost)]
mod broken {
  use fraktor_actor_kernel::kernel::actor::extension::LibraryExtension;

  #[used]
  #[unsafe(link_section = "fraktor.extensions.v1")]
  static NAMES: [u8;
    b"v1\nfirst::ENTRY\nsecond::ENTRY\nfraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER\n".len()] =
    *b"v1\nfirst::ENTRY\nsecond::ENTRY\nfraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER\n";

  #[used]
  #[unsafe(link_section = ".init_array")]
  static INIT: extern "C" fn() = {
    extern "C" fn collect() {
      static LIST: [&LibraryExtension; 3] =
        [&first::ENTRY, &second::ENTRY, &fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER];
      first::ENTRY.collect();
      fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER.collect();
      LibraryExtension::expect_entries(&LIST);
    }
    collect
  };
}

#[cfg(good)]
wasm_library_extensions!(3; first::ENTRY, second::ENTRY, fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER);
#[cfg(reverse)]
wasm_library_extensions!(3; fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER, second::ENTRY, first::ENTRY);
#[cfg(partial)]
wasm_library_extensions!(2; first::ENTRY, fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER);
#[cfg(missing)]
wasm_library_extensions!(3; first::ENTRY, fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER);
#[cfg(duplicate)]
wasm_library_extensions!(3; first::ENTRY, first::ENTRY, fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER);
#[cfg(empty)]
wasm_library_extensions!(0;);

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for Host {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("wasm fixture does not schedule ask deadlines")
  }
}

define_execution_host!(Host, deadlines);

#[derive(Default)]
struct Boundary {
  queue: Mutex<(bool, VecDeque<Envelope>)>,
}

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().expect("boundary queue");
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().expect("boundary queue").1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().expect("boundary queue").1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().expect("boundary queue").0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().expect("boundary queue").0
  }
}

#[cfg(manual)]
extern "C" {
  fn __wasm_call_ctors();
}

#[cfg(manual)]
#[no_mangle]
pub extern "C" fn initialize() {
  // SAFETY: the test module contains only repeatable registration constructors.
  unsafe { __wasm_call_ctors() };
}

#[no_mangle]
pub extern "C" fn start() -> bool {
  let system = ActorSystem::new("test", Arc::new(Boundary::default()));
  #[cfg(not(empty))]
  let loaded = system.has_extension(&SerializationExtension) && system.has_extension(&SystemMaterializerId);
  #[cfg(empty)]
  let loaded = system.has_extension(&SerializationExtension);
  system.terminate();
  loaded
}

// Node supplies both chunks. Return the framed bytes or a distinct status.
#[cfg(not(empty))]
#[no_mangle]
pub extern "C" fn stream_frame(first: u32, second: u32) -> i64 {
  let mut parser = JsonObjectParser::new(16);
  parser.offer(&ByteString::from_array(&first.to_le_bytes(), 0, 4));
  match parser.poll() {
    | Ok(None) if !parser.can_complete() => (),
    | Err(_) => return -1,
    | _ => return -2,
  }
  parser.offer(&ByteString::from_array(&second.to_le_bytes(), 0, 4));
  match parser.poll() {
    | Ok(Some(frame)) if parser.can_complete() => {
      let bytes: [u8; 8] = frame.to_vec().try_into().expect("eight-byte frame");
      i64::from_le_bytes(bytes)
    },
    | Ok(None) if !parser.can_complete() => 0,
    | Err(_) => -1,
    | _ => -2,
  }
}

// A final module importing anything from the reserved namespace must be rejected.
#[cfg(reserved)]
#[link(wasm_import_module = "fraktor_loader_v1")]
extern "C" {
  fn unexpected();
}

#[cfg(reserved)]
#[no_mangle]
pub extern "C" fn reserved_import() {
  // SAFETY: this fixture declares a no-argument import with no return value.
  unsafe { unexpected() };
}
