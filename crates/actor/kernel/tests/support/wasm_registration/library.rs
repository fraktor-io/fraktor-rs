// SPDX-License-Identifier: Apache-2.0

//! Count id evaluations separately
//! from factories so the actor registry cannot hide a duplicated constructor.
#[cfg(lost)]
use fraktor_actor_kernel::kernel::actor::extension::LibraryExtension;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{Extension, ExtensionError, ExtensionId},
};
#[cfg(not(lost))]
use fraktor_actor_kernel::library_extension;

#[link(wasm_import_module = "probe")]
extern "C" {
  fn observe(event: u32);
}

struct Probe;
impl Extension for Probe {}
impl ExtensionId for Probe {
  type Ext = Probe;

  fn create_extension(&self, _: &mut ActorSystem) -> Result<Probe, ExtensionError> {
    // SAFETY: the test driver supplies this non-throwing counter.
    unsafe { observe(if cfg!(second) { 4 } else { 2 }) };
    Ok(Probe)
  }
}

fn id() -> Probe {
  // SAFETY: the test driver supplies this non-throwing counter.
  unsafe { observe(if cfg!(second) { 3 } else { 1 }) };
  Probe
}

#[cfg(legacy)]
library_extension!(id());

#[cfg(not(any(legacy, lost)))]
library_extension!(pub ENTRY => id());

// Deliberately leave the named entry reachable without its initializer.
#[cfg(lost)]
pub static ENTRY: LibraryExtension =
  LibraryExtension::registered_by_library(|system| system.register_extension(&id()).map(|_| ()));
