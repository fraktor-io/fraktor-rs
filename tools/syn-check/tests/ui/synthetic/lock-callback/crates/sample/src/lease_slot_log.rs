// #3985: `LeaseProvider::get_lease` logs a failure while its slot of the key is taken. The slot is a reservation of
// the caller, not a guard: a lookup from a subscriber finds it taken and gets an answer.
use alloc::sync::Arc;
use std::collections::BTreeMap;

use spin::Mutex;

pub struct LeaseProvider {
  slots: Mutex<BTreeMap<String, Arc<Slot>>>,
  stream: EventStream,
}

impl LeaseProvider {
  pub fn get_lease(&self, name: &str, caller: u64) -> Option<Result<Lease, LeaseError>> {
    let slot = self.slot(name);
    slot.get_or_create(caller, || self.make_lease(name).inspect_err(|error| self.stream.publish(error.clone())))
  }

  pub fn get_lease_by_hand(&self, name: &str, caller: u64) -> Result<Lease, LeaseError> {
    let slot = self.slot(name);
    slot.reserve(caller);
    let made = self.make_lease(name);
    if let Err(error) = &made {
      self.stream.publish(error.clone());
    }
    slot.free();
    made
  }

  fn slot(&self, name: &str) -> Arc<Slot> {
    Arc::clone(self.slots.lock().entry(name.to_owned()).or_insert_with(|| Arc::new(Slot::new())))
  }
}
