// SPDX-License-Identifier: Apache-2.0

//! JSON text as the stored form of the events, snapshots, and states of the persistence examples.

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_typed_kernel::{EventAdapter, SnapshotAdapter};
use serde::{de::DeserializeOwned, Serialize};

/// Stores a value as a JSON `String`, which the serialization of the actor system already knows.
pub(crate) struct JsonAdapter;

fn to_json<T: Serialize>(value: &T) -> Message {
  Message::new(serde_json::to_string(value).expect("the example values are plain data"))
}

fn from_json<T: DeserializeOwned>(payload: &Message) -> Result<T, ActorError> {
  let json = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("the payload is not JSON text"))?;
  serde_json::from_str(json).map_err(|err| ActorError::message(format!("cannot read [{json}]: {err}")))
}

impl<E: Serialize + DeserializeOwned> EventAdapter<E> for JsonAdapter {
  fn adapt_to_journal(&self, event: &E) -> Message {
    to_json(event)
  }

  fn adapt_from_journal(&self, payload: &Message, _manifest: &str) -> Result<Vec<E>, ActorError> {
    from_json(payload).map(|event| vec![event])
  }
}

impl<S: Serialize + DeserializeOwned> SnapshotAdapter<S> for JsonAdapter {
  fn adapt_to_journal(&self, state: &S) -> Message {
    to_json(state)
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<S, ActorError> {
    from_json(payload)
  }
}
