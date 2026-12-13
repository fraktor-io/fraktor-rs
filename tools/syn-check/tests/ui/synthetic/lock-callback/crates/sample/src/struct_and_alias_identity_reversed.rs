use std::sync::{Arc, Mutex};

pub trait EventSink {}

mod counts {
  pub type Shared = u32;
}

mod sinks {
  pub type Shared = std::sync::Arc<dyn super::EventSink>;
}

mod with_count {
  use std::sync::Mutex;

  pub struct Holder {
    slot: Mutex<u32>,
  }

  impl Holder {
    pub fn reset(&self) {
      *self.slot.lock().unwrap() = 0;
    }
  }
}

mod with_sink {
  use std::sync::{Arc, Mutex};

  pub struct Holder {
    slot: Mutex<Option<Arc<dyn super::EventSink>>>,
  }

  impl Holder {
    pub fn set(&self, sink: Arc<dyn super::EventSink>) {
      *self.slot.lock().unwrap() = Some(sink);
    }
  }
}

mod imported {
  use std::sync::Mutex;

  use super::sinks::Shared;

  pub struct Imported {
    imported: Mutex<Option<Shared>>,
  }

  impl Imported {
    pub fn set(&self, sink: Shared) {
      *self.imported.lock().unwrap() = Some(sink);
    }
  }
}

pub struct Qualified {
  qualified: Mutex<Option<sinks::Shared>>,
}

impl Qualified {
  pub fn set(&self, sink: sinks::Shared) {
    *self.qualified.lock().unwrap() = Some(sink);
  }
}

pub fn keep(_: Arc<dyn EventSink>) {}
