// SPDX-License-Identifier: Apache-2.0

//! Internal setup entry carrying the per-system Embassy host and wake signal
//! from [`EmbassyRuntimeSetup`](crate::EmbassyRuntimeSetup) to
//! [`EmbassyPump::attach`](crate::EmbassyPump::attach).

use core::fmt;

use fraktor_actor_kernel::kernel::{actor::setup::Setup, sync::Arc};

use crate::{EmbassyHost, EmbassyWakeSignal};

#[derive(Clone)]
pub(crate) struct EmbassyPumpSetup {
  host: Arc<dyn EmbassyHost>,
  signal: Arc<EmbassyWakeSignal>,
}

impl EmbassyPumpSetup {
  pub(crate) fn new(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>) -> Self {
    Self { host, signal }
  }

  pub(crate) fn host(&self) -> Arc<dyn EmbassyHost> {
    Arc::clone(&self.host)
  }

  pub(crate) fn signal(&self) -> Arc<EmbassyWakeSignal> {
    Arc::clone(&self.signal)
  }
}

impl Setup for EmbassyPumpSetup {}

impl fmt::Debug for EmbassyPumpSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("EmbassyPumpSetup").finish_non_exhaustive()
  }
}
