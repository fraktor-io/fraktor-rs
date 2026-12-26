// SPDX-License-Identifier: Apache-2.0

//! Policy governing a device proxy actor when its edge connection disconnects.

/// What a per-device proxy actor does once its edge connection ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EdgeDisconnectPolicy {
  /// Keeps the proxy actor alive across disconnects and flaps, buffering outbound messages under
  /// `EdgeOfflinePolicy` until the device reconnects.
  #[default]
  KeepProxy,
  /// Stops the proxy actor when the device disconnects, dead-lettering any unsent queued messages
  /// and delivering standard `DeathWatch` `Terminated` notifications to watchers.
  StopProxy,
}
