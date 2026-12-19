// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Which Chrome for Testing build the browser Wasm run installs, and whether a downloaded zip is
//! that build: its SHA-256 must be the digest pinned here (#1718). Chrome for Testing publishes no
//! digest of its own, so each was computed once from the zip it serves.

/// The operating system of the runner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Os {
  Linux,
  Macos,
  Other,
}

/// The architecture of the runner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arch {
  X86_64,
  Aarch64,
  Other,
}

/// A build of Chrome for Testing 159.0.8154.112, the version CI pins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
  Linux64,
  LinuxArm64,
  MacArm64,
  MacX64,
}

/// The build for the runner, if one is pinned.
pub fn platform(os: Os, arch: Arch) -> Option<Platform> {
  match (os, arch) {
    | (Os::Linux, Arch::X86_64) => Some(Platform::Linux64),
    | (Os::Linux, Arch::Aarch64) => Some(Platform::LinuxArm64),
    | (Os::Macos, Arch::Aarch64) => Some(Platform::MacArm64),
    | (Os::Macos, Arch::X86_64) => Some(Platform::MacX64),
    | _ => None,
  }
}

/// SHA-256 of `chrome-linux64.zip`.
const LINUX64: [u8; 32] = [
  0x6b, 0x10, 0xf4, 0xa9, 0xd8, 0x2f, 0x26, 0xbf, 0xf4, 0xc2, 0xad, 0x48, 0x84, 0xf3, 0xff, 0x95, 0x52, 0x45, 0xde,
  0x7c, 0xd8, 0xc9, 0xec, 0x07, 0x45, 0xee, 0xe4, 0x85, 0xfd, 0xd2, 0xf4, 0xeb,
];

/// SHA-256 of `chrome-linux-arm64.zip`.
const LINUX_ARM64: [u8; 32] = [
  0xe8, 0x43, 0xc2, 0x35, 0xa8, 0x54, 0x4e, 0x90, 0xd5, 0xdb, 0x31, 0xd8, 0x11, 0x3d, 0x49, 0xb3, 0xcf, 0xfc, 0x40,
  0xe5, 0x7e, 0x37, 0x01, 0x28, 0x07, 0x91, 0xa4, 0x55, 0xc2, 0x99, 0x4b, 0x5d,
];

/// SHA-256 of `chrome-mac-arm64.zip`.
const MAC_ARM64: [u8; 32] = [
  0x5e, 0x17, 0x98, 0x9f, 0x49, 0x53, 0x7c, 0x43, 0xcc, 0x79, 0xc9, 0x76, 0xd3, 0x95, 0xf5, 0x9f, 0xda, 0xe2, 0x4d,
  0x3e, 0x5c, 0x81, 0x99, 0x22, 0xfd, 0x7e, 0xad, 0x66, 0x2d, 0x9a, 0xd7, 0x43,
];

/// SHA-256 of `chrome-mac-x64.zip`.
const MAC_X64: [u8; 32] = [
  0x01, 0xd2, 0x2a, 0x50, 0x09, 0x6e, 0x9d, 0x46, 0x97, 0x98, 0x45, 0xec, 0x0b, 0x71, 0xae, 0x54, 0xc2, 0xbc, 0x13,
  0x33, 0x4a, 0x47, 0x45, 0x75, 0xef, 0x7c, 0x7b, 0xd3, 0xf6, 0xc3, 0xa2, 0xdd,
];

/// The pinned SHA-256 of the build's zip, computed once from the files Chrome for Testing serves.
/// Chrome for Testing publishes no digest of its own.
pub fn pinned(platform: Platform) -> [u8; 32] {
  match platform {
    | Platform::Linux64 => LINUX64,
    | Platform::LinuxArm64 => LINUX_ARM64,
    | Platform::MacArm64 => MAC_ARM64,
    | Platform::MacX64 => MAC_X64,
  }
}

/// The downloaded zip is the pinned build: every byte of its SHA-256 equals the pinned digest.
pub fn verified(platform: Platform, digest: &[u8; 32]) -> bool {
  let want = pinned(platform);
  let mut i = 0;
  while i < 32 {
    if digest[i] != want[i] {
      return false;
    }
    i += 1;
  }
  true
}
