// SPDX-License-Identifier: Apache-2.0
// The root package runs this test, so the Workflow replays step of CI covers the domain (#1718).
use chrome_pin_domain::{binary_verified, pinned, pinned_binary, platform, verified, Arch, Os, Platform};

#[test]
fn a_build_is_pinned_for_linux_and_macos_only() {
  assert_eq!(platform(Os::Linux, Arch::X86_64), Some(Platform::Linux64));
  assert_eq!(platform(Os::Linux, Arch::Aarch64), Some(Platform::LinuxArm64));
  assert_eq!(platform(Os::Macos, Arch::Aarch64), Some(Platform::MacArm64));
  assert_eq!(platform(Os::Macos, Arch::X86_64), Some(Platform::MacX64));
  for (os, arch) in [(Os::Other, Arch::X86_64), (Os::Linux, Arch::Other), (Os::Macos, Arch::Other)] {
    assert_eq!(platform(os, arch), None);
  }
}

#[test]
fn only_the_pinned_digest_is_verified() {
  for build in [Platform::Linux64, Platform::LinuxArm64, Platform::MacArm64, Platform::MacX64] {
    assert!(verified(build, &pinned(build)));
    for byte in 0..32 {
      let mut digest = pinned(build);
      digest[byte] ^= 0x10;
      assert!(!verified(build, &digest), "{build:?} byte {byte}");
    }
  }
}

#[test]
fn the_digests_are_the_served_zips() {
  let hex = |d: [u8; 32]| d.iter().map(|b| format!("{b:02x}")).collect::<String>();
  assert_eq!(hex(pinned(Platform::Linux64)), "6b10f4a9d82f26bff4c2ad4884f3ff955245de7cd8c9ec0745eee485fdd2f4eb");
  assert_eq!(hex(pinned(Platform::LinuxArm64)), "e843c235a8544e90d5db31d8113d49b3cffc40e57e3701280791a455c2994b5d");
  assert_eq!(hex(pinned(Platform::MacArm64)), "5e17989f49537c43cc79c976d395f59fdae24d3e5c819922fd7ead662d9ad743");
  assert_eq!(hex(pinned(Platform::MacX64)), "01d22a50096e9d46979845ec0b71ae54c2bc13334a474575ef7c7bd3f6c3a2dd");
}

#[test]
fn only_the_pinned_binary_is_verified() {
  for build in [Platform::Linux64, Platform::LinuxArm64, Platform::MacArm64, Platform::MacX64] {
    assert!(binary_verified(build, &pinned_binary(build)));
    assert!(!binary_verified(build, &pinned(build)), "{build:?}: the zip digest is not the binary's");
    for byte in 0..32 {
      let mut digest = pinned_binary(build);
      digest[byte] ^= 0x10;
      assert!(!binary_verified(build, &digest), "{build:?} byte {byte}");
    }
  }
}

#[test]
fn the_binary_digests_are_the_served_binaries() {
  let hex = |d: [u8; 32]| d.iter().map(|b| format!("{b:02x}")).collect::<String>();
  assert_eq!(hex(pinned_binary(Platform::Linux64)), "24768d3628534b47574b567b2c08b74ccf8ee00a13c60bc1ad5937a47e609467");
  assert_eq!(
    hex(pinned_binary(Platform::LinuxArm64)),
    "a02c543ffb87158244bd003075a46158e148f21c6c84ae05e85f0bff14ccd965"
  );
  assert_eq!(
    hex(pinned_binary(Platform::MacArm64)),
    "52ceb7e3755e2e27cfbf1ae0d21c8f78432cca48e3bd89d18f8a527ec7e77b78"
  );
  assert_eq!(hex(pinned_binary(Platform::MacX64)), "541230621b8acef9b9697b387801cec3662ac9b7afaf23151f7b146d7e207c9b");
}
