// SPDX-License-Identifier: Apache-2.0
use crate::Platform;

pub struct NextestReleaseAsset {
  pub target: &'static str,
  pub sha256: &'static str,
}

pub fn release(target_platform: Platform) -> Option<NextestReleaseAsset> {
  match target_platform {
    | Platform::LinuxX64 => Some(NextestReleaseAsset {
      target: "x86_64-unknown-linux-gnu",
      sha256: "4168dffaa1d41dd9490c7027e4f59fe654d0a139cebcc96bf418d42c7c4b0e31",
    }),
    | Platform::LinuxArm64 => Some(NextestReleaseAsset {
      target: "aarch64-unknown-linux-gnu",
      sha256: "991bd6d0abb41769429936b95e3ae3f925e61a6098cc205d73aca3b1bffabe80",
    }),
    | Platform::Darwin => Some(NextestReleaseAsset {
      target: "universal-apple-darwin",
      sha256: "0418664e66de28e13d9e2cf8c3e0db947b2f59c6d5133c593538aef4e23f4ca8",
    }),
    | Platform::Unsupported => None,
  }
}
