// SPDX-License-Identifier: Apache-2.0
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Platform {
  LinuxX64,
  LinuxArm64,
  Darwin,
  Unsupported,
}
