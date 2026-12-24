// SPDX-License-Identifier: Apache-2.0
//! A small workspace with every shape the split of `merge-group-tests` has to handle (#2177).

use std::{fs, path::Path, process::Command};

const FILES: [(&str, &str); 14] = [
  ("Cargo.toml", "[workspace]\nresolver = \"2\"\nmembers = [\"held\", \"plain\", \"wide\"]\n"),
  // The library turns its unit tests off, and `wide` alone turns the feature on.
  (
    "held/Cargo.toml",
    "[package]\nname = \"held\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[lib]\ntest = false\n[features]\nextra = []\n",
  ),
  ("held/src/lib.rs", "pub fn one() -> u32 { 1 }\n"),
  ("held/tests/a_only.rs", "#[test]\nfn a() { assert_eq!(held::one(), 1); }\n"),
  ("held/tests/integration.rs", "#[test]\nfn a() { assert_eq!(held::one(), 1); }\n"),
  (
    "plain/Cargo.toml",
    "[package]\nname = \"plain\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\nheld = { path = \"../held\" }\n",
  ),
  ("plain/src/lib.rs", "pub fn two() -> u32 { held::one() + 1 }\n#[test]\nfn unit() { assert_eq!(two(), 2); }\n"),
  ("plain/tests/b_first.rs", "#[test]\nfn b() { assert_eq!(plain::two(), 2); }\n"),
  ("plain/tests/integration.rs", "#[test]\nfn b() { assert_eq!(plain::two(), 2); }\n"),
  (
    "wide/Cargo.toml",
    "[package]\nname = \"wide\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[features]\nx = []\n[dependencies]\nheld = { path = \
     \"../held\", features = [\"extra\"] }\nplain = { path = \"../plain\" }\n[[test]]\nname = \
     \"needs_x\"\nrequired-features = [\"x\"]\n",
  ),
  ("wide/src/lib.rs", "pub fn three() -> u32 { plain::two() + held::one() }\n#[test]\nfn unit() { assert_eq!(three(), 3); }\n"),
  ("wide/tests/c_first.rs", "#[test]\nfn c() { assert_eq!(wide::three(), 3); }\n"),
  ("wide/tests/needs_x.rs", "#[test]\nfn x() {}\n"),
  ("wide/examples/demo.rs", "fn main() { assert_eq!(wide::three(), 3); }\n"),
];

pub fn write(root: &Path, path: &str, text: &str) {
  let path = root.join(path);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, text).unwrap();
}

pub fn workspace() -> tempfile::TempDir {
  let root = tempfile::tempdir().unwrap();
  for (path, text) in FILES {
    write(root.path(), path, text);
  }
  lock(root.path());
  root
}

/// Writes `Cargo.lock`, which every command of the split needs because it passes `--locked`.
pub fn lock(root: &Path) {
  let status =
    Command::new(env!("CARGO")).current_dir(root).args(["generate-lockfile", "--offline", "--quiet"]).status().unwrap();
  assert!(status.success(), "cargo generate-lockfile: {status}");
}
