// SPDX-License-Identifier: Apache-2.0
//! Records the Rust files of every locked directory of the checkout the checker is built from.
//! The checker built at the base commit then sees which files a candidate added to them.
use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
};

fn main() {
  let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"));
  let checkout = manifest.join("../..");
  let lock = manifest.join("cohesion.lock");
  println!("cargo:rerun-if-changed={}", lock.display());
  let text = fs::read_to_string(&lock).expect("tools/syn-check/cohesion.lock is readable");
  let dirs: BTreeSet<&str> = text.lines().filter_map(|line| line.split_whitespace().next()).collect();
  let mut listing = String::from("&[\n");
  for dir in dirs {
    let path = checkout.join(dir);
    println!("cargo:rerun-if-changed={}", path.display());
    for name in rust_files(&path) {
      listing.push_str(&format!("  ({dir:?}, {name:?}),\n"));
    }
  }
  listing.push(']');
  let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
  fs::write(out.join("base_files.rs"), listing).expect("OUT_DIR is writable");
}

fn rust_files(dir: &Path) -> BTreeSet<String> {
  let Ok(entries) = fs::read_dir(dir) else { return BTreeSet::new() };
  entries
    .filter_map(Result::ok)
    .filter(|entry| entry.path().is_file())
    .filter_map(|entry| entry.file_name().into_string().ok())
    .filter(|name| name.ends_with(".rs"))
    .collect()
}
