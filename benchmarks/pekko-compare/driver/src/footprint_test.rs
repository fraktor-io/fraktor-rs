// SPDX-License-Identifier: Apache-2.0

use std::{
  env::{join_paths, temp_dir},
  fs::{create_dir_all, remove_dir_all, write},
  path::PathBuf,
  process::id,
};

use super::*;

/// A directory with a runtime of 3,000 bytes and two archives of 1,000 and 24 bytes.
struct Files(PathBuf);

impl Files {
  fn create(name: &str) -> Self {
    let root = temp_dir().join(format!("pekko-compare-{name}-{}", id()));
    create_dir_all(root.join("home/lib")).expect("create the directories");
    for (file, bytes) in [("home/release", 1_000), ("home/lib/modules", 2_000), ("a.jar", 1_000), ("b.jar", 24)] {
      write(root.join(file), vec![0; bytes]).expect("write a file");
    }
    Self(root)
  }

  fn jvm(&self, jars: &[&str]) -> Jvm {
    let classpath = join_paths(jars.iter().map(|jar| self.0.join(jar))).expect("a class path");
    Jvm::new(&self.0.join("home"), classpath.into_string().expect("a printable class path"))
  }
}

impl Drop for Files {
  fn drop(&mut self) {
    remove_dir_all(&self.0).expect("remove the directories");
  }
}

#[test]
fn the_jvm_needs_its_class_path_and_its_runtime() {
  let files = Files::create("artifacts");
  let [fraktor, pekko] = Suite::Cold.implementations() else { panic!("two implementations") };
  let sizes = artifacts(*pekko, &files.jvm(&["a.jar", "b.jar"])).expect("the sizes");
  assert_eq!(sizes["figures"], json!({ "artifact_size_kib": 1.0, "runtime_size_kib": 3_000.0 / 1024.0 }));
  let sizes = artifacts(*fraktor, &files.jvm(&[])).expect("the sizes");
  assert!(sizes["figures"]["artifact_size_kib"].as_f64() > Some(100.0));
  assert_eq!(sizes["figures"]["runtime_size_kib"], json!(0.0));
}

#[test]
fn a_missing_archive_is_an_error() {
  let files = Files::create("missing");
  let reason = artifacts(Suite::Cold.implementations()[1], &files.jvm(&["a.jar", "c.jar"])).unwrap_err();
  assert!(reason.contains("c.jar: "), "{reason}");
}

#[test]
fn an_image_is_skipped_without_a_name_or_a_daemon() {
  let skipped = |reason: &str, name: Option<&str>| json!({ "image": name, "compressed_kib": null, "skipped": reason });
  assert_eq!(image("docker", "PEKKO_IMAGE", None), Ok(skipped("PEKKO_IMAGE names no image", None)));
  // One program that does not exist and one that fails, as the client does without a daemon.
  for docker in ["/nonexistent/docker", "false"] {
    assert_eq!(image(docker, "PEKKO_IMAGE", Some("app:1")), Ok(skipped("no Docker daemon answers", Some("app:1"))));
  }
}

#[test]
fn an_image_has_the_size_of_its_compressed_layers() {
  // `echo` succeeds, and prints its arguments in place of an image.
  let size = image("echo", "PEKKO_IMAGE", Some("app:1")).expect("the size");
  assert!(size["compressed_kib"].as_f64().is_some_and(|kib| kib > 0.0 && kib < 1.0), "{size}");
  assert_eq!(size["skipped"], Value::Null);
}
