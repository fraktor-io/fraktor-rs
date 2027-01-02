// SPDX-License-Identifier: Apache-2.0
//! The size of what has to be distributed.

use std::{
  env::{current_exe, split_paths, var},
  ffi::OsStr,
  fs::{canonicalize, read_dir, symlink_metadata},
  io::{copy, sink},
  path::Path,
  process::{Command, Stdio},
};

use serde_json::{json, Value};

use super::{
  plan::{Implementation, Runtime, Suite, ARTIFACTS},
  runner::Jvm,
};

/// The environment variables that name the container images to measure.
const IMAGES: [&str; 2] = ["FRAKTOR_IMAGE", "PEKKO_IMAGE"];

/// The bytes of a file, or of all files in a directory. Symbolic links below `path` count as themselves.
fn size(path: &Path) -> Result<u64, String> {
  let failed = |error| format!("{}: {error}", path.display());
  let metadata = symlink_metadata(path).map_err(failed)?;
  if !metadata.is_dir() {
    return Ok(metadata.len());
  }
  read_dir(path).map_err(failed)?.map(|entry| size(&entry.map_err(failed)?.path())).sum()
}

fn real_size(path: &Path) -> Result<u64, String> {
  size(&canonicalize(path).map_err(|error| format!("{}: {error}", path.display()))?)
}

/// What `implementation` consists of: this program, or the class path and the Java runtime.
pub(super) fn artifacts(implementation: Implementation, jvm: &Jvm) -> Result<Value, String> {
  let (program, runtime) = match implementation.runtime {
    | Runtime::Native => (real_size(&current_exe().map_err(|error| format!("find this program: {error}"))?)?, 0),
    | Runtime::Jvm(_) => {
      let jars: Result<u64, String> = split_paths(&jvm.classpath).map(|jar| real_size(&jar)).sum();
      (jars?, real_size(&jvm.home)?)
    },
  };
  Ok(json!({
    "implementation": implementation.name,
    "trial": ARTIFACTS,
    "samples_ns": [],
    "figures": { "artifact_size_kib": program as f64 / 1024.0, "runtime_size_kib": runtime as f64 / 1024.0 },
  }))
}

/// The size of `image` as `docker save | gzip` writes it, which is about what a registry transfers.
fn compressed_kib(docker: &str, image: &str) -> Result<f64, String> {
  let failed = |error| format!("image {image}: {error}");
  let mut save = Command::new(docker)
    .args(["image", "save", image])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .spawn()
    .map_err(failed)?;
  let layers = save.stdout.take().ok_or("docker has no standard output")?;
  let mut gzip = Command::new("gzip").arg("-c").stdin(layers).stdout(Stdio::piped()).spawn().map_err(failed)?;
  let mut compressed = gzip.stdout.take().ok_or("gzip has no standard output")?;
  let bytes = copy(&mut compressed, &mut sink()).map_err(failed)?;
  let (save, gzip) = (save.wait().map_err(failed)?, gzip.wait().map_err(failed)?);
  if !(save.success() && gzip.success()) {
    return Err(format!("image {image}: docker image save: {save}, gzip: {gzip}"));
  }
  Ok(bytes as f64 / 1024.0)
}

/// Whether `docker` reaches a daemon.
fn has_daemon(docker: impl AsRef<OsStr>) -> bool {
  let version = Command::new(docker).args(["version", "--format", "{{.Server.Version}}"]).output();
  version.is_ok_and(|output| output.status.success())
}

/// The size of a container image. It is `null`, with the reason, when no image is named or no daemon runs.
pub(super) fn image(docker: &str, variable: &str, image: Option<&str>) -> Result<Value, String> {
  let skipped = |reason: String| json!({ "image": image, "compressed_kib": null, "skipped": reason });
  match image {
    | None => Ok(skipped(format!("{variable} names no image"))),
    | Some(_) if !has_daemon(docker) => Ok(skipped("no Docker daemon answers".into())),
    | Some(name) => Ok(json!({ "image": name, "compressed_kib": compressed_kib(docker, name)?, "skipped": null })),
  }
}

/// The image sizes of both implementations of [`Suite::Cold`], by name.
pub(super) fn images() -> Result<Value, String> {
  let mut sizes = json!({});
  for (implementation, variable) in Suite::Cold.implementations().iter().zip(IMAGES) {
    sizes[implementation.name] = image("docker", variable, var(variable).ok().as_deref())?;
  }
  Ok(sizes)
}

#[cfg(test)]
#[path = "footprint_test.rs"]
mod tests;
