// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache <fetch|push|round-trip>` (#4084, #4112): the traces of the manifests in an
//! S3-compatible bucket, with a read-only HTTPS mirror of the snapshot.

mod content;
mod curl;
mod fetch;
mod push;
mod redact;
mod round_trip;
mod s3;
mod sigv4;

use std::{
  path::PathBuf,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  thread,
};

use fetch::{run_fetch, FetchOptions, Generation, Objects, Seed, Shard};
use push::{run_push, PushOptions};
use round_trip::{run_round_trip, Mode, RoundTripOptions};
use s3::Bucket;
use sigv4::Credentials;

pub(super) const USAGE: &str = "  xtask itf-cache fetch [--root <dir>] [--offline] [--endpoint <url>] [--bucket \
                                <name>] [--mirror-url <url>] [--shard <K>/<N>] [--seed-base <git-ref>] \
                                [--generate-missing [--quint-bin <path>] | --defer-missing <output-file>]\n  xtask \
                                itf-cache fetch --offline --from-snapshot <file-or-directory> [--root <dir>] [--shard <K>/<N>]\n  xtask \
                                itf-cache push [--root <dir>] [--endpoint <url>] [--bucket <name>] [--snapshot] [--snapshot-out <path>]\n  xtask \
                                itf-cache round-trip --mode <s3-snapshot|s3-blobs|mirror|negative-control> [--root \
                                <dir>] [--endpoint <url>] [--bucket <name>] [--mirror-url <url>] [--shard <K>/<N>]";

const DEFAULT_BUCKET: &str = "fraktor-itf-cache";
const DEFAULT_REGION: &str = "us-east-1";
/// The release whose assets are the mirror.
const MIRROR_RELEASE_URL: &str = "https://github.com/fraktor-io/fraktor-rs/releases/download/itf-cache-v1";
/// The name of the snapshot on the mirror.
const MIRROR_ASSET: &str = "itf-cache-quint-{quint_version}-{manifests_sha256}.tar.zst";
const WORKERS: usize = 8;

/// The names of the variables that hold an access key and its secret.
struct CredentialVariables {
  access_key_id:     &'static str,
  secret_access_key: &'static str,
}

const READ_ONLY: CredentialVariables = CredentialVariables {
  access_key_id:     "ITF_CACHE_S3_ACCESS_KEY_ID",
  secret_access_key: "ITF_CACHE_S3_SECRET_ACCESS_KEY",
};
const READ_WRITE: CredentialVariables = CredentialVariables {
  access_key_id:     "ITF_CACHE_S3_RW_ACCESS_KEY_ID",
  secret_access_key: "ITF_CACHE_S3_RW_SECRET_ACCESS_KEY",
};

/// The value of an environment variable. An empty one counts as unset, because GitHub Actions gives
/// a job without access to a secret the empty string.
fn env(name: &str) -> Option<String> {
  std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// Where the bucket is, as the command line says. The environment fills the gaps, and only the name
/// of the bucket has a default.
#[derive(Default)]
struct Location {
  endpoint: Option<String>,
  bucket:   Option<String>,
}

impl Location {
  /// The bucket, or an error that names the setting that is missing.
  fn bucket(&self, variables: &CredentialVariables) -> Result<Bucket, String> {
    let endpoint = self
      .endpoint
      .clone()
      .filter(|endpoint| !endpoint.is_empty())
      .or_else(|| env("ITF_CACHE_S3_ENDPOINT"))
      .ok_or("no S3 endpoint; set `ITF_CACHE_S3_ENDPOINT` or pass `--endpoint`")?;
    let (id, secret) = (variables.access_key_id, variables.secret_access_key);
    let credentials = match (env(id), env(secret)) {
      | (Some(access_key_id), Some(secret_access_key)) => Credentials { access_key_id, secret_access_key },
      | _ => return Err(format!("no credentials in `{id}` and `{secret}`")),
    };
    let name = self.bucket.clone().or_else(|| env("ITF_CACHE_S3_BUCKET")).unwrap_or_else(|| DEFAULT_BUCKET.to_owned());
    let region = env("ITF_CACHE_S3_REGION").unwrap_or_else(|| DEFAULT_REGION.to_owned());
    Bucket::new(&endpoint, &name, &region, credentials)
  }
}

/// Names an argument that no command has, without its value: `--endpoint=<url>` is such an
/// argument.
fn unknown_argument(argument: &str) -> String {
  let name = argument.split_once('=').map_or(argument, |(name, _)| name);
  let name = if name.starts_with('-') { format!("`{name}`") } else { "outside the options".to_owned() };
  format!("unknown argument {name}\nusage:\n{USAGE}")
}

pub(super) fn execute_fetch(args: &[String]) -> Result<(), String> {
  let mut location = Location::default();
  let (mut root, mut offline, mut mirror_url, mut shard) = (PathBuf::from("."), false, None, None);
  let (mut seed, mut generates, mut quint_bin, mut defer_to) = (Seed::Detected, false, None, None::<PathBuf>);
  let mut from_snapshot = None;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let mut value = || iter.next().cloned().ok_or_else(|| format!("missing value for `{arg}`\nusage:\n{USAGE}"));
    match arg.as_str() {
      | "--root" => root = PathBuf::from(value()?),
      | "--offline" => offline = true,
      | "--endpoint" => location.endpoint = Some(value()?),
      | "--bucket" => location.bucket = Some(value()?),
      | "--mirror-url" => mirror_url = Some(value()?),
      | "--shard" => shard = Some(Shard::parse(&value()?)?),
      | "--seed-base" => seed = Seed::Commit(value()?),
      | "--generate-missing" => generates = true,
      | "--quint-bin" => quint_bin = Some(value()?),
      | "--defer-missing" => defer_to = Some(PathBuf::from(value()?)),
      | "--from-snapshot" => from_snapshot = Some(PathBuf::from(value()?)),
      | other => return Err(unknown_argument(other)),
    }
  }
  if generates && defer_to.is_some() {
    return Err(format!("`--generate-missing` and `--defer-missing` cannot be combined\nusage:\n{USAGE}"));
  }
  if quint_bin.is_some() && !generates {
    return Err(format!("`--quint-bin` needs `--generate-missing`\nusage:\n{USAGE}"));
  }
  if from_snapshot.is_some() && (!offline || generates || defer_to.is_some()) {
    return Err(format!(
      "`--from-snapshot` needs `--offline`, and neither `--generate-missing` nor `--defer-missing`\nusage:\n{USAGE}"
    ));
  }
  let (bucket, mirror_url) = (location.bucket(&READ_ONLY), mirror_url_or_default(mirror_url));
  let generation = generates.then_some(Generation { quint_bin });
  let objects = Objects::Any;
  let options = FetchOptions { root, offline, from_snapshot, bucket, objects, mirror_url, shard, seed, generation };
  run_fetch(&options, defer_to.as_deref())
}

fn mirror_url_or_default(option: Option<String>) -> String {
  option.or_else(|| env("ITF_CACHE_MIRROR_URL")).unwrap_or_else(|| format!("{MIRROR_RELEASE_URL}/{MIRROR_ASSET}"))
}

pub(super) fn execute_round_trip(args: &[String]) -> Result<(), String> {
  let mut location = Location::default();
  let (mut root, mut mode, mut mirror_url, mut shard) = (PathBuf::from("."), None, None, None);
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let mut value = || iter.next().cloned().ok_or_else(|| format!("missing value for `{arg}`\nusage:\n{USAGE}"));
    match arg.as_str() {
      | "--root" => root = PathBuf::from(value()?),
      | "--mode" => mode = Some(Mode::parse(&value()?)?),
      | "--endpoint" => location.endpoint = Some(value()?),
      | "--bucket" => location.bucket = Some(value()?),
      | "--mirror-url" => mirror_url = Some(value()?),
      | "--shard" => shard = Some(Shard::parse(&value()?)?),
      | other => return Err(unknown_argument(other)),
    }
  }
  let mode = mode.ok_or_else(|| format!("`--mode` is missing\nusage:\n{USAGE}"))?;
  let (bucket, mirror_url) = (location.bucket(&READ_ONLY), mirror_url_or_default(mirror_url));
  run_round_trip(RoundTripOptions { root, mode, bucket, mirror_url, shard })
}

pub(super) fn execute_push(args: &[String]) -> Result<(), String> {
  let mut location = Location::default();
  let (mut root, mut snapshot, mut snapshot_out) = (PathBuf::from("."), false, None);
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let mut value = || iter.next().cloned().ok_or_else(|| format!("missing value for `{arg}`\nusage:\n{USAGE}"));
    match arg.as_str() {
      | "--root" => root = PathBuf::from(value()?),
      | "--endpoint" => location.endpoint = Some(value()?),
      | "--bucket" => location.bucket = Some(value()?),
      | "--snapshot" => snapshot = true,
      | "--snapshot-out" => snapshot_out = Some(PathBuf::from(value()?)),
      | other => return Err(unknown_argument(other)),
    }
  }
  run_push(&PushOptions { root, bucket: location.bucket(&READ_WRITE), snapshot, snapshot_out })
}

/// Applies `work` to every item on a few threads and returns the results in the order of the items.
/// The first error stops the items that have not started.
fn in_parallel<T: Sync, R: Send>(items: &[T], work: impl Fn(&T) -> Result<R, String> + Sync) -> Result<Vec<R>, String> {
  let (next, stopped) = (AtomicUsize::new(0), AtomicBool::new(false));
  let run = || {
    let mut done = Vec::new();
    while !stopped.load(Ordering::Relaxed) {
      let index = next.fetch_add(1, Ordering::Relaxed);
      let Some(item) = items.get(index) else { break };
      match work(item) {
        | Ok(result) => done.push((index, result)),
        | Err(err) => {
          stopped.store(true, Ordering::Relaxed);
          return Err(err);
        },
      }
    }
    Ok(done)
  };
  let mut results = Vec::with_capacity(items.len());
  thread::scope(|scope| {
    let workers: Vec<_> = (0..WORKERS.min(items.len())).map(|_| scope.spawn(run)).collect();
    for worker in workers {
      results.extend(worker.join().map_err(|_| "a worker thread panicked".to_owned())??);
    }
    Ok::<(), String>(())
  })?;
  results.sort_by_key(|(index, _)| *index);
  Ok(results.into_iter().map(|(_, result)| result).collect())
}
