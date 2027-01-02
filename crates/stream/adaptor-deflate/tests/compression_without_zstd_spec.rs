// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CompressionWithoutZstdSpec.scala`
//! (#1900).
//!
//! zstd lives in its own adaptor crate, so the gzip and deflate operators work without it. The
//! original runs them in a class loader without zstd-jni; here the test crate's dependency closure
//! in `Cargo.lock` has no `zstd` crate, and the operators run on the deflate adaptor alone.

extern crate fraktor_actor;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs::read_to_string,
  path::{Path, PathBuf},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  compression::{
    zstd::ZstdCompressionSettings, Compressor, CompressorStage, DeflateCompressor, GzipCompressor, InflateDecoderStep,
    BEST_COMPRESSION,
  },
  io::ByteStringParserStage,
  operators::{recover::RecoverSource, FlowStage},
  traversal::NotUsed,
};
use fraktor_stream_port::{DeflateCodecFactoryPort, DeflateFlush, IoErrorKind};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

fn workspace_root_from(manifest_dir: &Path) -> PathBuf {
  manifest_dir
    .ancestors()
    .find(|dir| {
      dir.join("Cargo.lock").is_file()
        && dir.join("crates").is_dir()
        && read_to_string(dir.join("Cargo.toml")).is_ok_and(|s| s.contains("[workspace]"))
    })
    .expect("repository root containing Cargo.toml with [workspace], Cargo.lock, and crates/")
    .to_path_buf()
}

fn lock_dependencies() -> BTreeMap<String, Vec<String>> {
  let lock_path = workspace_root_from(Path::new(env!("CARGO_MANIFEST_DIR"))).join("Cargo.lock");
  let lock = read_to_string(&lock_path).expect("Cargo.lock");
  let mut packages = BTreeMap::new();
  for block in lock.split("[[package]]").skip(1) {
    let mut name = None;
    let mut dependencies = Vec::new();
    let mut in_dependencies = false;
    for line in block.lines() {
      if let Some(value) = line.strip_prefix("name = ") {
        name = Some(value.trim_matches('"').to_owned());
      } else if line.starts_with("dependencies = [") {
        in_dependencies = true;
      } else if in_dependencies && line.starts_with(']') {
        in_dependencies = false;
      } else if in_dependencies {
        let entry = line.trim().trim_end_matches(',').trim_matches('"');
        dependencies.push(entry.split(' ').next().unwrap_or(entry).to_owned());
      }
    }
    packages.insert(name.expect("a package name"), dependencies);
  }
  packages
}

fn dependency_closure(root: &str) -> BTreeSet<String> {
  let packages = lock_dependencies();
  let mut seen = BTreeSet::new();
  let mut pending = vec![root.to_owned()];
  while let Some(name) = pending.pop() {
    if seen.insert(name.clone()) {
      pending.extend(packages.get(&name).into_iter().flatten().cloned());
    }
  }
  seen
}

fn round_trip(
  source: &RecoverSource<ByteString>,
  encoder: Arc<dyn FlowStage<Mat = NotUsed>>,
  decoder: Arc<dyn FlowStage<Mat = NotUsed>>,
) -> String {
  let (mut probe, _) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(source, vec![encoder, decoder], &Attributes::none());
  probe.run_to_seq().unwrap().iter().fold(ByteString::empty(), |all, chunk| all.concat(chunk)).decode_string()
}

fn gzip_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(CompressorStage::new(
    || Ok(Box::new(GzipCompressor::new(&MinizDeflateCodecFactory, BEST_COMPRESSION)?) as Box<dyn Compressor>),
    true,
  ))
}

fn deflate_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(CompressorStage::new(
    || Ok(Box::new(DeflateCompressor::new(&MinizDeflateCodecFactory, BEST_COMPRESSION, false)?) as Box<dyn Compressor>),
    true,
  ))
}

fn inflate_flow(max_bytes_per_chunk: usize, gzip: bool) -> Arc<dyn FlowStage<Mat = NotUsed>> {
  Arc::new(ByteStringParserStage::new(move || {
    let inflater = MinizDeflateCodecFactory.new_inflater(gzip);
    if gzip {
      InflateDecoderStep::gzip(inflater, max_bytes_per_chunk)
    } else {
      InflateDecoderStep::deflate(inflater, max_bytes_per_chunk)
    }
  }))
}

#[test]
fn compression_support_gzip_and_deflate_without_zstd_jni_on_the_classpath() {
  let root = workspace_root_from(Path::new(env!("CARGO_MANIFEST_DIR")));
  assert_eq!(workspace_root_from(&root.join("crates/stream/adaptor-deflate")), root);
  let closure = dependency_closure("fraktor-stream-adaptor-deflate");
  assert!(closure.contains("miniz_oxide"), "the closure is read from Cargo.lock: {closure:?}");
  assert!(!closure.iter().any(|name| name.starts_with("zstd")), "zstd is reachable: {closure:?}");

  let data = RecoverSource::single(ByteString::from_string("hello"));
  let gzip = round_trip(&data, gzip_flow(), inflate_flow(64 * 1024, true));
  let deflate = round_trip(&data, deflate_flow(), inflate_flow(64 * 1024, false));
  let java_deflate = round_trip(&data, deflate_flow(), inflate_flow(1024, false));
  let zstd_level = ZstdCompressionSettings::new().level();
  assert_eq!(
    format!("gzip:{gzip} deflate:{deflate} javadsl:{java_deflate} zstd-level:{zstd_level}"),
    "gzip:hello deflate:hello javadsl:hello zstd-level:3"
  );
}

#[test]
fn deflater_rejects_nonempty_input_after_finishing() {
  let mut deflater = MinizDeflateCodecFactory.new_deflater(6, false).expect("valid compressor settings");
  let mut output = Vec::new();
  deflater.deflate(b"first", DeflateFlush::Finish, &mut output).expect("the stream finishes");
  let finished_size = output.len();

  for flush in [DeflateFlush::None, DeflateFlush::Sync, DeflateFlush::Finish] {
    let error =
      deflater.deflate(b"after finish", flush, &mut output).expect_err("a finished stream cannot consume more input");
    assert_eq!(error.kind(), IoErrorKind::IllegalState);
    assert_eq!(output.len(), finished_size);
  }
}
