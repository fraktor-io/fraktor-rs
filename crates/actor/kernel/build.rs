// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Writes `fraktor-ext.x`, the linker script an embedded binary adds with
//! `-Tfraktor-ext.x`, and puts it on the link search path.
//!
//! The link-time registrations of `library_extension!` live in the linker
//! sections linkme names after the slice. The default `link.x` of
//! `cortex-m-rt` does not know those sections, so it leaves them in RAM
//! outside the `.data` range that start-up copies from flash. The script
//! places them in flash after `.rodata` instead.
//!
//! The section names come from the slice's name, which this script reads
//! from the source file that declares it, so the two cannot drift apart. The
//! kernel declares the slice, so its build script writes the script. The
//! final binary finds it through the search path, as it finds `link.x` of
//! `cortex-m-rt`; the embedded link check builds such a binary (#1013).

use std::env;
use std::fs;
use std::io;
use std::path::PathBuf;

/// The source file that declares the slice of link-time registrations.
const SLICE_SOURCE: &str = "src/kernel/actor/extension/library_extension.rs";

/// The declaration whose name the sections take, up to the name.
const SLICE_PREFIX: &str = "pub static ";

/// The type of the slice, after the name.
const SLICE_SUFFIX: &str = ": [LibraryExtension];";

fn main() -> io::Result<()> {
  println!("cargo:rerun-if-changed={SLICE_SOURCE}");
  let source = fs::read_to_string(SLICE_SOURCE)?;
  let slice = source
    .lines()
    .find_map(|line| line.trim().strip_prefix(SLICE_PREFIX)?.strip_suffix(SLICE_SUFFIX))
    .ok_or_else(|| io::Error::other(format!("{SLICE_SOURCE} declares no slice of link-time registrations")))?;
  let script = format!(
    "SECTIONS\n{{\n  linkme_{slice} : ALIGN(4)\n  {{\n    __start_linkme_{slice} = .;\n    \
     KEEP(*(linkme_{slice}))\n    __stop_linkme_{slice} = .;\n  }} > FLASH\n\n  linkm2_{slice} :\n  {{\n    \
     KEEP(*(linkm2_{slice}))\n  }} > FLASH\n}}\nINSERT AFTER .rodata;\n"
  );
  let out = PathBuf::from(env::var_os("OUT_DIR").ok_or_else(|| io::Error::other("cargo sets no OUT_DIR"))?);
  fs::write(out.join("fraktor-ext.x"), script)?;
  println!("cargo:rustc-link-search={}", out.display());
  Ok(())
}
