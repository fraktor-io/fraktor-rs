English | [日本語](README.ja.md)

# Fuzz targets

`cargo-fuzz` targets for the parsers and codecs that read untrusted bytes (#983).

This directory is its own Cargo workspace. `libfuzzer-sys` and the nightly
toolchain never enter the root workspace, the root `Cargo.lock`, or any product
crate. `fuzz/Cargo.lock` is tracked, so `scripts/check_cargo_deny_licenses.py`
and `scripts/check_cargo_audit.py` check it like every other lockfile.
`libfuzzer-sys` is `(MIT OR Apache-2.0) AND NCSA` because it bundles LLVM's
libFuzzer. `deny.toml` allows NCSA for that one crate only.

## Targets

| Target | Code under test |
|---|---|
| `remote_envelope_decoder` | `fraktor_remote_kernel::kernel::envelope::EnvelopeDecoder`, then `kernel::control::ControlCodec::decode` |
| `remote_control_protobuf` | `kernel::control::{HandshakeReq, HandshakeRsp, UniqueAddress}::decode` and `UniqueAddress::decode_address`, with a decode-encode-decode round trip |
| `remote_tcp_framing` | `fraktor_remote_kernel::kernel::framing::TcpFramingDecoder` over chunked input |
| `actor_path_and_byte_string` | `fraktor_actor_kernel::kernel::actor::actor_path::ActorPath::from_string`, and `ByteString::{decode_string, decode_base64}` |
| `stream_json_framing` | `fraktor_stream_kernel::kernel::framing::JsonObjectParser` over chunked input |
| `stream_inflate` | `fraktor_stream_kernel::kernel::compression::InflateDecoderStep` (gzip and deflate) over `fraktor_stream_adaptor_deflate::MinizInflater` |
| `config_parse` | `fraktor_config_kernel::Config::parse_str_with_budget` and `value::ConfigValue::parse_str_with_budget` |
| `config_resolve` | `fraktor_config_kernel::Config::resolve_with` over a generated document with substitutions |
| `config_include` | `fraktor_config_kernel::Config::parse_source` over a generated graph of documents that include each other, then `Config::resolve_with` |

Each target rejects inputs above a size cap. The frame, object, and chunk
limits are smaller than the 4 KiB inputs that the workflow generates, so runs
reach the error paths of those limits and do not exhaust memory. As in Pekko,
`JsonObjectParser` restarts its maximum object length on every `poll`, so an
object that spans chunks can be longer than the maximum. The target therefore
checks only that each emitted object is a whole object.

## Run a target

Install a nightly toolchain and `cargo-fuzz`, then run from the repository root:

```sh
rustup toolchain install nightly-2026-11-25 --profile minimal
cargo install cargo-fuzz --locked --version 0.13.2
cargo +nightly-2026-11-25 fuzz list
cargo +nightly-2026-11-25 fuzz run --sanitizer address --debug-assertions remote_tcp_framing -- -max_total_time=60 -max_len=4096
```

`--sanitizer address` enables AddressSanitizer, and `--debug-assertions` builds
the target with debug assertions and overflow checks. Both are the cargo-fuzz
0.13.2 defaults, so the commands in this file build the same way without the
flags; the flags are spelled out on the workflow and local run command so the
command line records which checks run. The scheduled workflow
`.github/workflows/fuzz.yml` runs every target daily on `ubuntu-latest` with
both flags. You can also start it with `workflow_dispatch`. It never runs on
`pull_request`, `merge_group`, or `push`.

## When a target finds a crash

1. Download the `fuzz-artifacts-<target>` artifact of the failed run. Or
   reproduce the crash locally with
   `cargo +nightly-2026-11-25 fuzz run <target> fuzz/artifacts/<target>/<crash-file>`.
2. Minimize the input:
   `cargo +nightly-2026-11-25 fuzz tmin <target> fuzz/artifacts/<target>/<crash-file>`.
3. Open a bug issue. Then add the minimized bytes as a deterministic regression
   test next to the code under test (`<module>_test.rs`), so that stable
   `cargo test` runs it in normal CI. Fix the bug in the same PR, and include
   the shift-left section that the bug template asks for.
4. Optionally, add the minimized input to the target's seed corpus.

## Add a target

1. Add `fuzz_targets/<name>.rs` with the SPDX header and `libfuzzer_sys::fuzz_target!`.
   Call only public API of the crate under test, and cap the input size.
2. Add a `[[bin]]` entry to `Cargo.toml` and a path dependency on the crate, if
   the package does not have one yet. Update `fuzz/Cargo.lock` in the same PR.
3. Add the target to the table above. `.github/workflows/fuzz.yml` reads the
   `[[bin]]` entries with `cargo metadata`, so the workflow needs no change.
