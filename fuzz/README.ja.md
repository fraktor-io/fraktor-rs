[English](README.md) | 日本語

# ファズターゲット

信頼できないバイト列を読むパーサとコーデックの `cargo-fuzz` ターゲットです（#983）。

このディレクトリは独立した Cargo ワークスペースです。`libfuzzer-sys` と nightly
ツールチェインは、ルートワークスペース、ルートの `Cargo.lock`、製品クレートのどれにも入りません。
`fuzz/Cargo.lock` は追跡対象なので、`scripts/check_cargo_deny_licenses.py` と
`scripts/check_cargo_audit.py` が他のロックファイルと同じように検査します。
`libfuzzer-sys` は LLVM の libFuzzer を同梱しているため、ライセンスが
`(MIT OR Apache-2.0) AND NCSA` です。`deny.toml` はこのクレートに限って NCSA を許可しています。

## ターゲット

| ターゲット | 検査する対象 |
|---|---|
| `remote_envelope_decoder` | `fraktor_remote_kernel::kernel::envelope::EnvelopeDecoder`、続けて `kernel::control::ControlCodec::decode` |
| `remote_control_protobuf` | `kernel::control::{HandshakeReq, HandshakeRsp, UniqueAddress}::decode` と `UniqueAddress::decode_address`（デコード→エンコード→デコードの往復も確認） |
| `remote_tcp_framing` | 分割入力に対する `fraktor_remote_kernel::kernel::framing::TcpFramingDecoder` |
| `actor_path_and_byte_string` | `fraktor_actor_kernel::kernel::actor::actor_path::ActorPath::from_string` と `ByteString::{decode_string, decode_base64}` |
| `stream_json_framing` | 分割入力に対する `fraktor_stream_kernel::kernel::framing::JsonObjectParser` |
| `stream_inflate` | `fraktor_stream_adaptor_deflate::MinizInflater` を使う `fraktor_stream_kernel::kernel::compression::InflateDecoderStep`（gzip と deflate） |
| `config_parse` | `fraktor_config_kernel::Config::parse_str_with_budget` と `value::ConfigValue::parse_str_with_budget` |
| `config_resolve` | 置換を含む生成文書に対する `fraktor_config_kernel::Config::resolve_with` |
| `config_include` | 互いに include する生成文書のグラフに対する `fraktor_config_kernel::Config::parse_source`、続けて `Config::resolve_with` |

各ターゲットは上限を超える入力を捨てます。フレーム・オブジェクト・チャンクの上限は、ワークフローが生成する
4 KiB の入力より小さくしてあるので、実行は上限のエラー経路まで届き、メモリを使い果たしません。
Pekko と同じく `JsonObjectParser` は `poll` のたびにオブジェクト長の上限を数え直すため、チャンクをまたぐオブジェクトは
上限より長くなることがあります。そのためターゲットは、出てきたオブジェクトが 1 個の完全なオブジェクトであることだけを確かめます。

## 実行方法

nightly ツールチェインと `cargo-fuzz` を入れ、リポジトリのルートで実行します。

```sh
rustup toolchain install nightly-2026-11-25 --profile minimal
cargo install cargo-fuzz --locked --version 0.13.2
cargo +nightly-2026-11-25 fuzz list
cargo +nightly-2026-11-25 fuzz run --sanitizer address --debug-assertions remote_tcp_framing -- -max_total_time=60 -max_len=4096
```

`--sanitizer address` は AddressSanitizer を有効にし、`--debug-assertions` はデバッグアサーションと
オーバーフロー検査付きでターゲットをビルドします。どちらも cargo-fuzz 0.13.2 の既定と同じなので、
この文書のほかのコマンドはフラグなしでも同じ設定でビルドします。どの検査が走るかをコマンド行に
残すために、ワークフローと手元の実行コマンドでは明記しています。定期ワークフロー
`.github/workflows/fuzz.yml` は全ターゲットを毎日 `ubuntu-latest` で両方のフラグ付きで実行します。
`workflow_dispatch` で手動でも起動できます。`pull_request`・`merge_group`・`push` では走りません。

## クラッシュが見つかったとき

1. 失敗した実行の `fuzz-artifacts-<target>` アーティファクトを取得します。または
   `cargo +nightly-2026-11-25 fuzz run <target> fuzz/artifacts/<target>/<crash-file>` で手元で再現します。
2. 入力を最小化します:
   `cargo +nightly-2026-11-25 fuzz tmin <target> fuzz/artifacts/<target>/<crash-file>`。
3. バグ Issue を作ります。最小化したバイト列を、検査対象のコードの隣（`<module>_test.rs`）に
   決定的な回帰テストとして追加し、通常の CI の stable `cargo test` で実行されるようにします。
   修正は同じ PR で行い、バグテンプレートが求めるシフトレフト節を含めます。
4. 必要なら、最小化した入力をターゲットのシードコーパスに加えます。

## ターゲットの追加

1. SPDX ヘッダーと `libfuzzer_sys::fuzz_target!` を持つ `fuzz_targets/<name>.rs` を追加します。
   検査対象クレートの公開 API だけを呼び、入力サイズに上限を設けます。
2. `Cargo.toml` に `[[bin]]` を追加し、まだなければそのクレートへの path 依存を追加します。
   `fuzz/Cargo.lock` も同じ PR で更新します。
3. 上の表にターゲットを追加します。`.github/workflows/fuzz.yml` は `cargo metadata` で `[[bin]]` を読むので、
   ワークフローを変える必要はありません。
