# embedded-link-check

組み込みのバイナリで、`library_extension!` の登録が置くべき場所に置かれることを確かめる（#1013）。

`crates/actor/kernel/build.rs`（#950 の分割の前はバンドルの `crates/actor/bundle/build.rs`）は、リンカのスクリプト `fraktor-ext.x` を `OUT_DIR` に書き、その場所をリンクの探す場所に加える（#852）。ボードの最終のバイナリは、cortex-m-rt の `-Tlink.x` の隣に `-Tfraktor-ext.x` を足す。スクリプトは、linkme の節 `linkme_LIBRARY_EXTENSIONS` を FLASH の `.rodata` の後に置く。無いと、節は起動のときに初期化されない RAM に置かれ、系の開始が印の検査で失敗する。

PR #1012 で build.rs を空の build script で上書きしたとき、ローカルの確かめも branch CI も通ってしまった。CI に、組み込みのバイナリを `-Tfraktor-ext.x` でリンクする検査が無かったからである。この検査がそれを埋める。

## 構成

- `src/main.rs` は、本物の `fraktor-actor` を std なしで使う `#![no_std]`、`#![no_main]` のバイナリである。cortex-m-rt の `#[entry]` で系を1つ作り、`library_extension!` で拡張を1つ登録する。走らせはしない。
- `memory.x` はボードのメモリの配置である。FLASH は debug のビルドが入る大きさにしてある。`check.py` は、FLASH の範囲をこのファイルから読む。
- 独自の workspace にしてある。根の workspace の `Cargo.lock` と feature の統合に、cortex-m や cortex-m-rt を持ち込まないためである。

### execution-host-link-check を使わなかった理由

`tools/execution-host-link-check` の仕組み（独自の workspace、Python の `check.py` と `check_test.py`、表を job summary に書く）は、そのまま形を借りた。ただし、その workspace には入れられない。

- そこの `fraktor-actor` は、依存の向きだけを本物に合わせた代わりの crate（`bundle/`）で、自分の build.rs を持たない。本物の build.rs を通らない。
- 本物の `fraktor-actor` を同じ workspace に足すと、パッケージの名前が代わりの crate とぶつかる。
- 本物の `fraktor-actor` は `links = "fraktor_actor_execution_host"` を持つ。単一の定義の試作（`single-definer/bundle`）と同じ値なので、そこにも置けない。

また、thumbv7em のリンカは、どのホストでも rustc に付いてくる rust-lld である。ubuntu と macOS で結果が分かれる理由が無いので、ubuntu だけで流す。

## 流し方

```sh
rustup target add thumbv7em-none-eabihf
python3 tools/embedded-link-check/check_test.py
python3 tools/embedded-link-check/check.py
```

`check.py` は、debug と release（LTO）のそれぞれで、次の2つをリンクする。各 profile の初めに `cargo clean -p fraktor-actor-kernel` で、前の実行の `OUT_DIR` を消す。前の実行で書かれた `fraktor-ext.x` が残っていても、検査が通ってしまわないようにするためである。

| リンク | 期待 |
|:--|:--|
| `-Tlink.x -Tfraktor-ext.x` | `in FLASH after .rodata` |
| 対照：`-Tlink.x` だけ | `outside FLASH` |

どちらのリンクでも、次を確かめる。

- `cargo` の `build-script-executed` が示す fraktor-actor-kernel の `OUT_DIR` に、`fraktor-ext.x` があること。
- ELF の節 `linkme_<スライスの名前>` は、FLASH の `.rodata` の後に置き、`PROGBITS` としてファイルに中身を持つ。内部登録は fraktor の番兵と `SerializationExtension` の 2 件、`library_extension!` の登録は 1 件で、合わせて 24 バイトになる。

スライスの名前、印、内部登録の期待件数 `EXPECTED_FROM_FRAKTOR` は `crates/actor/kernel/src/kernel/actor/extension/library_extension.rs` から読む。

対照は、置き場所の検査が落ちうることを毎回示す。build.rs が `fraktor-ext.x` を書かないと、`-Tfraktor-ext.x` のリンクが失敗し、2つのリンクとも `OUT_DIR` の行が `no` になって、検査が落ちる。

CI では `ci.yml` の `kernel-no-std` ジョブ内の `embedded link check (#1013)` ステップが流す。ブランチだけで流すときは `gh workflow run ci.yml --ref <ブランチ> -f jobs=kernel-no-std`（`docs/design/ci-branch-run.md`）。

## 結果

正：run https://github.com/fraktor-io/fraktor-rs/actions/runs/47325266382 （コミット 38dece7aa、2026-12-04）。

| リンク | profile | `OUT_DIR` の `fraktor-ext.x` | 置き場所 |
|:--|:--|:--|:--|
| `-Tfraktor-ext.x` あり | debug | あり | FLASH の 0x08162284、16バイト、印は番兵と登録が1つずつ |
| 対照：なし | debug | あり | RAM の 0x20000018 |
| `-Tfraktor-ext.x` あり | release | あり | FLASH の 0x080d5778、16バイト、印は番兵と登録が1つずつ |
| 対照：なし | release | あり | RAM の 0x20000018 |

負の対照：run https://github.com/fraktor-io/fraktor-rs/actions/runs/47325285577 （ブランチ `probe/1013-empty-build-rs`、コミット ba13a477c）。上のコミットに、build.rs を #1012 で上書きしたときと同じ空の build script（8851dd690 の `crates/actor/bundle/build.rs`）を重ねた。4つのリンクのすべてで `OUT_DIR` に `fraktor-ext.x` が無く、`-Tfraktor-ext.x` のリンクは `rust-lld: error: cannot find linker script fraktor-ext.x` で落ち、ジョブが失敗した。

正の run は、前の run のキャッシュを戻してから流れた。各 profile の初めの `cargo clean -p fraktor-actor` は、戻した fraktor-actor のビルドを消した（debug で22ファイル 75.5MiB、release で22ファイル 22.0MiB）。そのうえで、build script が書き直した `fraktor-ext.x` を読んでいる。負の対照の run は、キャッシュが戻らずに流れた（消したファイルは0）。
