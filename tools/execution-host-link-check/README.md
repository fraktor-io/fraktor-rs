# execution-host-link-check

#931 の H4（設計 `docs/design/issue-931-crate-split.md` §2.8）を、分割の後と同じ依存の向きの最小の構成で確かめる。kernel は `extern "Rust"` の記号 `__fraktor_actor_port_execution_host_abi_v<番号>_<末尾>`（今は `abi_v3_stack_trace`。番号は ABI が変わるたびに1つ上がり、crate の版には従わない、#2882、#3295）を参照し、最終のバイナリの中でちょうど1つの crate がそれを定める。この形で、正しい host がちょうど1つ選ばれるかを、構成ごとに組んで、走らせて確かめる。#946 の確かめの2段目である。

## 構成

port は本物の `crates/actor/port` を使う。記号の宣言（`execution_host()` の中の `extern "Rust"`）と、定義のマクロ（`define_execution_host!`）は、出荷するものと同じである。ほかの crate は、依存の向きだけを本物に合わせた小さなものである。

| ディレクトリ | crate | 依存 | 役目 |
|:--|:--|:--|:--|
| `kernel/` | `fraktor-actor-kernel` | port | 記号を参照する。`ActorSystem::new`、`with_permit`（panic の捕捉と、再入の permit の使い回し）、`execution_context` |
| `adaptor-std/` | `fraktor-actor-adaptor-std` | port | `StdExecutionHost` を持つ。feature `execution-host` で記号を定める |
| `bundle/` | `fraktor-actor` | kernel、port、adaptor-std（`std` のとき） | kernel を再公開しない。`std` では `extern crate fraktor_actor_adaptor_std as _;` で adaptor-std をリンクの対象に入れる。no_std では自分で noop の host を定める |
| `user/` | `link-check-user` | kernel、バンドル | 型は kernel から名指しし、バンドルは `extern crate fraktor_actor as _;` でリンクの対象に入れる（例2 は `adaptor::ChannelBoundary` も名指しする）。例1（自前の boundary だけ）、例2（自前の boundary の後に標準の `ChannelBoundary`）、thumbv7em のバイナリ |
| `port-v0-99-0/` | `fraktor-actor-port` 0.99.0 | なし | 版も ABI も違う port。記号の名前の ABI の番号が違う（`abi_v99`） |
| `single-definer/` | 試作（#999） | 下を参照 | 記号を定めるのをバンドルの1か所に寄せ、`links` を付けた形 |
| `real-kernel/` | `real-kernel-user` | 本物の kernel と port | 本物の `crates/actor/kernel` を `blocking-api` つきで組む。バイナリ `start` が自分で host を定め、系を1つ開始する（#950） |

バンドルの feature のうち、`no-link-anchor`、`no-channel-boundary`、`no-default-host`、`force-default-host`、`adaptor-on-port-v0-99-0` は、本物のバンドルには無い。構成を1つずつ崩すための、この fixture だけのつまみである。

### 試作（`single-definer/`、#999）

- バンドルだけが記号を定める。`std` では `define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost)`、no_std では自分の noop。2つは `cfg` で排他である。adaptor-std の型を名指しするので、`extern crate … as _` は要らない。
- バンドルに `links = "fraktor_actor_execution_host"` を付ける。Cargo は `links` に build script を求めるので、空の `build.rs` を置く。
- `middle/` はバンドルの項目を何も名指しせず、`extern crate fraktor_actor as _;` でリンクの対象に入れるだけのライブラリである。`indirect-user/` は型を kernel から名指しし、バンドルにはそれだけを通して届く。バンドルの `adaptor` に届く道が無いので、例2 は組まない。`unified-user/` は自分では no_std のバンドルを求め、`middle` が std を求める（feature が統合される）。
- `tests/two-bundles/` は版の違う2つのバンドル（0.0.0 と 0.1.0、ソースは同じ）を1つの依存グラフに置く。解決できないので、独自の workspace にし、`Cargo.lock` を持たない。テスト入力として `tests/` の下に置く。

## 流し方

```sh
rustup target add thumbv7em-none-eabihf
python3 tools/execution-host-link-check/check_test.py
python3 tools/execution-host-link-check/check.py
```

`check.py` は、構成ごとに debug と release で `cargo build` し、次のどれかを確かめる。全部を流してから終わり、表を標準出力と（GitHub Actions では）job summary に書く。

入口は `check.py` だけである。共通の部分（構成の型、記号の名前、ビルドの読み取り）は `link_common.py` にある。

- 走るもの：バイナリを走らせ、どの host で動いたかを振る舞いで決める（std は panic を捕まえ、再入で permit を使い回し、スレッドごとに違う名前を返す。noop はどれもしない）。あわせて、`nm` に出る記号の定義が1つであることを見る。
- thumbv7em：`_start` から kernel を呼ぶ `#![no_std]`、`#![no_main]` のバイナリをリンクする。`_start` が根になるので、kernel の参照は `--gc-sections` で消えない。
- 落ちるもの：rustc の `linking with … failed` と、記号の名前と、欠落か重複かの語がそろうことを見る。`links` の競合は、Cargo の文に `links` の値が出ることを見る。
- 記録だけ：結果を表に出すが、失敗にしない（重複の行。下の「結果」）。

CI では Linux（ubuntu）分を `ci.yml` の `kernel-no-std` ジョブ内の `execution host link check (#946)` ステップが、macOS 分を `execution-host-link-check` ジョブ（`macos-15-intel`）が流す。ブランチだけで流すときは、Linux 分は `gh workflow run ci.yml --ref <ブランチ> -f jobs=kernel-no-std`、macOS 分は `gh workflow run ci.yml --ref <ブランチ> -f jobs=execution-host-link-check` を使う（`docs/design/ci-branch-run.md`）。

## 結果

run https://github.com/fraktor-io/fraktor-rs/actions/runs/47296129449 （コミット 073be4648、2026-12-04）。初回の run https://github.com/fraktor-io/fraktor-rs/actions/runs/47294682719 も、試作の前の行は同じ結果だった。記号は `__fraktor_actor_port_execution_host_v0_0_0` である（当時の port 0.0.0。A2 の案 a で port は 0.1.0 になり、記号は `…_v0_1_0` になった。#3295 からは `…_abi_v3_stack_trace`）。

| 構成 | 期待 | ubuntu debug | ubuntu release | macOS debug | macOS release |
|:--|:--|:--|:--|:--|:--|
| std | std | std | std | std | std |
| std, anchor only | std | std | std | std | std |
| std, control: no anchor | missing symbol | missing symbol | missing symbol | missing symbol | missing symbol |
| std, no anchor, ChannelBoundary kept | std | std | std | std | std |
| std+tokio | std | std | std | std | std |
| std+tokio, anchor only | std | std | std | std | std |
| std+tokio, control: no anchor | missing symbol | missing symbol | missing symbol | missing symbol | missing symbol |
| std+tokio, no anchor, ChannelBoundary kept | std | std | std | std | std |
| no_std | noop | noop | noop | noop | noop |
| no_std, thumbv7em | linked | linked | linked | linked | linked |
| missing: no host | missing symbol | missing symbol | missing symbol | missing symbol | missing symbol |
| missing: no host, thumbv7em | missing symbol | missing symbol | missing symbol | missing symbol | missing symbol |
| duplicate: bundle and adaptor-std | duplicate symbol（記録だけ） | duplicate symbol | noop | noop | noop |
| duplicate: user and adaptor-std | duplicate symbol（記録だけ） | duplicate symbol | own_host.rs | own_host.rs | own_host.rs |
| port ABI mismatch（当時の名前は port version mismatch） | missing symbol | missing symbol | missing symbol | missing symbol | missing symbol |
| single: std | std | std | std | std | std |
| single: std+tokio | std | std | std | std | std |
| single: no_std | noop | noop | noop | noop | noop |
| single: no_std, thumbv7em | linked | linked | linked | linked | linked |
| single: through a library, std | std | std | std | std | std |
| single: through a library, no_std | noop | noop | noop | noop | noop |
| single: no_std asked directly, std through a library | std | std | std | std | std |
| single: two versions of the bundle | links conflict | links conflict | links conflict | links conflict | links conflict |
| single: user and bundle (#953) | duplicate symbol（記録だけ） | duplicate symbol | own_host.rs | own_host.rs | own_host.rs |

- 走った行は、どれも `nm` に出る定義が1つだった。例1と例2のどちらの系も、期待した host で動いた。
- `extern crate … as _` だけで adaptor-std の定義が入る（anchor only）。外すと、全 OS・全 profile で、記号の名前つきの欠落で落ちる（control）。バンドルがほかに adaptor-std の型を使っていれば、外しても入る（no anchor, ChannelBoundary kept）。
- **記号の重複は、リンクの誤りになるとは限らない（#999）。** 落ちたのは Linux の debug だけで、Linux の release と macOS では黙って片方が選ばれた。バンドルの noop と adaptor-std の std を両方定めると、std の組み立てが noop で動く。rlib はアーカイブなので、リンカは未解決の記号を埋めるためにしか中身を取り込まない。2つめの定義の入った目的のファイルが、ほかの理由で取り込まれない限り、重複は数えられない。
- 試作では、サポートする構成（std、std+tokio、no_std、直接の依存、ライブラリを通した依存、feature の統合）のどれでも、正しい host がちょうど1つ選ばれた。版の違うバンドルが2つ並ぶと、Cargo が解決の時点で `links` の値 `fraktor_actor_execution_host` を名指しして拒否する。
- **`links` で防げないもの。** Cargo の `links` が検査するのは、解決グラフの上で同じ `links` の値を持つパッケージどうしの競合だけである。同じパッケージの中の二重定義と、利用側の crate の独自の定義は検査しない。利用側が自前の host を定めると、試作でも Linux の release と macOS で利用側の host が黙って選ばれる（single: user and bundle）。利用側の独自の host は #931 のサポートの外で、#953 で扱う。重複の診断は、その口を公開するときの条件である。
- `links` を付けるには build script が要る。また、版や取得元の違うバンドルを同じ依存グラフに置けなくなる（two versions of the bundle）。これは利用者にとっての制約である。
