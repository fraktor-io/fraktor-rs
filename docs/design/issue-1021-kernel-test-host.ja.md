# #1021・#964：std の feature 無しの kernel の単体試験を、どの実行の host で流すか

[English](./issue-1021-kernel-test-host.md) | 日本語

状態：T1' で進める（オーナー判断、#931 S10 の前提）。下の「案」の表の T1 は、links の解決の対照（補足）で、root の workspace の全体の解決で衝突すると分かったので、T1' に改めた。

## 何が起きているか

- #1012 で、試験用の host（`kernel/tests/std_execution_host.rs`）と、`not(test)` の切り替え（#990）を消した。製品のコードに試験専用の切り替えを置かない、というオーナーの裁定による。
- そのため、`cargo test -p fraktor-actor --lib --no-default-features --features test-support` の試験のバイナリには、バンドルの no_std の枝の `NoopExecutionHost` がリンクされる。この host は panic を捕まえず、実行の文脈も名乗らない。
- actor の panic を捕まえることや、文脈で再入を見分けることを前提にした kernel の試験が、再入の検査で panic し、片付けで止まる（#1021、run 47319968458）。

## なぜ今の crate の形では直せないか

- kernel の単体試験のバイナリは、`fraktor-actor` の lib そのもの（`cfg(test)` で組んだもの）と、その依存と dev-dependency をリンクする。
- 記号を定めるのはバンドルの `lib.rs` だけで、feature で std の host と noop の host を選ぶ（設計 §2.8）。試験のときだけ別の host を選ぶには、`cfg(test)` の切り替えが製品のコードに要る。これは裁定で禁じられている。
- dev-dependency で別の host を足すと、同じ記号が2つになり、リンクの誤りか、黙ってどちらかが選ばれる（#999）。

## 案

| 案 | 中身 | 製品のコードへの影響 | 依存の向き | 段 |
|:--|:--|:--|:--|:--|
| T1（改めた。T1' を採る） | S10 で kernel を別の crate（`fraktor-actor-kernel`）にすると、kernel の crate は記号を定めない。kernel の単体試験は、dev-dependency の試験用の host の crate（`tools/kernel-test-host`、`publish = false`、製品ではない）が定める記号をリンクする。この crate は port だけに依存し、std の `catch_unwind` とスレッドごとの文脈の名前で host を組む | 無い | kernel →（dev）kernel-test-host → port。ただし、試験用の host が links を持つと、root の workspace の全体の解決でバンドルと衝突する（f0abd2388）。links を外すと、重複の拒否が無くなる（d50705282） | 採らない |
| T2 | T1 と同じだが、試験用の host の crate が adaptor-std の `StdExecutionHost` を使う | 無い | kernel の dev のグラフに adaptor-std が入る。依存の向きの検査（normal、dev、build）に反する | 採らない |
| T1'（推奨） | 別の workspace `tools/kernel-source-tests` が、kernel の crate のソースを `[lib] path` で自分の lib として組み、links つきの試験用の host を dev 依存に置く。root の kernel の crate は試験用の host を知らない | 無い | root の解決に試験用の host は入らない。別の workspace は port と試験用の host だけを選ぶ（77d4e8bb8） | S10 |
| T3 | 今のまま、std の feature 無しでは、panic の捕捉や文脈の名前に頼る試験を、試験の側の cfg で外す | 無い（試験のコードだけ） | 変わらない | 今すぐできるが、試験が流れない範囲が残り、#964 の「std 無しで kernel の試験が流れる」を満たさない |

## T1 の形（T1' に置き換えた。下の補足の「改めた推奨」を見る）

- `tools/kernel-test-host`：`fraktor-actor-port` だけに依存する。`define_execution_host!(KernelTestHost)` で記号を定める。`KernelTestHost` は `catch` を `std::panic::catch_unwind`、`resume` を `resume_unwind`、`context_id` をスレッドごとの連番で実装する（adaptor-std の `StdExecutionHost` と同じ振る舞いを、port だけで組む）。
- `fraktor-actor-kernel` の `[dev-dependencies]` に `kernel-test-host` を置く。kernel の crate の通常の依存には置かない。
- バンドル（`fraktor-actor`）の試験は、今と同じく、バンドルが定める host（std なら adaptor-std、no_std なら noop）で流れる。バンドルは `kernel-test-host` を知らない。
- `links`：`kernel-test-host` にも、バンドルと同じ `links = "fraktor_actor_execution_host"` を付ける。バンドルと同じ依存のグラフに入ったら、Cargo が解決の時点で拒否する（#999 の試作 B と同じ）。
- #964 のジョブ：`cargo test -p fraktor-actor-kernel --lib --no-default-features --features test-support`。kernel の crate の feature に std は無いので、試験のバイナリだけが std を使い、kernel のコードは no_std のまま組まれる。

## 確かめること（S10 の段で、承認の範囲のコマンドで）

- 試験用の host が、kernel の通常の依存のグラフに入らないこと（`cargo tree -e normal -p fraktor-actor-kernel`）。
- 依存の向きの検査（`scripts/check_crate_dependencies.py`）に kernel の crate を足し、許す依存を port と（dev）kernel-test-host に限る。
- #1021 で落ちた試験（`death_watch_delivery_order` の2本など）が、kernel の crate の std 無しの試験で通ること。
- バンドルと kernel-test-host が同じグラフに入る対照で、Cargo が `links` で拒否すること。

## S10 の前にできること

- T1 の `tools/kernel-test-host` の crate だけを、今のうちに作り、port だけで組めること（`cargo check --manifest-path tools/kernel-test-host/Cargo.toml`）を確かめておける。kernel の crate ができるまで、どの試験のバイナリにもリンクしない。
- #964 のジョブは、kernel の crate ができる S10 で入れる。今の `fraktor-actor` の lib の試験を std 無しで流すジョブは、T3 にしない限り緑にならない。

## 補足：links の解決の対照（オーナー確認、ビルドしない）

使い捨てのブランチ `probe/1021-links-resolve` に、S10 の kernel の crate の代わり `crates/fraktor-actor-kernel-probe` を置き、`cargo metadata --format-version 1` と `cargo tree -e normal,dev` で解決だけを確かめた。

| 版 | 試験用の host の置き方 | root の workspace の解決 | 結果 |
|:--|:--|:--|:--|
| a988b7241、184ca4d6c | kernel の代わりの dev 依存。試験用の host が独自の `[workspace]` を持つ（links あり、なし） | 落ちる | `multiple workspace roots found in the same workspace`。root の workspace の中の path 依存は、独自の workspace を持てない |
| f0abd2388 | 同上。独自の workspace なし、links あり | 落ちる | `Attempting to resolve a dependency with more than one crate with links=fraktor_actor_execution_host`。kernel の dev 依存の試験用の host と、member のバンドルが、workspace の全体の解決で同じ links を持つ |
| d50705282 | 同上。独自の workspace なし、links なし | 通る | kernel の代わりの dev のグラフは port と試験用の host だけ。ただし、links による重複の拒否が無くなる |
| 77d4e8bb8 | 別の workspace `tools/kernel-source-tests` が、kernel のソースを `[lib] path` で自分の lib として組み、links つきの試験用の host を dev 依存に置く。root の member は試験用の host を参照しない | 通る | root の解決は通り、別の workspace の解決も通る（試験用の host と port だけ。バンドルが居ないので links は衝突しない） |

### 改めた推奨（T1'）

- 試験の側の解決を独立させる。`tools/kernel-source-tests`（独自の workspace、`publish = false`）が、S10 の kernel の crate のソース（`crates/fraktor-actor-kernel/src/lib.rs`）を `[lib] path` で自分の lib として組み、kernel の crate と同じ依存と feature を持ち、`tools/kernel-test-host`（links あり）を dev 依存に置く。
- kernel の単体試験は `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support` で流す（#964 のジョブ）。同じ kernel のソースを試験する。
- root の workspace の kernel の crate は、試験用の host を知らない（dev 依存にも置かない）。root の workspace の解決に、試験用の host は入らない。
- 試験用の host は links を保つので、製品の host と同じグラフに入ったら Cargo が拒否する。
- 気をつけること：`tools/kernel-source-tests` の依存と feature は、kernel の crate の `Cargo.toml` と揃える必要がある。食い違いを CI で検査する（2つの manifest の `[dependencies]` と `[features]` を比べる小さなスクリプト）。
- `tools/kernel-test-host` は独自の `[workspace]` を持たない（`tools/kernel-source-tests` の path 依存として解決される）。単独で `cargo check --manifest-path tools/kernel-test-host/Cargo.toml` はできなくなるので、確かめは `tools/kernel-source-tests` から行う。
