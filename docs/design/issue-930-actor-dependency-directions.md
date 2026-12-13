# #930 アクターの依存の向きを CI で検査する

crate 間の依存宣言は `cargo metadata`、Rust のソースに書いた依存は ArchUnitRust で検査する。どちらも `ci.yml` の `check` ジョブで実行し、PR とマージキューの `Fraktor CI Gate` の判定に含める。 [#930](https://github.com/fraktor-io/fraktor-rs/issues/930)

## 分割後に守る境界

#931 の分割は `a028a074f` で完了した。kernel と std・Tokio の adaptor が依存する Fraktor の crate は `fraktor-actor-port` だけである。Cargo.toml に依存を書かずに別の crate を参照すると、コンパイラが拒否する。宣言を後から追加する場合や、同じ crate の中で参照の向きが逆になる場合には、次の規則が要る。 [#931](https://github.com/fraktor-io/fraktor-rs/issues/931)

| 境界 | 許す方向 | 検査 |
| --- | --- | --- |
| port・kernel・両 adaptor | port は他の Fraktor crate に依存しない。kernel と両 adaptor は port を使える。normal・dev・build を対象にし、任意の feature や OS 向けの宣言も数える。別名や、`fraktor-` で始まらないローカルの path 依存も検査する | `cargo metadata` の宣言と、ArchUnitRust が解決したソース上の参照 |
| kernel 内部 | アクターの実行に関わるモジュールは、アドレスやパス、値、データ構造、同期の基盤を使える。基盤からは基盤を参照できる。基盤が actor、executor、scheduler などの実行側や crate・kernel のルートを参照すると失敗する | ArchUnitRust のファイル間依存 |
| バンドル `fraktor-actor` | バンドルは port・kernel・両 adaptor を組み合わせる。補助モジュールからは定義元の crate を参照する。バンドルの実装から `lib.rs`、`src/adaptor/` の実装から配線を組み立てる `adaptor.rs` を参照すると失敗する | `cargo metadata` と ArchUnitRust。公開パスを保つ再公開は既存の `module-wiring` で検査する |
| 試験 | port・kernel・両 adaptor に付属する unit test と `tests/` にも crate 間の規則を適用する。バンドルの試験は `fraktor-testkit` を dev-dependency にできる。kernel のソースを別の workspace で組み立てる `tools/kernel-source-tests` は port と dev 用の `kernel-test-host` を使える。`kernel-test-host` は port を使える | ルートと試験用 workspace の `cargo metadata`。同じ crate 内の基盤・配線の規則は本番ソースに適用する |

基盤に含めるのは `actor_path`、`address`、`byte_iterator`、`byte_string`、`double_linked_list`、`frequency_list`、`frequency_sketch`、`glob`、`id_allocator`、`immutable_int_map`、`index`、`io`、`message_buffer`、`pretty_duration`、`recency_list`、`segmented_recency_list`、`switch`、`sync`、`timeout`、`token_bucket`、`version`、`wildcard_index` とする。`byte_iterator` と `byte_string` は互いに使う。実行側でも、たとえば `actor_ref` と `executor` は互いに使う。実行側の相互参照に順序を設けるには、先に責務を分ける設計が要る。新しい kernel のモジュールは実行側として扱い、基盤に置く場合はこの規則を更新する。

`tools/no-std-reentry-verify` など、利用者と同じ手順でバンドルをビルドする試験は、外部の利用側に当たる。上記の本番 crate や kernel のソースを組み立てる試験が、この種のツールへ依存すると Cargo.toml の検査で失敗する。

同じ crate 内の規則は、本番の Cargo ターゲットからたどれるモジュールに適用する。`test` を必須とする `cfg` が付いた宣言は、その先のモジュールを本番の対象から外す。別の経路から本番で読み込む場合は検査の対象になる。本番から試験用の名前のファイルを読み込むか、そのファイルを本番の Cargo ターゲットのルートに指定すると失敗する。

## Cargo の宣言とソースの参照を検査する

| 手段 | 判定できること | 採用する範囲 |
| --- | --- | --- |
| `cargo metadata` | 使われていない宣言も含め、パッケージ名、依存の種類、対象プラットフォームを取得できる | #931 の `scripts/check_crate_dependencies.py` を残し、バンドルと試験用 workspace を加える |
| ArchUnitRust (`archunit` 0.0.4) | `use`、再公開、修飾パスなどから参照元と参照先を得られる。行番号付きの参照を使えば、同じファイルで複数の違反を報告できる | 独立した試験用 workspace の dev-dependency に置く。Rust の参照を検査し、本番 crate の解決にライブラリを加えない |
| syn-check | `module-wiring` はバンドルの再公開を検査する。既存の `port-adaptor-boundary` はフィールドの型名や import を対象にする | 既存の規則を併用する。依存名やモジュールの解決は Cargo と ArchUnitRust に任せる |

ArchUnitRust の入力は Cargo が報告したルート workspace のソースである。ファイル単位に集約する前の参照を使い、依存規則に反する参照を `ファイル:行番号` と Rust パスで報告する。モジュールを識別する基準はパスと役割に置く。現状の全ファイル間の依存を列挙すると、関数やファイルを分けるたびに規則まで直す必要がある。 [ArchUnitRust の依存抽出](https://docs.rs/archunit/0.0.4/archunit/#rust-dependency-extraction) · [Cargo metadata の出力](https://doc.rust-lang.org/cargo/commands/cargo-metadata.html)

### 既知の違反と port の一覧

既知の違反は 0 件。例外を設ける場合の単位は、ファイル・関数・依存名で特定できる 1 出現である。この検査では全件を違反として報告し、対象ソースに ArchUnitRust の `archunit: ignore` を書いた場合も失敗する。

port の trait は宣言元の `fraktor-actor-port` で判定する。現在の一覧は次のとおり。 [port のソース](../../crates/fraktor-actor-port/src/lib.rs)

- 実行と通知は `Transport`、`WakeSignal`、`AsyncWakeSignal`、`TaskSpawner`、`ExecutionHost`、`FailureCatcher`、`DeadLetterTrampoline`。
- 時刻とタイマーは `Clock`、`DeadlineTimer`、`SchedulerTick`。
- 同期、ID、DNS は `LockFactory`、`RawLock`、`IdGenerator`、`HostDnsConfiguration`。

### 検査で分かる範囲

ArchUnitRust は `cfg` の各分岐をまとめて読む。ソースの読み込みや構文解析に失敗した場合や、本番ソースでモジュールを探索できなかった場合も検査を失敗させる。`#[path]` で置いた試験モジュールの一部では、ArchUnitRust がその子モジュールを探索できない。試験から別の crate への依存は Cargo.toml の検査とコンパイルで守る。

ArchUnitRust 0.0.4 は、同じスコープに同名のモジュール宣言が複数あると、後の本体を読み飛ばすことがある。本番で使うモジュールでは、インライン宣言と外部ファイルの宣言の組み合わせも含め、依存を判定できない箇所として両方の宣言位置を報告する。モジュールを一つにまとめ、内部の項目に `cfg` を付ければ、各分岐を検査できる。

`extern crate self` で作った別名も解決できない。その宣言を本番ソースで検出し、同じ crate の中では `crate::` パスを使う。試験限定かどうかは、一つの外部ファイル宣言までのインラインモジュールの `cfg` を合わせて判定する。条件の探索回数は宣言ごとに 4,096 までとし、そこで試験限定と確定できない宣言は本番でも成立しうるものとして扱う。

関連型や再公開を経由した参照など、構文だけで名前を解決しきれない式がある。trait オブジェクトの実行時の呼び出し先、マクロ展開後のコード、ビルドスクリプトが生成するコードの参照は、ソース検査の対象外である。

## 分割後の対照

| #930 の対照 | 分割後の入力 | 観測する結果 |
| --- | --- | --- |
| (a) kernel から adaptor を呼ぶ | kernel の Cargo.toml に adaptor を加え、修飾パスで関数を呼ぶ | metadata が宣言を拒否し、ArchUnitRust がソース上の参照を報告する |
| (b) 同じファイルに違反を追加する | 合成した kernel で、基盤から実行側への呼び出しを同じ関数の別の行にも加える。片方を抑制する記述も試す | 2 行とも違反に数える。抑制の記述も別の違反として報告する |
| (c) adaptor が kernel を駆動する | adaptor に kernel の依存を加え、`ActorSystem::run_one` を呼ぶ | 宣言とソース上の参照の両方で失敗する |
| (d) adaptor が kernel の具象型を使う | 同じ依存で `ActorSystem` を引数の型にする | 駆動の有無にかかわらず、宣言とソース上の参照の両方で失敗する |
| 正の対照 | adaptor が `WakeSignal::notify` で入力の port に通知する | 宣言・ソースの検査を通る。既存の port 契約試験で std・Tokio の通知も確かめる |

対照は合成した宣言と Rust ソースで実行する。試験で期待する違反とともに、実 checkout で違反が 0 件になることをブランチ CI で確認する。 [ブランチ CI の実行方法](ci-branch-run.md)
