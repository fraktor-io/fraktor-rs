# Rust ストリーム実装の比較ベンチマーク

[English](README.md) | 日本語

`fraktor-stream` を std と Tokio のワーカーで動かし、`futures` / `tokio-stream` のコンビネータ、`actix::StreamHandler` の 2 つと比較する。`benchmarks/stream-compare` は独自の Cargo ワークスペースと `Cargo.lock` を持つ。アクターを比べる [`benchmarks/actor-compare`](../actor-compare/README.ja.md) の、ストリーム版に当たる。

基準となる数値はまだ載せていない。[定期実行のワークフロー](#定期実行のワークフロー)が、参考値として計測する。

## 比較する実装

| 実装 | ストリームを動かすもの |
| --- | --- |
| `fraktor_stream_std` | `fraktor-stream-kernel`。`SystemMaterializer` で実体化し、既定ディスパッチャは `ForkJoinExecutorFactory::new(1)`。 |
| `fraktor_stream_tokio` | 同じグラフ。既定ディスパッチャの executor に `TokioDispatcherExecutorFactory` を使い、ワーカー 1 本の Tokio ランタイムで動かす。 |
| `tokio_stream_futures` | `futures-util` のコンビネータ、`tokio_stream::wrappers::ReceiverStream`、有界の `tokio::sync::mpsc` チャネル。ワーカー 1 本の Tokio ランタイムのタスクで畳み込む。 |
| `actix_stream_handler` | 同じストリームを、1 本の Arbiter 上のアクターが `actix::StreamHandler` で畳み込む。供給側のタスクも同じ Arbiter で動く。 |

ストリームを処理するワーカースレッドは、各実装で 1 本。ストリームを開始して結果を待つスレッドは、これとは別にある。

比較対象の 2 つはパイプラインのコードを共有する。違いは受け手がタスクかアクターかだけである。

### 比較しないフレームワーク

- `rxrust` は push 型の ReactiveX 実装で、`request(n)` による pull 型のバックプレッシャーを持たない。有界のバックプレッシャーや非同期境界を比べても、違うものを測ることになる。
- `riker` は更新が止まっている。`ractor`・`kameo`・`xtra` には、ストリームのグラフもバックプレッシャーの仕組みもない。`ractor`・`kameo`・`xtra` は、アクターとして [`actor-compare`](../actor-compare/README.ja.md) で比べている。

## 計測する処理

どのシナリオも、1 回の実行で source から 10,000 要素（`0..10_000`）を流す。変換、選別、畳み込みの関数は全実装で同じものを呼ぶ。

| シナリオ | 処理 | 照合 |
| --- | --- | --- |
| `linear_pipeline` | source、map（`x * 3`）、filter（偶数だけ）、fold。非同期境界なし。 | 5,000 要素が届く。チェックサムは順序に依存する。 |
| `bounded_backpressure` | 速い source、64 要素のバッファ、非同期境界の先の遅い受け手。 | 10,000 要素が届く。チェックサムは順序に依存する。 |
| `map_async` | 同時に最大 8 個の future。結果は要素の順に並ぶ。 | 10,000 要素が届く。チェックサムは順序に依存する。 |
| `map_async_unordered` | 同じ処理で、結果は完了した順に並ぶ。 | 10,000 要素が届く。チェックサムは順序に依存しない。 |
| `batch` | 速い source と遅い受け手。受け手が処理中のあいだ最大 32 要素まで集約し、その後は source を待たせる。 | 10,000 要素すべてが 313〜9,999 個の集約に入っている。チェックサムは要素全体で照合する。 |
| `conflate` | 同じ処理で、集約に上限がない。source は待たされない。 | 10,000 要素すべてが 1〜9,999 個の集約に入っている。チェックサムは要素全体で照合する。 |

要素の欠落・重複・変化、30 秒のタイムアウト、panic のどれかが起きると実行は失敗する。`batch` と `conflate` は、issue にある「batch / conflate」シナリオの 2 つの部分である。数値の意味が違うため、表を分けた。

遅い受け手は、受け取った要素または集約 1 つにつき、256 回の整数演算をする。`map_async` の future は一度だけ中断し、すぐに起こされる。そのため、数値に現れるのは演算子の管理の費用で、タイマーの時間ではない。

Criterion の 1 反復は、ストリームの実体化、10,000 要素の処理、完了までを含む。アクターシステム、Tokio ランタイム、Actix のシステムの起動と停止は含まない。`fraktor` はグラフを一度だけ組み立て、反復ごとに実体化する。

## 数値を読むときに知っておくこと

- **比較対象の集約は手書きである。** `futures` にも `tokio-stream` にも、`batch` や `conflate` に当たるものがない。代わりに、このベンチマーク用に書いたタスクが集約する。受け手に空きがあればすぐに集約を送り、なければ要素を集約に加える。`fraktor` は自身の `batch` と `conflate_with_seed` を使う。
- **`conflate` の数値は、要素あたりの費用ではない。** 数値は実行時間を 10,000 で割った値だが、受け手が働くのは集約 1 つにつき 1 回で、集約の数はスケジューリングで変わる。試しに動かしたときは、10,000 要素から `actix_stream_handler` が 7 個、ほかの実装が 127〜210 個の集約を作った。多く集約する実装ほど、受け手の仕事が減る。同じ試行で、`batch` の集約はどの実装でも 313 個か 314 個だった。
- **バッファ。** `fraktor` は island の入力バッファを、比較対象はチャネルの容量を 64 にしている。`send` で待っているタスクは要素をもう 1 つ持つ。そのため source が受け手より先に進む幅は、比較対象で最大 65、`fraktor` で 64 だった。`batch` と `conflate` の集約は、大きさ 1 のバッファを通る。
- **境界の種類が違う。** 非同期境界が分けるのは、`fraktor` では 2 つのアクター、比較対象では 2 つのタスク、またはタスクとアクターである。
- **`fraktor` の `filter`。** kernel の `filter` は `FlowWithContext` にある。そのため `linear_pipeline` は、大きさを持たない `()` 型のコンテキストを運ぶ。

## 実行

ほかの重い処理が動いていないマシンで、リポジトリのルートから実行する。

```sh
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- --test
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- '^batch/fraktor_'
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/stream-compare/Cargo.toml check licenses bans sources
```

`--test` は各ケースを 1 回ずつ実行し、結果を照合する。全ケースの計測には約 1 分かかる。1 ケースは 15 サンプル、ウォームアップ 500 ms、計測の目標は 1 秒。Criterion の出力は `benchmarks/stream-compare/target/criterion/` に入る。`STREAM_COMPARE_REVERSE=1` を前置すると、各シナリオ内で実装の実行順が逆になる。

結果は [`xtask bench-report`](../../tools/xtask/README.ja.md#ベンチマーク結果) で表にする。

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- bench-report --suite stream-compare --resource-json resource-results.json success benchmarks/stream-compare/target/criterion benchmarks/stream-compare/target/bench-report
```

実装とシナリオの一覧はそちらにもある。構成を変えるときは、両方を同じように変える。ケースに欠落・読めない出力・未知のものがあるときは、表の代わりに理由を書いて終了コード 1 で終わる。

## 定期実行のワークフロー

[`.github/workflows/bench-stream-compare.yml`](../../.github/workflows/bench-stream-compare.yml) は、UTC の日次スケジュールと `workflow_dispatch` で、このクレートのコンパイル・実行時の劣化を防ぎ、計測もする。GitHub ホストの `ubuntu-latest` だけで動き、PR やマージキューのゲートには含めない。2 つのスモークテストと依存の検査を実行し、スモークテストが両方とも成功したときは、2 つの本計測も実行する。

```sh
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- --test
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --smoke --output "$RUNNER_TEMP/resource-smoke.json"
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/stream-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --output "$RUNNER_TEMP/stream-compare/resource-results.json"
```

結果は実行ごとに実行ページへ[統計表](#統計表)で示し、`stream-compare-results` アーティファクトとして 90 日間残す。中身は表（`summary.md`）、数値（`results.json`）、`resource_compare` の出力（`resource-results.json`）、Criterion の JSON ファイル（`criterion/`）。

どの失敗でも実行は失敗する。スモークテストか Criterion のベンチマークが失敗したとき、ケースに欠落・読めない出力・未知のものがあるとき、またはメモリと CPU の結果が欠けているか不完全なときは、表もアーティファクトも出さない。依存の検査だけ、またはメモリと CPU の試行の一部だけが失敗したときは、表を出し、失敗した試行を KO として示す。

共有ランナーの数値は参考値である。ハードウェアも負荷も実行ごとに変わるため、ほかのマシンの数値とは比べない。

## 統計表

表は指標ごとに 1 つで、行は実装ごとに 1 行。Criterion の結果も、[メモリと CPU の結果](#メモリ使用量と-cpu-負荷)も同じ形である。列は Gatling の STATISTICS 表に合わせてあり、[`actor-compare`](../actor-compare/README.ja.md#統計表) と同じ。

| 列 | 定義 |
| --- | --- |
| Total | 標本の数（`N`）。Criterion のサンプル、または `resource_compare` の試行。 |
| OK・KO・% KO | 成功した標本の数、失敗した標本の数、`KO / Total * 100`。下の列は OK の標本だけから計算する。 |
| Req/s | 1 要素あたりの平均時間から求めた、source の要素の毎秒の件数。速さを持たない指標では `—`。 |
| Min・Max | 最小と最大の標本。 |
| p50・p75・p90・p95・p99 | **最も近い 2 つの順位の間を線形補間**したパーセンタイル。昇順に並べた標本の、0 から数えて `(N - 1) * p / 100` 番目の値。p50 は中央値。 |
| Mean | 算術平均。 |
| Std Dev | **標本**標準偏差（除数は `N - 1`）。母標準偏差（除数は `N`）ではない。標本が 1 つなら `—`。 |

- Criterion の表の単位は、source の 1 要素あたりのナノ秒（`ns/elem`）。1 回の実行時間を 10,000 で割った値で、小さいほど速い。p90 から Max が遅い側になる。
- Criterion の 1 サンプルは多数の実行の平均である。パーセンタイルが表すのはサンプルのばらつきで、要素 1 つごとの遅延ではない。
- 標本が `N` 個のとき、`100 * (N - 2) / (N - 1)` を超えるパーセンタイルは、最大の 2 つの標本の間に入る。Criterion の 15 サンプルでは p95 と p99、25 試行では p99 がそうなる。
- Criterion のケースは最初の失敗で止まるため、行は常に `KO = 0` になる。失敗した実行は表を出さない。

## メモリ使用量と CPU 負荷

`resource_compare` は、同じ実装とシナリオのメモリと CPU 時間を測る。ほかの処理が動いていないマシンで、リポジトリのルートから実行する。

```sh
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --smoke --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --impl fraktor_stream_std
```

| オプション | 動作 |
| --- | --- |
| なし | 実装ごとに 25 試行。1 試行は待機中の 1,000 ストリームとアイドル 200 ms。全体で 2 分ほどの見込み（1 試行の時間からの推定）。すべての表を出力し、JSON を書く。 |
| `--smoke` | 16 ストリーム、アイドル 50 ms、処理ごとに 1 バッチの試行を 5 回。数秒で終わる。計測が動くことだけを示し、数値に意味はない。 |
| `--output <path>` | JSON の書き込み先。既定は現在のディレクトリの `resource-results.json`。 |
| `--impl <name>` | 1 つの実装の 1 試行をこのプロセスで実行し、数値を標準出力の最終行に JSON で出す。 |

**分離。** 試行はすべて別のプロセスで動く。アロケータの空きリスト、スレッドプール、最大 RSS が、ほかの試行に影響しない。実装は交互に実行する。

**Criterion のベンチマークには独自のアロケータを入れない。** 割り当てを数える `#[global_allocator]` は、`resource_compare` の実行ファイルにだけ入れる。その中でも、試行はまずメモリを測り、次にカウンタを止め、実装を起動し直してから CPU 時間を測る。アロケータと CPU 時間の読み取りは、`actor-compare` のソースファイルをそのまま使う。

**失敗。** 次のどれかが起きた試行は KO になる。シナリオの照合の失敗、30 秒を超える結果待ち、いずれかのスレッドの panic、90 秒を超える試行。その試行の指標はすべて KO に数え、理由を `failures` に書く。`resource_compare` は残りの試行を終えてから終了コード 1 で終わる。

| 指標 | 定義 |
| --- | --- |
| `bytes_per_stream`・`allocs_per_stream` | 1 要素ずつ通したあと待機している `N` ストリームが保持するヒープのバイト数と割り当て数を、`N` で割った値。1 つのストリームは、64 要素のキュー、要素を観測するステージ、fold からなる。 |
| `<処理>_allocs_per_elem`・`<処理>_bytes_per_elem` | ウォームアップ後の、source の 1 要素あたりの割り当て回数と割り当てバイト数。解放されたものも含む。ストリームの実体化の分も、10,000 要素に割り振った形で含む。再割り当ては、新しい大きさの割り当て 1 回と数える。 |
| `peak_bytes` | メモリの計測中に使用中だったヒープの最大値。 |
| `post_completion_live_bytes` | 全ストリームが完了し、システム、そのスレッド、Tokio ランタイムが止まったあとも残るヒープ。一定量なら、初回に作られる静的なデータ。ストリームや要素の数とともに増えるなら、リーク。 |
| `max_rss_kib` | メモリの計測が終わった時点の、プロセスの `ru_maxrss`。Linux でも macOS でも KiB。 |
| `idle_cpu_pct` | 実体化した全ストリームが待機しているあいだの、CPU 時間を経過時間で割った値。 |
| `<処理>_cpu_pct` | `(user + sys) / wall * 100`。100% が 1 コア。 |
| `<処理>_cpu_ms_per_1m_elem` | source の 100 万要素あたりの CPU ミリ秒。 |
| `<処理>_sys_ratio_pct` | `sys / (user + sys) * 100`。 |

`<処理>` は、上の 6 つのシナリオのそれぞれ。CPU 時間は `getrusage(RUSAGE_SELF)` から取り、プロセスの全スレッドを対象とする。どの試行にも、ベンチマークと同じく、ワーカー 1 本の待機中の Tokio ランタイムが含まれる。対応する環境は 64 ビットの Linux と macOS。

## 依存バージョン

Criterion は `0.5.1`、Tokio は `1.54.1`、`tokio-stream` は `0.1.19`、`futures-util` は `0.3.34`、Actix は `0.13.6`。使用した依存の全バージョンは [Cargo.lock](Cargo.lock) にある。
