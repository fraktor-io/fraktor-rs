# Rust アクター実装の比較ベンチマーク

[English](README.md) | 日本語

fraktor-rs の classic・typed を std と Tokio のワーカーで動かし、外部 4 実装（Actix・Ractor・Kameo・Xtra）と比較する。`benchmarks/actor-compare` は独自の Cargo ワークスペースと `Cargo.lock` を持つ。

更新が止まった Bastion・Riker・Axiom は、依存に修正版の無い脆弱性が残るため比較対象から外した（#2416）。

初回実測では既定の 43 ケース（当時は Bastion・Riker・Axiom を含む）を各 5 回計測し、受信件数の不一致、送信失敗、タイムアウトは 0 件だった。fraktor の往復は 1.550〜1.960 µs、単一送信者の配送は毎秒 174.8〜203.5 万件だった。いずれも 4 構成の中央値の範囲。現在の既定は 8 実装 × 4 シナリオの 32 ケース。

## ベンチマーク方針と CI

このリポジトリはベンチマークを 2 層に分けて運用する。

- PR ごとの決定的なシングルスレッド回帰追跡は [`benchmarks/codspeed`](../codspeed/README.ja.md) に置き、[`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) が `fraktor-rs` のホットパスを CodSpeed の `simulation` モードで測る。
- マルチスレッドでのランタイム間ウォールクロック比較は `benchmarks/actor-compare` に置く。

[`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml) は、UTC の日次スケジュールと `workflow_dispatch` で `benchmarks/actor-compare` のコンパイル・実行時の劣化を防ぎ、計測もする。このワークフローは GitHub ホストの `ubuntu-latest` だけで動き、PR やマージキューのゲートには含めない。2 つの検査のあとに全ケースを計測し、続けて[メモリと CPU の計測](#メモリ使用量と-cpu-負荷)をスモークと本計測の順に実行する。

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked -- --test
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/actor-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --smoke --output "$RUNNER_TEMP/resource-smoke.json"
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --output "$RUNNER_TEMP/actor-compare/resource-results.json"
```

結果は実行ごとに実行ページへ[統計表](#統計表)で示し、`actor-compare-results` アーティファクトとして 90 日間残す。中身は表（`summary.md`）、数値（`results.json`）、`resource_compare` の出力（`resource-results.json`）、Criterion の JSON ファイル（`criterion/`）。このクレートは Criterion を `html_reports` なしでビルドするため、HTML レポートは出ない。ベンチマークが失敗したとき、ケースに欠落・読めない出力・未知のものがあるとき、またはメモリと CPU の結果が欠けているか不完全なときは、表を出さずに実行を失敗させる。メモリと CPU の試行が失敗したときも実行は失敗するが、表には KO として示す。表は [`xtask bench-report`](../../tools/xtask/README.ja.md#ベンチマーク結果) が作り、実装とシナリオの一覧もそこにある。ベンチマークの構成を変えるときは、そちらも同じように変える。

共有ランナーの数値は参考値である。ハードウェアも負荷も実行ごとに変わるため、Apple M4 Pro で手動計測した[下の表](#初回実測の中央値と範囲)とは比べない。

## 実行

ほかの重い処理が動いていないマシンで、リポジトリのルートから実行する。

```sh
scripts/bench_actor_compare.sh --locked -- --test
scripts/bench_actor_compare.sh --locked
scripts/bench_actor_compare.sh --locked -- '^ping_pong/fraktor_'
```

`--test` は各ケースの処理を 1 バッチ実行し、受信と停止を検証する。実測の Criterion 出力は `benchmarks/actor-compare/target/criterion/` に入る。`ACTOR_COMPARE_REVERSE=1` を前置すると、各シナリオ内で実装の実行順が逆になる。

## 統計表

`xtask bench-report` は、指標ごとに 1 つの表を書く。行は実装ごとに 1 行。Criterion の結果も、[メモリと CPU の結果](#メモリ使用量と-cpu-負荷)も同じ形で、`results.json` は同じ列をフィールドとして持つ。列は Gatling の STATISTICS 表に合わせている。

| 列 | フィールド | 定義 |
| --- | --- | --- |
| Total | `total` | 標本の数（`N`）。Criterion のサンプル、または `resource_compare` の試行。 |
| OK・KO | `ok`・`ko` | 成功した標本と失敗した標本の数。下の列は OK の標本だけから計算する。 |
| % KO | `ko_pct` | `KO / Total * 100`。 |
| Req/s | `req_per_s` | 1 件あたりの平均時間から求めた、毎秒の件数（往復、メッセージ、またはアクター）。速さを持たない指標では `—`（`null`）。アクターあたりのヒープと割り当て、ヒープの最大値、停止後に残るヒープ、最大 RSS、アイドル時の CPU がこれに当たる。 |
| Min・Max | `min`・`max` | 最小と最大の標本。 |
| p50・p75・p90・p95・p99 | `p50`〜`p99` | **最も近い 2 つの順位の間を線形補間**したパーセンタイル。昇順に並べた標本の、0 から数えて `(N - 1) * p / 100` 番目の値。p50 は中央値。 |
| Mean | `mean` | 算術平均。 |
| Std Dev | `stddev` | **標本**標準偏差（除数は `N - 1`）。母標準偏差（除数は `N`）ではない。標本が 1 つなら `—`。 |

Criterion もパーセンタイルと標準偏差を同じように定義している。両方のレポートは、同じソースファイル [`sample_statistics.rs`](../../tools/xtask/xtask/src/sample_statistics.rs) をコンパイルしてこれらを計算する。

- 標本が `N` 個のとき、`100 * (N - 2) / (N - 1)` を超えるパーセンタイルは、最大の 2 つの標本の間に入る。Criterion の 15 サンプルでは p95 と p99、30 試行では p99 がそうなる。
- Ping-Pong と Spawn/Stop は時間なので、p90 から Max が遅い側になる。Single Sender と 4 Senders（M msg/s）は大きいほど速いので、p90 から Max が速い側、Min が最も遅い標本になる。
- Criterion の 1 サンプルは多数のバッチの平均である。パーセンタイルが表すのはサンプルのばらつきで、メッセージ 1 件ごとの遅延ではない。
- 配送の表の Mean は毎秒の件数の平均。Req/s は平均時間から求めるため、少し小さくなる。
- Criterion のケースは最初の失敗で止まるため、行は常に `KO = 0` になる。失敗した実行は表を出さない。
- `results.json` の Criterion の部分にある `median`・`low`・`high` は、Criterion による中央値の推定値と、その 95% 信頼区間。

## メモリ使用量と CPU 負荷

`resource_compare` は、同じ 8 実装のメモリと CPU 時間を、ベンチマークと同じバックエンドとシナリオで測る。ほかの処理が動いていないマシンで、リポジトリのルートから実行する。

```sh
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --smoke --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --impl actix
```

| オプション | 動作 |
| --- | --- |
| なし | 実装ごとに 30 試行。1 試行は 1,000 アクターとアイドル 200 ms。全体で 2〜3 分ほどかかる。すべての表を出力し、JSON を書く。 |
| `--smoke` | 16 アクター、アイドル 50 ms、処理ごとに 1 バッチの試行を 5 回。数秒で終わる。計測が動くことだけを示し、数値に意味はない。 |
| `--output <path>` | JSON の書き込み先。既定は現在のディレクトリの `resource-results.json`。 |
| `--impl <name>` | 1 つの実装の 1 試行をこのプロセスで実行し、数値を標準出力の最終行に JSON で出す。 |

`xtask bench-report --resource-json <path>` で、結果を `summary.md` と `results.json` に加える。

**分離。** 試行はすべて別のプロセスで動く。アロケータの空きリスト、スレッドプール、最大 RSS が、ほかの試行に影響しない。実装は交互に実行するので、マシンの負荷の変化が 1 つの実装だけに偏ることもない。

**Criterion のベンチマークには独自のアロケータを入れない。** 数えるには、割り当てのたびに共有キャッシュライン上のアトミック操作が要り、割り当ての多い実装ほど遅くなる。そのため、数える `#[global_allocator]` は `resource_compare` の実行ファイルにだけ入れる。その中でも、試行はまずメモリを測り、次にカウンタを止め、実装を起動し直してから CPU 時間を測る。

**失敗。** 次のどれかが起きた試行は KO になる。送信の失敗、受信件数やチェックサムの不一致、30 秒を超える応答待ち、アクターやシステムが停止しないこと、いずれかのスレッドの panic、90 秒を超える試行。その試行の指標はすべて KO に数え、理由を `failures` に書く。`resource_compare` は残りの試行を終えてから終了コード 1 で終わる。

| 指標 | 定義 |
| --- | --- |
| `bytes_per_actor`・`allocs_per_actor` | 1 件ずつ応答したあと待機している `N` アクターが保持するヒープのバイト数と割り当て数を、`N` で割った値。ベンチマーク側のアクター状態と送信用のハンドルを含む。これは全実装で同じ。 |
| `<処理>_allocs_per_msg`・`<処理>_bytes_per_msg` | ウォームアップ後の、1 件あたりの割り当て回数と割り当てバイト数。解放されたものも含む。対象は `ping_pong` と `tell_throughput`。再割り当ては、新しい大きさの割り当て 1 回と数える。 |
| `peak_bytes` | メモリの計測中に使用中だったヒープの最大値。送信側が受信側よりどれだけ先に進むかで変わる。 |
| `post_stop_live_bytes` | システム、そのスレッド、Tokio ランタイムが止まったあとも残るヒープ。一定量なら、初回に作られる静的なデータ。アクターやメッセージの数とともに増えるなら、リーク。 |
| `max_rss_kib` | メモリの計測が終わった時点の、プロセスの `ru_maxrss`。Linux でも macOS でも KiB。 |
| `idle_cpu_pct` | 全アクターが待機しているあいだの、CPU 時間を経過時間で割った値。ビジーウェイトや不要な起床が現れる。 |
| `<処理>_cpu_pct` | `(user + sys) / wall * 100`。対象は `ping_pong`・`tell_throughput`・`mpsc_contention`。100% が 1 コア。 |
| `<処理>_cpu_ms_per_1m_msg` | 100 万件あたりの CPU ミリ秒。 |
| `<処理>_sys_ratio_pct` | `sys / (user + sys) * 100`。スレッドの待機や起床など、カーネルで使った時間が現れる。 |

`fraktor_*` の待機中の CPU 負荷（[Linux での計測](https://github.com/fraktor-io/fraktor-rs/actions/runs/52061670993)で p50 が 0.12%、p95 が最大 0.22%）は、Apache Pekko v2.0.0 の既定である 10 ms の scheduler tick（`LightArrayRevolverScheduler.scala:331-338`、`reference.conf:948` の `tick-duration = 10ms`）によるもので、`pekko-actor` 2.0.0 と同じく 1 本の scheduler スレッドが毎秒 100 回起き、ワーカースレッドは起きない。

Ping-Pong の 1 往復は 2 件と数える。CPU 時間は `getrusage(RUSAGE_SELF)` から取り、送信側を含むプロセスの全スレッドを対象とする。割り当ての指標の Req/s は、CPU の計測での同じ処理の速さ。どの試行にも、ベンチマークと同じく、ワーカー 1 本の待機中の Tokio ランタイムが含まれる。Linux は CPU 時間を `user` と `sys` にクロックティックの標本で分けることがあり、その場合、短い 1 試行のカーネルの割合は粗い値になる。対応する環境は 64 ビットの Linux と macOS。

## 計測する処理

| シナリオ | 1 バッチの処理と完了条件 |
| --- | --- |
| `ping_pong` | 2 アクターのメールボックスを通る 1,000 往復。常に 1 往復だけ進行中にして、両方の受信件数とチェックサムを照合する。 |
| `tell_throughput` | 計測スレッドから 1 アクターへ 10,000 件。受信側が 10,000 件を処理して通知するまで待つ。 |
| `mpsc_contention` | 待機している 4 OS スレッドをバリアで揃え、1 アクターへ各 2,500 件。全送信と全受信の完了まで待つ。 |
| `spawn_lifecycle` | 1,000 アクターを生成し、それぞれに 1 件送る。アクター ID と応答内容を照合し、全アクターの停止と状態の破棄を待つ。 |

すべてのケースで送信データと完了結果を `criterion::black_box` に渡す。送信 API が返す失敗、30 秒の応答タイムアウト、受信件数や値の不一致で実行が失敗する。配送の 2 ケースは受信件数とチェックサムを照合する。Xtra 0.6.0 は同じ優先度のメッセージも処理順が入れ替わるため、受信側が全件を数え終わってから完了を通知する。

アクターシステムとワーカープールの起動・終了、最初の 3 シナリオのアクター生成・終了、MPSC の送信スレッド生成は計測区間の外に置く。`spawn_lifecycle` の計測はアクター状態の破棄までで、システム全体の停止は区間外に置く。

## スレッドの数を変えた比較

`ACTOR_COMPARE_THREADS` にスレッドの数をカンマで区切って渡すと、既定の 32 ケースの後に、下の表のシナリオを `<シナリオ>/<実装>/<スレッドの数>` として測る。渡さなければ走らない。`ACTOR_COMPARE_REVERSE=1` では、実装の順とスレッドの数の順が両方逆になる。

```sh
ACTOR_COMPARE_THREADS=1,2,4,8 scripts/bench_actor_compare.sh --locked -- '_threads/'
```

| シナリオ | 1 回の処理と完了条件 |
| --- | --- |
| `ping_pong_threads`・`mpsc_contention_threads` | `ping_pong`・`mpsc_contention` と同じ。同時に動けるアクターは多くて 2 つ。 |
| `ping_pong_64_pairs_threads` | 64 組のアクターが、それぞれ 300 往復を同時に行う。すべての組で、両方の受信数とチェックサムを確かめる。 |
| `burst_<A>_actors_<T>us_threads` | 測る側のスレッドが、待っている `A` 個のアクターに `T` µs の計算を 1 つずつ渡し、全員の返事を待つ。組み合わせは、20 µs が 8・16・64 個、100 µs が 8・16 個、計算なしが 64 個。executor がスレッドを起こす速さが出る。 |

シナリオは選べる。8 スレッドで 8 個のアクターに渡す場合は次のとおり。

```sh
ACTOR_COMPARE_THREADS=8 scripts/bench_actor_compare.sh --locked -- '^burst_8_actors_'
```

「同じスレッドの数」は、アクターを処理するスレッドの数とし、実装ごとに次の設定に当てた。スレッドの数が 1 のときは、各実装とも既定のケースと同じ構成になる。

| 実装 | スレッドの数 N に当てた設定 | 根拠 |
| --- | --- | --- |
| `fraktor_classic_std`・`fraktor_typed_std` | 既定ディスパッチャの `ForkJoinExecutorFactory::new(N)` | std の既定ディスパッチャが使う executor のスレッドの数そのもの。 |
| `fraktor_classic_thread_pool` | 既定ディスパッチャの `ThreadPoolExecutorFactory::new(N)` | [#118](https://github.com/fraktor-io/fraktor-rs/issues/118) より前に既定ディスパッチャを動かしていた、列が1本のプール。1回の実行の中で比べるため。 |
| `fraktor_classic_tokio` | ワーカー N 本の Tokio ランタイムで `TokioDispatcherExecutorFactory` を使う | 同じ fraktor を、1 つのキューを共有する N 個の長命な Tokio タスクで動かす。 |
| `actix` | Arbiter を N 本（1 本目はシステムのもの）作り、アクターを生成順に順番に配る | Arbiter は 1 スレッドのイベントループで、アクターは生成した Arbiter から動かない。Actix で N 本のスレッドを使う手はこれになる。`ping_pong` の 2 アクターは、N が 2 以上なら別のスレッドに載る。`mpsc_contention` の受け手は 1 つなので、N を変えても 1 本で動く。 |
| `ractor` | ワーカー N 本の Tokio ランタイム | Ractor のアクターは Tokio のタスクで、ランタイムのワーカーで動く。 |

Kameo・Xtra と fraktor typed の Tokio の構成は、このシナリオに入れていない。

## 実行条件と依存バージョン

Cargo の `bench` プロファイルで最適化し、スタックのサンプリング用に行番号情報を残す。アクターを処理するワーカーは各実装で 1 本。MPSC の送信側だけ 4 本に増やす。

| 実装 | バージョン | ワーカーとメールボックス |
| --- | --- | --- |
| fraktor classic・typed std | `0.0.0`、本体 `874f3feeb` | `ThreadPoolExecutorFactory`。既定の非有界メールボックス、1 turn 最大 5 件。 |
| fraktor classic・typed Tokio | 同上 | 既定ディスパッチャの executor に `TokioDispatcherExecutorFactory` を使用。同じメールボックスと turn 上限。両構成でシステムの境界は std の `ChannelBoundary`。 |
| Actix | `0.13.6` | 1 Arbiter。`try_send`、有界メールボックス。 |
| Ractor | `0.16.6` | Tokio のワーカー 1 本。`cast`、非有界。 |
| Kameo | `0.22.2` | Tokio のワーカー 1 本。`tell().try_send()`、非有界。 |
| Xtra | `0.6.0` | Tokio のワーカー 1 本。非有界の優先度キューで `send().detach()` をキューへの受け入れまでポーリング。 |

Actix のキュー上限は、配送の 2 ケースで 16,384 件、往復と生成・停止で 16 件。いずれもシナリオが同時に送る最大件数を上回る。fraktor は既定のディスパッチャでメールボックスを処理する。Actix は Arbiter 上でまとめてアクターを作り、fraktor は guardian に生成を依頼する。各実装のスケジューラ、管理メッセージ、アクター登録の費用は測定値に含まれる。

Criterion は `0.5.1`、Tokio は `1.54.1`。使用した依存の全バージョンは [Cargo.lock](Cargo.lock) にある。

## 初回実測の中央値と範囲

括弧内は 5 回の実行で得た中央値の最小値と最大値。Criterion は各回 15 サンプルについて、経過時間をバッチ実行数で割った値の中央値を求める。往復と生成・停止は、その中央値を 1 バッチの件数で割った。配送は 10,000 件を処理する時間から毎秒の件数を計算した。

| 実装 | 往復 µs/往復 | 単一送信 百万件/秒 | 4 送信者 百万件/秒 | 生成・停止 µs/アクター |
| --- | ---: | ---: | ---: | ---: |
| `fraktor_classic_std` | 1.550 (1.521〜1.613) | 2.035 (1.842〜2.152) | 1.365 (1.262〜1.460) | 9.583 (9.425〜10.172) |
| `fraktor_typed_std` | 1.748 (1.645〜1.777) | 1.792 (1.734〜1.910) | 1.323 (1.209〜1.416) | 11.254 (11.120〜12.010) |
| `fraktor_classic_tokio` | 1.660 (1.608〜1.993) | 1.971 (1.855〜2.079) | 1.321 (1.218〜1.437) | 10.244 (9.870〜11.619) |
| `fraktor_typed_tokio` | 1.960 (1.877〜2.056) | 1.748 (1.547〜1.932) | 1.320 (1.230〜1.413) | 12.401 (11.579〜13.342) |
| `actix` | 0.169 (0.162〜0.276) | 4.783 (4.484〜6.313) | 3.514 (3.317〜3.813) | 0.711 (0.646〜0.802) |
| `ractor` | 0.285 (0.284〜0.348) | 6.501 (5.155〜6.637) | 3.807 (3.392〜4.010) | 1.666 (1.538〜2.518) |
| `kameo` | 0.373 (0.358〜0.423) | 4.739 (4.375〜5.326) | 3.462 (3.190〜3.886) | 1.854 (1.678〜2.805) |
| `xtra` | 0.313 (0.308〜0.371) | 3.700 (3.290〜4.515) | 3.728 (3.530〜3.894) | 1.092 (0.895〜1.646) |

2026-12-10 17:30〜17:37 JST に、Apple M4 Pro の `Mac16,11` で実測した。`uname -m` は `arm64`、`nproc` は 14。内訳は性能コア 10、効率コア 4。メモリは 64 GiB、macOS は 27.2.1。`rustc` は `1.100.0 (0ef1bc386 2026-11-09)`、ホストは `aarch64-apple-darwin`。

`uptime` の load average は開始時が `13.80, 14.85, 17.59`、終了時が `14.66, 14.89, 16.57`。実行前後に記録した 1 分平均は 12.51〜18.02。マシンを共有していたため、`heavy-queue run --exclusive -- cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml` を 5 回実行し、偶数回は実装順を反転した。各ケースは 500 ms ウォームアップし、計測目標を 1 秒にした。Criterion は 15 サンプルに必要な時間が目標を超えるケースも計測した。

## Linux でのプロファイル

[`.github/workflows/profile-actor-compare.yml`](../../.github/workflows/profile-actor-compare.yml) は、`fraktor_classic_std` の単一送信（`tell_throughput`）と往復（`ping_pong`）を `ubuntu-latest` でプロファイルする。起動は手動（`workflow_dispatch`）だけ。中で動くスクリプトは、`perf` と `jq` のある Linux マシンならどこでも使える。

```sh
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
sudo mount -o "remount,mode=0750,gid=$(id -g)" /sys/kernel/tracing
scripts/profile_actor_compare.sh both 15 /tmp/actor-compare-profile
```

スクリプトは、ベンチマークのコードを変えずに、フレームポインターを付けてビルドしたバイナリを実行する。そのため、1 操作あたりの時間は日次の表とわずかに違うことがある。1 操作あたりの CPU 時間・コンテキストスイッチの回数・`perf stat` のカウンタ、CPU 時間を使う関数（`cpu-clock` のサンプル）、スレッドが待ちに入る関数（全コンテキストスイッチの記録）を報告する。出力ディレクトリには、フレームグラフのツールで読める折り畳んだスタック（`cpu.folded`、`blocked-count.folded`、`blocked-ns.folded`、`tracepoints.folded`）も残る。カーネルが割り込みを止めている間に時刻が来た `cpu-clock` のサンプルは、割り込みを再開した場所に数えられる。カーネル関数の値は目安として読む。

レポートのうち次の 2 つは、マシンによって出ないことがある。出なくても実行は失敗しない。

| 内容 | 必要なもの | 無いとき |
| --- | --- | --- |
| 1 操作あたりの `cycles`、`instructions`、`cache-misses`、`LLC-load-misses`、`branch-misses`（[読み方](#ハードウェアカウンタperf-stat)） | ハードウェアカウンタ。仮想マシンには無いことが多い | その行に `not supported` と出る。 |
| 種類別・関数別の futex 呼び出しとコンテキストスイッチ（`syscalls:sys_enter_futex`、`sched:sched_switch`） | `/sys/kernel/tracing` の読み取り権限。上の 2 つ目のコマンドで付く | 2 つの表の代わりに 1 文が出る。待ち時間の表は `context-switches` ソフトウェアイベントを使うので、そのまま残る。 |

futex の表には両側が出る。`WAIT` は眠ろうとするスレッド、`WAKE` は他のスレッドを起こすスレッドの呼び出し。`WAIT` が `switched out, asleep` よりずっと多ければ、眠る前に終わった待ちが多い。

ワークフローは続けて、同じシナリオで全 8 実装の [`dhat_compare`](#割り当ての呼び出しスタックdhat_compare) を実行し、割り当ての多い場所を実行ページに加える。`actor-compare-profile-results` アーティファクトには、スクリプトの出力ディレクトリと、`dhat/` に `dhat-heap-*.json`・`summary.md`・`results.json` が入り、30 日間残る。2 つの部分は互いに依存しない。片方が失敗しても、もう片方は結果を出し、実行は失敗になる。

## 追加計測で見た制限要因

往復・単一送信・4 送信者の各シナリオから 1 ケースを選び、上の集計とは別に `--profile-time 5` で実行した。macOS の `sample` で 3 秒間、1 ms 間隔でスタックを採取した。

| ケース | スタックで確認した処理 |
| --- | --- |
| 往復、fraktor classic std | 1 本のワーカーで両アクターを順に実行する。1,731 スタック中 693 に `MailboxRun::run` が現れた。`SharedTables::invoke` に加え、次のターンを登録する処理とロック操作に時間を使っていた。 |
| 単一送信、fraktor typed Tokio | 送信側のメールボックスへの追加と、ワーカーの `MailboxRun::run` が同時に動く。`SpinRawLock::lock` と `try_lock` が上位に現れた。中央値の毎秒 174.8 万件は、10,000 件を処理する約 5.72 ms に相当する。 |
| 4 送信者、Xtra | `__psynch_mutexwait` が送信側のスタックに現れた。キューの同じロックを複数の送信者と受信側が取り合い、4 本で送っても単一送信の中央値と同程度だった。 |

fraktor の std と Tokio は、単一送信と 4 送信者で範囲が重なった。結果はローカルの短いメッセージと、各表のワーカー・キュー設定での比較を表す。別の並列度やアプリケーションの処理を加えた場合の差は未計測。

## 手元でのボトルネック調査（`dhat`・`samply`・`perf stat`）

上の表は、各実装の速さと割り当ての量を示す。ここで挙げるツールは、時間と割り当てがどこから来るかを示す。どのコマンドも、リポジトリのルートから実行する。

| 知りたいこと | ツール | プラットフォーム |
| --- | --- | --- |
| どの呼び出しスタックが割り当て、どれがメモリを残すか | `dhat_compare` と `xtask dhat-report` | Linux、macOS |
| どの関数が CPU 時間を使うか | `samply` | Linux、macOS |
| キャッシュミス、分岐予測ミス、コンテキストスイッチが実行を制限しているか | `perf stat` | Linux |

### 割り当ての呼び出しスタック（`dhat_compare`）

```sh
cargo run --profile bench --locked --manifest-path benchmarks/actor-compare/Cargo.toml --features dhat-heap --bin dhat_compare -- --output-dir benchmarks/actor-compare/target/dhat
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- dhat-report benchmarks/actor-compare/target/dhat-report benchmarks/actor-compare/target/dhat
```

1 つ目のコマンドは、実装とシナリオの組ごとに `dhat-heap-<impl>-<scenario>.json` を 1 つ書く。2 つ目は、割り当てたバイト数の多い呼び出しスタックと、残したバイト数の多い呼び出しスタックを出力し、最初に渡したディレクトリの `summary.md` と `results.json` に書く。プロファイルの全体を見るときは、JSON を [dhat のビューア](https://nnethercote.github.io/dh_view/dh_view.html)で開く。

| `dhat_compare` のオプション | 動作 |
| --- | --- |
| `--impl <name>` | 8 実装のうち 1 つを調べる。既定は `all`。 |
| `--scenario <name>` | `ping_pong`、`single_sender`（`tell_throughput`）、`four_senders`（`mpsc_contention`）、または既定の `all`。 |
| `--smoke` | 10 バッチの代わりに 1 バッチだけ実行する。プロファイルが取れることを示す。 |
| `--output-dir <dir>` | プロファイルの書き込み先。既定は現在のディレクトリの `dhat-results`。 |

- `--profile bench` は `--release` と同じ最適化に行番号を加える。`--release` では呼び出しスタックに関数名しか出ず、インライン化された関数も抜ける。
- プロファイルは 1 つずつ別のプロセスで取り、実装の起動、すべてのバッチ、完全な停止までを含む。終了時のバイト数は、停止した実装が残したもの。遅延生成の静的データも含まれる。
- 失敗の条件は `resource_compare` と同じで、上限はプロファイルごとに 300 秒。メッセージの件数やチェックサムの誤り、応答の遅れ、いずれかのスレッドの panic で失敗する。失敗した実行は `.json` を残さない。
- dhat は割り当てのたびにスタックをたどるので、実行は何倍も遅くなる。使えるのは回数と大きさで、時間は使えない。送信側が受信側をどれだけ先行するかも変わり、それに応じてピーク時のバイト数も変わる。
- dhat は `dhat-heap` フィーチャーの陰にある任意の依存で、そのアロケータを組み込むのは `dhat_compare` だけ。Criterion のベンチマークと `resource_compare` にはリンクされない。

### CPU 上のフレームグラフ（`samply`）

`samply`（`cargo install --locked samply`）は、全スレッドのスタックを採取し、Firefox Profiler で開く。`cargo` ではなく、ベンチマークの実行ファイルを直接調べる。

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked --no-run
samply record <path> --bench --profile-time 5 '^ping_pong/fraktor_classic_std$'
```

1 つ目のコマンドが実行ファイルのパスを出力するので、`<path>` をそれに置き換える。`--profile-time 5` は、Criterion の分析をせずに、ケースを 5 秒間繰り返す。Linux の `samply` には、`kernel.perf_event_paranoid` が 1 以下であることが要る。

### ハードウェアカウンタ（`perf stat`）

```sh
perf stat -e cycles,instructions,cache-misses,branch-misses,context-switches,cpu-migrations -- <path> --bench --profile-time 5 '^mpsc_contention/fraktor_classic_std$'
```

| カウンタ | 値が大きいときに考えられること |
| --- | --- |
| `instructions` / `cycles` | およそ 1 を下回るなら、コアは待っている。多くはメモリ待ち。大きいなら、処理そのものが費用になっている。 |
| `cache-misses` | コア間を行き来するデータ（取り合うロック、false sharing）や、キャッシュに収まらないデータ。 |
| `branch-misses` | 予測しにくい分岐。 |
| `context-switches` | 頻繁に眠っては起きるスレッド。 |
| `cpu-migrations` | カーネルがコア間で移すスレッド。温まったキャッシュを失う。 |

同じケースについて、2 つの実装か 2 つのコミットのカウンタを比べ、こなした仕事の量で割る。速い実行ほど、同じ 5 秒で多くのバッチを終える。ホスト型の CI ランナーを含む多くの仮想マシンはハードウェアカウンタを提供せず、`<not supported>` と表示する。macOS に `perf` はない。
