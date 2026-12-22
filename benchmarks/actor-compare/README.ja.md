# Rust アクター実装の比較ベンチマーク

[English](README.md) | 日本語

fraktor-rs の classic・typed を std と Tokio のワーカーで動かし、外部 4 実装（Actix・Ractor・Kameo・Xtra）と比較する。`benchmarks/actor-compare` は独自の Cargo ワークスペースと `Cargo.lock` を持つ。

更新が止まった Bastion・Riker・Axiom は、依存に修正版の無い脆弱性が残るため比較対象から外した（#2416）。

初回実測では既定の 43 ケース（当時は Bastion・Riker・Axiom を含む）を各 5 回計測し、受信件数の不一致、送信失敗、タイムアウトは 0 件だった。fraktor の往復は 1.550〜1.960 µs、単一送信者の配送は毎秒 174.8〜203.5 万件だった。いずれも 4 構成の中央値の範囲。現在の既定は 8 実装 × 4 シナリオの 32 ケース。

## ベンチマーク方針と CI

このリポジトリはベンチマークを 2 層に分けて運用する。

- PR ごとの決定的なシングルスレッド回帰追跡は [`benchmarks/codspeed`](../codspeed/README.ja.md) に置き、[`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) が `fraktor-rs` のホットパスを CodSpeed の `simulation` モードで測る。
- マルチスレッドでのランタイム間ウォールクロック比較は `benchmarks/actor-compare` に置く。

[`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml) は、UTC の日次スケジュールと `workflow_dispatch` で `benchmarks/actor-compare` のコンパイル・実行時の劣化を防ぎ、計測もする。このワークフローは GitHub ホストの `ubuntu-latest` だけで動き、PR やマージキューのゲートには含めない。2 つの検査のあとに全ケースを計測する。

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked -- --test
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/actor-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked
```

結果は実行ごとに実行ページへ表で示し、`actor-compare-results` アーティファクトとして 90 日間残す。中身は表（`summary.md`）、数値（`results.json`）、Criterion の JSON ファイル（`criterion/`）。このクレートは Criterion を `html_reports` なしでビルドするため、HTML レポートは出ない。ベンチマークが失敗したとき、またはケースに欠落・読めない出力・未知のものがあるときは、表を出さずに実行を失敗させる。表は [`xtask bench-report`](../../tools/xtask/README.ja.md#ベンチマーク結果) が作り、実装とシナリオの一覧もそこにある。ベンチマークの構成を変えるときは、そちらも同じように変える。

共有ランナーの数値は参考値である。ハードウェアも負荷も実行ごとに変わるため、Apple M4 Pro で手動計測した[下の表](#初回実測の中央値と範囲)とは比べない。

## 実行

ほかの重い処理が動いていないマシンで、リポジトリのルートから実行する。

```sh
scripts/bench_actor_compare.sh --locked -- --test
scripts/bench_actor_compare.sh --locked
scripts/bench_actor_compare.sh --locked -- '^ping_pong/fraktor_'
```

`--test` は各ケースの処理を 1 バッチ実行し、受信と停止を検証する。実測の Criterion 出力は `benchmarks/actor-compare/target/criterion/` に入る。`ACTOR_COMPARE_REVERSE=1` を前置すると、各シナリオ内で実装の実行順が逆になる。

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
| `fraktor_classic_tokio` | ワーカー N 本の Tokio ランタイムに `TokioSpawner` をつなぐ | 同じ fraktor を、Tokio のスケジューラで動かす。ワーカーのスレッドからの `spawn` は、そのワーカーの LIFO の枠に入る。 |
| `actix` | Arbiter を N 本（1 本目はシステムのもの）作り、アクターを生成順に順番に配る | Arbiter は 1 スレッドのイベントループで、アクターは生成した Arbiter から動かない。Actix で N 本のスレッドを使う手はこれになる。`ping_pong` の 2 アクターは、N が 2 以上なら別のスレッドに載る。`mpsc_contention` の受け手は 1 つなので、N を変えても 1 本で動く。 |
| `ractor` | ワーカー N 本の Tokio ランタイム | Ractor のアクターは Tokio のタスクで、ランタイムのワーカーで動く。 |

Kameo・Xtra と fraktor typed の Tokio の構成は、このシナリオに入れていない。

## 実行条件と依存バージョン

Cargo の `bench` プロファイルで最適化し、スタックのサンプリング用に行番号情報を残す。アクターを処理するワーカーは各実装で 1 本。MPSC の送信側だけ 4 本に増やす。

| 実装 | バージョン | ワーカーとメールボックス |
| --- | --- | --- |
| fraktor classic・typed std | `0.0.0`、本体 `874f3feeb` | `ThreadPoolExecutorFactory`。既定の非有界メールボックス、1 turn 最大 5 件。 |
| fraktor classic・typed Tokio | 同上 | `TokioSpawner` を既定ディスパッチャの executor に接続。同じメールボックスと turn 上限。両構成でシステムの境界は std の `ChannelBoundary`。 |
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

## 追加計測で見た制限要因

往復・単一送信・4 送信者の各シナリオから 1 ケースを選び、上の集計とは別に `--profile-time 5` で実行した。macOS の `sample` で 3 秒間、1 ms 間隔でスタックを採取した。

| ケース | スタックで確認した処理 |
| --- | --- |
| 往復、fraktor classic std | 1 本のワーカーで両アクターを順に実行する。1,731 スタック中 693 に `MailboxRun::run` が現れた。`SharedTables::invoke` に加え、次のターンを登録する処理とロック操作に時間を使っていた。 |
| 単一送信、fraktor typed Tokio | 送信側のメールボックスへの追加と、ワーカーの `MailboxRun::run` が同時に動く。`SpinRawLock::lock` と `try_lock` が上位に現れた。中央値の毎秒 174.8 万件は、10,000 件を処理する約 5.72 ms に相当する。 |
| 4 送信者、Xtra | `__psynch_mutexwait` が送信側のスタックに現れた。キューの同じロックを複数の送信者と受信側が取り合い、4 本で送っても単一送信の中央値と同程度だった。 |

fraktor の std と Tokio は、単一送信と 4 送信者で範囲が重なった。結果はローカルの短いメッセージと、各表のワーカー・キュー設定での比較を表す。別の並列度やアプリケーションの処理を加えた場合の差は未計測。
