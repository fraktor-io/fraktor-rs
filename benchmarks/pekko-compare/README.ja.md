# fraktor-rs と比べるための JVM 上の Apache Pekko

[English](README.md) | 日本語

[`benchmarks/actor-compare`](../actor-compare/README.ja.md) の既定の 4 シナリオを、Apache Pekko v2.0.0 の classic アクターで動かします（#4187）。Scala 3 と sbt で書いた計測ハーネスで、Rust のベンチマークと同じ仕事をし、同じ検査をします。

このディレクトリにあるのは JVM 側だけです。ここの数値を `benchmarks/actor-compare` の数値と並べないでください。別の実行で測った値であり、そちらの暖機は JVM には短すぎます。1 回の実行で両方を測る道具は、#4187 で追加する予定です。

## 実行方法

JDK 25（基準は Eclipse Temurin）と `sbt` が必要です。このディレクトリで実行します。

```sh
export JAVA_HOME=/path/to/jdk-25
sbt --server --java-home "$JAVA_HOME" dependencyAuditCheck
sbt --server --java-home "$JAVA_HOME" test
```

`--server` を付けると、sbt がそのプロセスの中で動き、終了後に sbt のサーバーが残りません。`test` は、結果がキャッシュにあるテストスイートを省きます。すべて動かすには `testFull` を使います。

シナリオを 1 つ測るには、クラスパスを書き出してから JVM を直接起動します。引数は `ping_pong`、`tell_throughput`、`mpsc_contention`、`spawn_lifecycle`、`resources` のどれかです。

```sh
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xms2g -Xmx2g \
  -cp "$(cat target/runtime.classpath)" fraktor.bench.pekko.Main ping_pong
```

名前の前に `--smoke` を付けると、1 回の試行が約 1 秒で終わります。シナリオが動くことだけを確かめるもので、数値に意味はありません。失敗した試行は、理由を標準エラーに出し、終了コード 1 を返します。計測は、ほかに重い処理が動いていないマシンで行ってください。

## 測るもの

[`Scenarios.scala`](src/main/scala/fraktor/bench/pekko/Scenarios.scala) は、[`benchmarks/actor-compare`](../actor-compare/README.ja.md) のシナリオを、同じメッセージ数、送信スレッド数、検査で実装します。

| シナリオ | 1 バッチの仕事 |
| --- | --- |
| `ping_pong` | 2 アクター間で 1,000 往復。同時に飛ぶのは 1 往復 |
| `tell_throughput` | 1 スレッドから 1 アクターへ 10,000 通 |
| `mpsc_contention` | 4 スレッドのそれぞれから 1 アクターへ 2,500 通 |
| `spawn_lifecycle` | 1,000 個のアクターを作り、それぞれ 1 通に応答させて止める |

設定は、そのベンチマークの `fraktor_classic_std` に合わせています。

| 設定 | `fraktor_classic_std` | `pekko_classic_jvm` |
| --- | --- | --- |
| アクターを動かすスレッド | `ForkJoinExecutorFactory::new(1)` | `parallelism-min = parallelism-max = 1` の `fork-join-executor` |
| 1 回の順番で処理するメッセージ数 | `Throughput::new(5)` | `throughput = 5` |
| メールボックス | 既定（上限なし） | 既定（上限なし） |
| 送信元 | `no_sender()` | `ActorRef.noSender` |
| アクターの監督 | stopping strategy | stopping strategy |

どちらも、送信のたびに不変のメッセージを新しく作ります。

**仕事をしたことを検査します。** 各アクターは受け取った数を数え、値を合計します。バッチごとに、両方を期待値と比べます。メッセージが失われたとき、値が違うとき、応答に 30 秒を超えたとき、Pekko が dead letter を報告したとき(終了時にメールボックスへ残っていたメッセージも含みます)は、その試行が失敗します。合計を使うので、コンパイラーが仕事を取り除くこともできません。テストでは、1 通を捨てるアクター、値を読まずに数だけ数えるアクター、応答しないアクターでシナリオを動かし、それぞれに対応するエラーになることを確かめます。

**暖機。** どの試行も、最初の標本の前に 1,000 バッチを実行します。JVM はその後、次の条件をすべて満たすまで続けます。少なくとも 10 秒かかります。

- 直近の 1 秒の窓 5 個で、スループットの最大と最小の差が中央値の 5% 以内である。
- その間に JIT コンパイラーが動いていた時間が 1% 以下である。
- その間に、ガベージコレクション後の使用ヒープが 5% を超えて増えていない。この 5 個の窓でコレクションが 2 回に満たなければ、比べるものがないため、この条件は適用しない。

120 秒たっても条件を満たさない JVM は、その試行を失敗とします。暖まっていない状態では測りません。

**停滞。** 進んでいる限り、試行に決まった時間制限はありません。バッチもほかの段階も 90 秒間 1 つも終わらなければ、プロセスは停滞を報告し、終了コード 1 で終わります。

**1 つの試行に 1 つのプロセス。** 1 つの試行は 1 つのシナリオだけを動かし、500 バッチの標本を 15 個取ります。こうすると、あるシナリオが別のシナリオの JIT コンパイラーやヒープに影響しません。`resources` は、シナリオの代わりにメモリーと待機中の CPU を測る試行です。少数のバッチを実行したあと、待機中のアクターを 1,000 個置いたまま 1 秒待ち、続く 200 ms の CPU 時間を読みます。ヒープを固定すると結果がその大きさで決まるため、`-Xms` と `-Xmx` を付けずに実行してください。

## 出力

試行は、標準出力の最後の行に JSON オブジェクトを 1 つ出します。

| 項目 | 内容 |
| --- | --- |
| `implementation` | `pekko_classic_jvm` |
| `trial` | シナリオの名前、または `resources`。 |
| `samples_ns` | 標本ごとの、1 バッチの平均時間（ナノ秒）。`resources` では空。 |
| シナリオの `figures` | `measured_batches`。全標本を通した `wall_ns`、`cpu_user_ns`、`cpu_system_ns`。暖機の判定に使った `warm_up_windows` と `warm_up_ms`。標本を取っている間の `gc_count`、`gc_time_ms`、`jit_time_ms`。 |
| `resources` の `figures` | `held_actors`、`idle_cpu_pct`、`max_rss_kib`。 |
| `jvm` | JVM の版、提供元、ガベージコレクター。 |

1 標本は 500 バッチの平均です。標本はバッチどうしのばらつきを表し、**メッセージ 1 通ごとの遅延ではありません**。CPU 時間と RSS は、`benchmarks/actor-compare` と同じく `getrusage(RUSAGE_SELF)` で取ります。プロセスの全スレッドを含むので、ガベージコレクターと JIT コンパイラーの分も入ります。

## 依存とライセンス

計測ハーネスは、このベンチマークのために書いたものです。GPL で配布される JMH は使わず、そのコードや設計も参照していません。シナリオはこのリポジトリのもので、Pekko の使い方は Apache Pekko v2.0.0 のソースと文書に基づきます。

Scala 3.9 は、Apache Pekko v2.0.0 が自身のテストを動かしている最新の LTS 系列です。Pekko の成果物は Scala 3.3.9 で公開されており、3.9 はそのライブラリーを利用できます。

[`dependencies.lock`](dependencies.lock) は、ビルドが解決するすべての成果物の一覧です。Scala コンパイラーとその道具も含み、版、SHA-256、SPDX ライセンスを記録します。`sbt dependencyAuditCheck` は、解決した成果物をこの一覧と比べます。コンパイル、テスト、`writeRuntimeClasspath` の前に必ず動き、次の場合に失敗します。

- 成果物が足りない、増えた、または内容が変わった。
- POM に書かれたライセンスが `Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`Unicode-3.0`、`MPL-2.0` のどれでもない。知らない名前や URL、ライセンスの記載がない場合も失敗します。例外は、`pekko-stream` が必要とする `org.reactivestreams:reactive-streams` の `MIT-0` だけです。現在のビルドはこれを解決しません。

sbt 自体と JDK は、リポジトリに含まれない道具なので、この検査の対象外です。

依存を変えたら、このディレクトリで `sbt dependencyAuditUpdate` を実行し、変わった行をすべて確認してください。
