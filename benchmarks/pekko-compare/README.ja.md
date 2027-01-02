# fraktor-rs と JVM 上の Apache Pekko の比較

[English](README.md) | 日本語

`fraktor-rs` と、JVM 上の Apache Pekko v2.0.0 を比較します（#4187）。1 つのドライバーが、同じマシンで両方を交互に動かします。対象は `benchmarks/actor-compare` の既定の 4 シナリオで、classic アクターと typed アクターのそれぞれで測ります。

[`benchmarks/actor-compare`](../actor-compare/README.ja.md) は Rust のアクター実装どうしの比較です。その数値をここの数値と並べないでください。別の実行で測った値であり、暖機も JVM には短すぎます。

## 実行方法

JDK 25（基準は Eclipse Temurin）、`sbt`、このリポジトリの Rust ツールチェーンが必要です。ほかに重い処理が動いていないマシンで、リポジトリのルートから実行します。

```sh
export JAVA_HOME=/path/to/jdk-25
benchmarks/pekko-compare/run.sh --smoke /tmp/pekko-compare-smoke
benchmarks/pekko-compare/run.sh /tmp/pekko-compare
benchmarks/pekko-compare/run.sh --suite typed /tmp/pekko-compare-typed
```

比較の対象は `--suite` で選びます。指定しなければ、classic アクターを測ります。

| `--suite` | 実装 |
| --- | --- |
| `classic` | `fraktor_classic_std` と `pekko_classic_jvm` |
| `typed` | `fraktor_typed_std` と `pekko_typed_jvm` |
| `all` | 1 回の実行で 4 つすべて |

`--smoke` は、ビルド後に数秒で終わります。両方が動くことだけを確かめるもので、数値に意味はありません。通常の実行には、スイート 1 つにつき約 10 分かかります。失敗した試行があると、`run.sh` は残りの試行とファイルの書き出しを済ませてから、終了コード 1 を返します。

JVM 側のシナリオを 1 つだけ測るには、`benchmarks/pekko-compare` で次を実行します。引数は `ping_pong`、`tell_throughput`、`mpsc_contention`、`spawn_lifecycle`、`resources` のどれかで、その前に `--smoke` を付けると動作だけを短時間で確かめ、`--suite typed` を付けると typed アクターを測ります。試行は、標準出力の最後の行に数値を JSON で出します。

```sh
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xms2g -Xmx2g \
  -cp "$(cat target/runtime.classpath)" fraktor.bench.pekko.Main ping_pong
```

JVM 側とドライバーのテストは次のとおりです。

```sh
(cd benchmarks/pekko-compare && sbt --server --java-home "$JAVA_HOME" testFull)
cargo test --release --locked --manifest-path benchmarks/pekko-compare/driver/Cargo.toml
```

`sbt test` は、結果がキャッシュにあるテストスイートを省きます。`testFull` はすべて動かします。

## 測るもの

両方とも、[`benchmarks/actor-compare`](../actor-compare/README.ja.md) に書かれた仕事をします。ドライバーはそのベンチマークの Rust のシナリオをそのままコンパイルし、[`Scenarios.scala`](src/main/scala/fraktor/bench/pekko/Scenarios.scala) は同じメッセージ数、送信スレッド数、検査で同じシナリオを実装します。

| シナリオ | 1 バッチの仕事 | 単位 |
| --- | --- | --- |
| `ping_pong` | 2 アクター間で 1,000 往復。同時に飛ぶのは 1 往復 | `us/round-trip` |
| `tell_throughput` | 1 スレッドから 1 アクターへ 10,000 通 | `M msg/s` |
| `mpsc_contention` | 4 スレッドのそれぞれから 1 アクターへ 2,500 通 | `M msg/s` |
| `spawn_lifecycle` | 1,000 個のアクターを作り、それぞれ 1 通に応答させて止める | `us/actor` |

| 設定 | `fraktor_classic_std` | `pekko_classic_jvm` |
| --- | --- | --- |
| アクターを動かすスレッド | `ForkJoinExecutorFactory::new(1)` | `parallelism-min = parallelism-max = 1` の `fork-join-executor` |
| 1 回の順番で処理するメッセージ数 | `Throughput::new(5)` | `throughput = 5` |
| メールボックス | 既定（上限なし） | 既定（上限なし） |
| 送信元 | `no_sender()` | `ActorRef.noSender` |
| アクターの監督 | stopping strategy | stopping strategy |

typed アクターでも、スレッドの数と、1 回の順番で処理するメッセージ数は同じです。次の点は、typed の API の既定に従います。

| 設定 | `fraktor_typed_std` | `pekko_typed_jvm` |
| --- | --- | --- |
| アクター | `Behaviors::receive_message` | `Behaviors.receiveMessage` |
| 生成 | システムのガーディアンが `spawn_anonymous` で作る | システムのガーディアンが `spawnAnonymous` で作る |
| メールボックス | 既定（上限なし） | 既定（`SingleConsumerOnlyUnboundedMailbox`） |
| 送信元 | なし（`tell` はメッセージだけを受け取る） | なし（`tell` はメッセージだけを受け取る） |
| アクターの監督 | 既定（失敗したアクターは止まる） | 既定（失敗したアクターは止まる） |

どちらも、送信のたびに不変のメッセージを新しく作ります。

JVM 側のクラスパスには、常に `pekko-actor-typed` があります。その `reference.conf` は、classic のアクターシステムにも typed の拡張と SLF4J のロガーを加えます。`ClassicBackend.scala` は、この 2 つを元に戻します。

**仕事をしたことを検査します。** 各アクターは受け取った数を数え、値を合計します。バッチごとに、両方を期待値と比べます。メッセージが失われたとき、値が違うとき、応答に 30 秒を超えたとき、Pekko が dead letter を報告したとき(終了時にメールボックスへ残っていたメッセージも含みます)は、その試行が失敗します。合計を使うので、コンパイラーが仕事を取り除くこともできません。テストでは、1 通を捨てるアクター、値を読まずに数だけ数えるアクター、応答しないアクターでシナリオを動かし、それぞれに対応するエラーになることを確かめます。

**暖機。** どの試行も、最初の標本の前に 1,000 バッチを実行します。JVM はその後、次の条件をすべて満たすまで続けます。少なくとも 10 秒かかります。

- 直近の 1 秒の窓 5 個で、スループットの最大と最小の差が中央値の 5% 以内である。
- その間に JIT コンパイラーが動いていた時間が 1% 以下である。
- その間に、ガベージコレクション後の使用ヒープが 5% を超えて増えていない。この 5 個の窓でコレクションが 2 回に満たなければ、比べるものがないため、この条件は適用しない。

120 秒たっても条件を満たさない JVM は、その試行を失敗とします。暖まっていない状態では測りません。

**停滞。** 進んでいる限り、試行に決まった時間制限はありません。バッチもほかの段階も 90 秒間 1 つも終わらなければ、プロセスは停滞を報告し、終了コード 1 で終わります。

**順序。** 1 つの試行は 1 つのプロセスで、1 つのシナリオだけを動かします。スイートの 2 つの実装を交互に動かし、順番は周回ごとに入れ替えます。通常の実行は 3 周で、各シナリオについて 500 バッチの標本を 15 個ずつ取ります。

**JVM のオプション。** シナリオは G1 と 2 GiB のヒープ（`-Xms2g -Xmx2g`）で動かします。メモリーと待機中の CPU は別の試行で測り、ヒープは既定のままにします。既定のヒープの大きさは、マシンのメモリー量で変わります。使ったオプションと JVM の版は `trials.json` に残ります。

## 出力

| ファイル | 内容 |
| --- | --- |
| `results.json` | 各シナリオの時間または速度。`benchmarks/actor-compare` の `results.json` と同じ項目に `p999` を加えたもの。 |
| `resource-results.json` | メモリーと CPU 時間。`benchmarks/actor-compare` の `resource-results.json` と同じ項目。 |
| `trials.json` | 各プロセスの出力。全標本、ユーザーモードとカーネルモードの CPU 時間、暖機の時間。JVM では、標本を取っている間のガベージコレクションの回数と時間、JIT コンパイラーの時間も含む。 |

各列の定義は [`benchmarks/actor-compare`](../actor-compare/README.ja.md) と同じです。次の点に注意してください。

- 1 標本は 500 バッチの平均です。分位点は標本のばらつきを表し、**メッセージ 1 通ごとの遅延ではありません**。通常の実行の標本は 1 シナリオあたり 45 個なので、`p99` と `p999` は最も遅い 2 標本（速度の場合は最も速い 2 標本）の間の値です。
- `low` と `high` は、標本の順序統計量から求めた中央値の 95% 信頼区間です。同じプロセスの標本は互いに独立ではないため、実際の不確かさはこれより大きくなります。
- `req_per_s` は、平均時間から求めた速度です。
- `resource-results.json` には、両方で同じ意味を持つ指標だけを入れます。`max_rss_kib`、`idle_cpu_pct` と、メッセージを送る 3 シナリオの CPU 負荷、100 万通あたりの CPU 時間、カーネルの割合です。`benchmarks/actor-compare` のヒープの指標は、数を数える Rust のアロケーターで取った値なので、JVM には対応するものがありません。
- CPU 時間と RSS は、どちらも `getrusage(RUSAGE_SELF)` で取ります。プロセスの全スレッドを含むので、ガベージコレクターと JIT コンパイラーの分も入ります。`cpu_batches` は測ったバッチの数です。`warm_up_batches` には、JVM が追加で行う暖機を含みません。
- アクターのスレッドが 1 本の `ping_pong` から、アプリケーションの速さはほとんどわかりません。数値の比較は、1 回の実行の中だけで行ってください。

`xtask bench-report` は、まだこの比較に対応していません。

## 依存とライセンス

計測ハーネスは、このベンチマークのために書いたものです。GPL で配布される JMH は使わず、そのコードや設計も参照していません。シナリオはこのリポジトリのもので、Pekko の使い方は Apache Pekko v2.0.0 のソースと文書に基づきます。

Scala 3.9 は、Apache Pekko v2.0.0 が自身のテストを動かしている最新の LTS 系列です。Pekko の成果物は Scala 3.3.9 で公開されており、3.9 はそのライブラリーを利用できます。

[`dependencies.lock`](dependencies.lock) は、ビルドが解決するすべての成果物の一覧です。Scala コンパイラーとその道具も含み、版、SHA-256、SPDX ライセンスを記録します。`sbt dependencyAuditCheck` は、解決した成果物をこの一覧と比べます。コンパイル、テスト、`run.sh` による計測の前に必ず動き、次の場合に失敗します。

- 成果物が足りない、増えた、または内容が変わった。
- POM に書かれたライセンスが `Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`Unicode-3.0`、`MPL-2.0` のどれでもない。知らない名前や URL、ライセンスの記載がない場合も失敗します。例外は、`pekko-stream` が必要とする `org.reactivestreams:reactive-streams` の `MIT-0` だけです。現在のビルドはこれを解決しません。

sbt 自体と JDK は、リポジトリに含まれない道具なので、この検査の対象外です。ドライバーの依存は、ほかの `Cargo.lock` と同じく `cargo deny` が検査します。

依存を変えたら、このディレクトリで `sbt dependencyAuditUpdate` を実行し、変わった行をすべて確認してください。Renovate は sbt、Scala 3.9、ScalaTest の更新を提案しますが、そのときも同じ作業が必要です。Pekko は更新しません。
