# 設計：#183 testkit/metrics の MetricsKitSpec

[English](./issue-183-metrics-kit.md) | 日本語

[Issue #183](https://github.com/fraktor-io/fraktor-rs/issues/183) の設計の記録である。対象は Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の testkit にある `MetricsKitSpec` の1ノードで、依存する issue は無い。この文書は第1段（設計だけ）であり、実装・テスト作成・台帳の更新は、設計レビューが通ってから第2段で行う。第2段では、進め方の変更（オーナーの指示、2026-11-26）により、テストは Claude Opus の担当が先に書いて red で置き、本設計に沿う実装だけがそのテストを通すために書かれる。テストの書き換え・弱め・削除はしない。

結論を先に書く。**数え直したケースは5件であり、issue と台帳の目安5件と一致する。5件すべてを移す設計であり、作らない・除外の提案はケース単位では無い。** 対応する本体は fraktor-rs に存在しない（§2）ため、`crates/actor-testkit/bundle` に `metrics_kit` モジュールを新しく足す。`fraktor-actor` は変更しない。複数スレッドの実行器・dispatcher が前提になるケースは5件の中に無い（§8）ため、[Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) の段を待たずに進められる。

進め方の規約は `docs/guides/porting-rules.md`、設計文書の前例は [PR #205](https://github.com/fraktor-io/fraktor-rs/pull/205) の [issue-177-frequency-sketch.md](issue-177-frequency-sketch.md) と、直近の第1段の前例である [issue-193-specs.md](issue-193-specs.md) に従う。判断の原則は [porting-rules.ja.md](../guides/porting-rules.ja.md)（速さより Pekko の意味論を優先する）と [porting-and-design.ja.md](../guides/porting-and-design.ja.md)（Scala・Java の書き方と Rust の対応）を引く。設定を写す部分は HOCON の文字列ではなく型付きの入力にする（#154 の決定 D1 と、G0b の決定 E の前例）。

## 1. 何を移植するか

### 件数の数え直し

原典 `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala`（89行）を1件ずつ数え直した。`AnyWordSpec` の `"MetricsKit" must { ... }` の中にある `in` ブロックが5件あり、目安の5件と一致する。台帳ノードは次の1件である。

- id: `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala`
- name: `testkit:MetricsKitSpec`、status: `unported`、`test_cases_approx: 5`、`cases.total` は未記録（null）
- 移植先の見込み: crate は `fraktor-testkit`、テストファイルは `crates/actor-testkit/bundle/tests/metrics_kit_spec.rs`（ノード1件＝ファイル1件、冒頭に原典のパスを残す）

原典の固定具（fixture）の振る舞いも移植の対象に含める。Spec は `MetricsKit` トレイトを混ぜ、`metricsConfig` として `ConfigFactory.load()` を返し、各ケースの後に `clearMetrics()` を呼び（`after`）、全ケースの後に `shutdownMetrics()` を呼ぶ（`afterAll`）。キーの起点は `MetricKey.fromString("metrics-kit")` である。

### 対応表

| # | 原典のケース | 移す先の Rust のテスト名 | 区分 |
|:---|:---|:---|:---|
| 1 | `allow measuring file descriptor usage` | `metrics_kit_allows_measuring_file_descriptor_usage` | 移す |
| 2 | `allow to measure time, on known number of operations` | `metrics_kit_allows_measuring_time_on_known_number_of_operations` | 移す |
| 3 | `allow to measure average value using Gauge, given multiple values` | `metrics_kit_allows_measuring_average_value_using_gauge_given_multiple_values` | 移す |
| 4 | `measure values in histogram` | `metrics_kit_measures_values_in_histogram` | 移す |
| 5 | `fail with human readable error when the histogram overflowed` | `metrics_kit_fails_with_human_readable_error_when_histogram_overflowed` | 移す |

テスト名は原典の文を snake_case に写したもので、原典の名前は各テストの横にコメントで残す（既存の移植テストの慣例）。

### ケースごとの要点

**ケース1（ファイルディスクリプタ）。** `measureFileDescriptors(KitKey / "file-desc")` を呼ぶと、3つのゲージが登録される。登録キーは原典の生成規則どおりに決まる。接頭辞は引数のキーに `"file-descriptors"` を繋いだもの（`metrics-kit.file-desc.file-descriptors`）であり、`FileDescriptorMetricSet` が返す名前 `file-descriptors.open`・`file-descriptors.max`・`file-descriptors.ratio` をその接頭辞に繋ぎ、部品の整形（`.` を `-` にする）を通すため、実際に登録されるキーは `metrics-kit.file-desc.file-descriptors.file-descriptors-open`、`metrics-kit.file-desc.file-descriptors.file-descriptors-max`、`metrics-kit.file-desc.file-descriptors.file-descriptors-ratio` の3件である。検査は `registeredMetrics` のキーに `"file-descriptor"` を含むものが1件より多いこと（`> 0`）だけであり、ゲージの値そのものは検査しない。原典の値は JVM の `UnixOperatingSystemMXBean` から取る。Rust でもファイルディスクリプタは OS の概念として同じ振る舞いを作れるため、伺わずに移す（§2 のファイルディスクリプタの項）。登録されるキーが検査の対象なので、値の取得方法のプラットフォーム差はケースの成否に影響しないが、意味論を優先し、値も実際に読む設計にする。

**ケース2（既知の操作回数の時間計測）。** `timedWithKnownOps(KitKey, ops = 10) { 2 + 2 }` である。明示の検査は無い。暗黙の検査は、(a) ブロックの戻り値がそのまま返ること、(b) 例外なく終わること、(c) キー `metrics-kit` に `KnownOpsInTimespanTimer` が登録され、`getCount` が `expectedOps`（10）を返すこと、(d) ブロックが例外で終わっても `finally` で `stop()` が呼ばれること、である。Rust のテストでは (a)〜(c) を明示の検査にし、経過時間の下限のようなタイミング依存の検査は足さない（原典もしていない。足すと不安定になる）。`stop()` は最初の1回だけが効き、2回目は `false` を返す一回限りのタイマーである。

**ケース3（平均ゲージ）。** `averageGauge(KitKey / "avg-size")` に `add(List(1, 2, 3))` と `add(4)` を行い、`getValue` が `2.5` に等しいことを検査する。算術平均そのものであり、浮動小数点の近似は要らない（`(1+2+3+4) / 4 = 2.5` は `f64` で正確に表せる）。

**ケース4（ヒストグラムへの記録と報告）。** `hdrHistogram(KitKey / "hist", highestTrackableValue = 100.millis.toNanos, 4, "ns")` に、`1 to 11` の外側ループと `0L to 1579331` の内側ループで `update(i)` を呼び、最後にもう1回 `update(1579331)` を呼んでから `reportMetrics()` を呼ぶ。回数を数え直すと `11 × 1_579_332 + 1 = 17_372_653` 回の記録である。明示の検査は無く、暗黙の検査は、(a) すべての値が追跡可能な範囲内（最大 `1_579_331 < 100_000_000`）で溢れのエラーにならないこと、(b) 記録した件数が `17_372_653` になること、(c) `reportMetrics()` が例外なく終わること、である。回数を減らして移すことは移植を弱めるためしない。第2段では、このケースの実行時間を測って報告する。

**ケース5（ヒストグラムの溢れ）。** ケース4と同じ設定のヒストグラムに `update(10.second.toNanos)`（`10_000_000_000`、追跡可能な最大値 `100_000_000` を超える）を呼び、`IllegalArgumentException` が投げられ、そのメッセージが `"can not be stored in this histogram"` を含むことを検査する。この値は、記録できる上限であるバケット上界（§4）も超えるため、原典でも Rust でも範囲外のエラーになる。なお、追跡可能な最大値に1を足した値（`100_000_001`）はバケット上界の内側であり、原典でもエラーにならない（§4）。原典のメッセージは `Given value $value can not be stored in this histogram (min: ${hist.getLowestDiscernibleValue}, max: ${hist.getHighestTrackableValue}})` であり、末尾の括弧が `}` になっているのは原典の字句の誤りである。検査される部分文字列は再現し、括弧の誤りは再現しない（§2 のエラーの項）。

## 2. 対応する本体がすでにあるか

### 既存の実装の調査結果

この項は第1段（`b591452`）の時点の調査の記録である。いまは第2段の実装がマージ済みであり、`crates/actor-testkit/bundle/src/metrics_kit.rs` と `metrics_kit/` の13ファイルがあり、`crates/actor-testkit/bundle/Cargo.toml` 9〜15行（ed9fba5）の依存は `fraktor-actor`、`spin`、`hdrhistogram = "=7.6.0"`（`default-features = false`）、unix 限定の `libc` である。

- 第1段の時点では、`crates/actor-testkit/bundle` には計測に関わるモジュールは無かった。既存のモジュールは `coroner`、`default_timeout`、`event_filter`、`fraktorspec`、`implicit_sender`、`manual_scheduler`、`test_actors`、`test_kit`、`test_kit_extension` であり、レジストリ、ゲージ、ヒストグラム、タイマーのいずれも持たない。
- `crates/actor/bundle` の中を `metric`、`histogram`、`gauge` で検索しても、計測に関わる実装は無い（一致するのは `kernel/version` の文字列だけである）。
- ワークスペースの依存にも Codahale Metrics や HdrHistogram に相当するものは無かった。`crates/actor-testkit/bundle/Cargo.toml` の依存は `fraktor-actor` だけだった。

したがって、第1段の時点では、5件すべてについて本体の新規追加が要った。原典で対応するファイルは、testkit の本体（`src/main`）ではなく、テスト側（`src/test`）の `org.apache.pekko.testkit.metrics` パッケージに置かれた `private[pekko]` の内部ユーティリティ一式である（`MetricsKit.scala`、`MetricsKitOps.scala`、`MetricKeyDSL.scala`、`AveragingGauge.scala`、`HdrHistogram.scala`、`KnownOpsInTimespanTimer.scala`、`FileDescriptorMetricSet.scala`、`MemoryUsageSnapshotting.scala`、`reporter/PekkoConsoleReporter.scala`）。外部ライブラリへの依存は、Codahale／Dropwizard Metrics（レジストリ、カウンタ、ゲージ、レポーターの枠組み）と HdrHistogram（Java 版、値の分布の記録）である。

### 新しく足すもの（ファイルの配置）

配置は `crates/actor-testkit/bundle` の既存の慣例（モジュール1件＝フォルダ、型1件＝ファイル1件）に従う。CI の `syn-check` の `type-per-file` 決まり（1ファイルに置く `pub` の struct / enum / trait は1つまで）にも従い、設定の3型は3ファイルに分ける。`metrics_kit.rs` は `mod` 宣言と、直属の親としての `pub use` による再エクスポートだけを行う（`module-wiring` の決まり）。新しい `.rs` ファイルには、自作のものも含めて、既存ファイルと同じ Apache-2.0 のヘッダー（SPDX 行と Pekko 由来の表記）を付ける。

| ファイル | 中身 |
|:---|:---|
| `crates/actor-testkit/bundle/src/metrics_kit.rs` | モジュールの宣言と再エクスポート |
| `.../metrics_kit/metrics_kit_value.rs` | `MetricsKit`（レジストリとレポーターを持つ本体） |
| `.../metrics_kit/metric_key.rs` | `MetricKey`（検証ではなく整形だけをするキー） |
| `.../metrics_kit/metric.rs` | `Metric`（登録される計測の列挙） |
| `.../metrics_kit/metrics_error.rs` | `MetricsError`（種類の衝突、ヒストグラムの範囲外、設定の不正） |
| `.../metrics_kit/averaging_gauge.rs` | `AveragingGauge`（算術平均のゲージ） |
| `.../metrics_kit/hdr_histogram.rs` | `HdrHistogram`（値の分布の記録） |
| `.../metrics_kit/known_ops_in_timespan_timer.rs` | `KnownOpsInTimespanTimer`（既知の操作回数の一回限りのタイマー） |
| `.../metrics_kit/file_descriptor/file_descriptor_metric_set.rs` | `FileDescriptorMetricSet`（開数・上限・比率の3つのゲージを返す） |
| `.../metrics_kit/file_descriptor_gauge.rs` | `FileDescriptorGauge`（OS から値を読むゲージ） |
| `.../metrics_kit/file_descriptor_value.rs` | `FileDescriptorValue`（取得に成功した値） |
| `.../metrics_kit/metrics_kit_settings.rs` | `MetricsKitSettings`（型付きの設定。公開型はこの1つだけ） |
| `.../metrics_kit/metrics_reporter_kind.rs` | `MetricsReporterKind`（公開型はこの1つだけ） |
| `.../metrics_kit/console_reporter_settings.rs` | `ConsoleReporterSettings`（公開型はこの1つだけ） |
| `.../metrics_kit/console_reporter.rs` | `ConsoleReporter`（報告の整形と出力） |
| `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt` | 定期報告スレッドのライフサイクルの Quint 仕様（§6） |
| `crates/actor-testkit/bundle/tests/metrics_kit_spec.rs` | 原典5件の移植（冒頭に原典のパスを残す） |
| `crates/actor-testkit/bundle/tests/metrics_kit_property_test.rs` | PBT（§5。原典外で、台帳の件数に含めない） |

### 公開 API の形

原典の `MetricsKit` はトレイトであり、テストクラスに混ぜて使う。Rust では、対応表のとおり `MetricsKit` を所有する構造体とし、テストはこれをフィールドに持つ。登録した計測はレジストリと利用者の両方から触るため、各計測は `Arc` で共有するハンドル型にする（原典でも同じオブジェクトがレジストリと戻り値の両方に現れる）。

```rust
// metric_key.rs — 原典 MetricKeyDSL.MetricKey
pub struct MetricKey { path: String }
impl MetricKey {
  pub fn from_string(root: &str) -> Self;        // 原典 MetricKey.fromString
  pub fn child(&self, part: &str) -> Self;       // 原典の演算子 /
  pub fn as_str(&self) -> &str;
}
impl core::fmt::Display for MetricKey;           // 原典 toString = path

// averaging_gauge.rs — 原典 AveragingGauge（LongAdder の和と個数）
#[derive(Clone)]
pub struct AveragingGauge { /* Arc<AtomicI64 の和, AtomicI64 の個数> */ }
impl AveragingGauge {
  pub fn new() -> Self;
  pub fn add(&self, value: i64);                 // 原典 add(Long)
  pub fn add_slice(&self, values: &[i64]);       // 原典 add(Seq[Long])
  pub fn value(&self) -> f64;                    // 原典 getValue（個数 0 では NaN、§3）
}
impl Default for AveragingGauge;                 // new と同じ値

// hdr_histogram.rs — 原典 HdrHistogram（単位は表示専用の文字列）
#[derive(Clone)]
pub struct HdrHistogram { /* Arc<Mutex<hdrhistogram::Histogram<u64>>> と unit と範囲 */ }
impl HdrHistogram {
  pub fn new(highest_trackable_value: i64, number_of_significant_value_digits: u8, unit: &str)
    -> Result<Self, MetricsError>;
  pub fn update(&self, value: i64) -> Result<(), MetricsError>;            // 原典 update
  pub fn update_with_count(&self, value: i64, count: i64) -> Result<(), MetricsError>;
  pub fn count(&self) -> u64;
  pub fn unit(&self) -> &str;
  pub fn min(&self) -> u64;                       // 原典 getData.getMinValue。空では 0
  pub fn max(&self) -> u64;                       // 原典 getData.getMaxValue。空では 0
}

// known_ops_in_timespan_timer.rs — 原典 KnownOpsInTimespanTimer
#[derive(Clone)]
pub struct KnownOpsInTimespanTimer { /* Arc<開始時刻 Instant, 停止時刻 Mutex<Option<Instant>>> */ }
impl KnownOpsInTimespanTimer {
  pub fn new(expected_ops: i64) -> Self;         // 構築時に計測を始める
  pub fn stop(&self) -> bool;                    // 最初の1回だけ true
  pub fn count(&self) -> i64;                    // 常に expected_ops
  pub fn elapsed(&self) -> i64;                  // 符号付き ns（§3 の I5）
  pub fn avg_duration_nanos(&self) -> i64;       // ns/op
  pub fn ops_per_second(&self) -> f64;           // op/s
}

// metric.rs — 登録される計測。値はレジストリと状態を共有するハンドル
#[derive(Clone)]
pub enum Metric {
  AveragingGauge(AveragingGauge),
  HdrHistogram(HdrHistogram),
  KnownOpsInTimespanTimer(KnownOpsInTimespanTimer),
  FileDescriptorGauge(FileDescriptorGauge),
}

// file_descriptor_value.rs / file_descriptor_gauge.rs
pub enum FileDescriptorValue {
  Open(u64),
  Max(u64),
  Ratio(f64),
}
impl FileDescriptorGauge {
  pub fn value(&self) -> std::io::Result<FileDescriptorValue>;
}

// metrics_kit_value.rs — 原典 MetricsKit と MetricsKitOps のうち、5件が使う範囲
// レジストリは定期報告スレッドと共有するため Arc<Mutex<...>> で持ち、公開メソッドは &self で受ける。
// このファイルの公開型は MetricsKit の1つだけであり、停止ガード等の補助型は公開しない。
pub struct MetricsKit { /* shared: Arc<MetricsKitShared>（registry: Mutex<BTreeMap<String, Metric>>、
                           停止フラグと Condvar、レポーター） */ }
impl MetricsKit {
  pub fn new(settings: MetricsKitSettings) -> Self;   // 原典 metricsConfig の型付きの置き換え。出力先は標準出力
  pub fn with_output(settings: MetricsKitSettings, output: Box<dyn Write + Send>) -> Self;
                                                      // テストから報告の出力先を差し替えるための構築子
  pub fn registered_metrics(&self) -> BTreeMap<String, Metric>;  // 原典 registeredMetrics。
                                                      // 借用は返さず、ロックを取って複製したスナップショットを返す
  pub fn average_gauge(&self, key: &MetricKey) -> Result<AveragingGauge, MetricsError>;
  pub fn timed_with_known_ops<T>(&self, key: &MetricKey, ops: i64, run: impl FnOnce() -> T)
    -> Result<T, MetricsError>;
  pub fn hdr_histogram(&self, key: &MetricKey, highest_trackable_value: i64,
    number_of_significant_value_digits: u8, unit: &str) -> Result<HdrHistogram, MetricsError>;
  pub fn measure_file_descriptors(&self, key: &MetricKey) -> Result<(), MetricsError>;
  pub fn report_metrics(&self) -> std::io::Result<()>; // 原典 reportMetrics
  pub fn report_and_clear_metrics(&self);        // 原典 reportAndClearMetrics
  pub fn clear_metrics(&self);                   // 原典 clearMetrics(MetricFilter.ALL) の範囲
  pub fn shutdown_metrics(&self);                // 原典 shutdownMetrics。冪等。定期報告スレッドに停止を求め、
                                                      // スレッドが終わるまで待つ。停止を求める前に始まった報告は
                                                      // 戻る前に終わりうる（§2「停止の境界」）
}
impl Drop for MetricsKit;                        // shutdown_metrics 未呼出でも定期報告スレッドを止めて接合する
```

`Metric` の平均ゲージ・ヒストグラム・タイマーの列挙子、`HdrHistogram::min` と `HdrHistogram::max`、`impl Default for AveragingGauge` は、テストの担当が足した面である（§12 の末尾）。テストは `registered_metrics()` の値を `let Metric::KnownOpsInTimespanTimer(timer) = ... else { ... }` の形で取り出し、列挙子を網羅する `match` は書かない。このため、`Metric::FileDescriptorGauge` の追加時にこの取り出し方は変わらなかった。ファイルディスクリプタの公開 API の変更は [#454 の設計](issue-454-file-descriptor-gauge.ja.md) を参照。

設計上の判断を6点書く。

1. **例外は `Result` で表す。** 原典は種類の衝突とヒストグラムの溢れを `IllegalArgumentException` で表す。対応表（`Throwable` の扱い）と既存の移植の慣例に従い、公開 API は `Result<_, MetricsError>` を返す。ケース5の検査は、返ったエラーの `Display` が `"can not be stored in this histogram"` を含むことに写る。メッセージの文面は `Given value {value} can not be stored in this histogram (min: {lowest_discernible_value}, max: {highest_trackable_value})` とし、原典の末尾の括弧の誤り（`}`）は再現しない。検査される部分文字列は変わらない。
2. **`timed_with_known_ops` の `finally` は、ドロップするガードで表す。** Rust では、クロージャがパニックするとスタックの巻き戻しでその後のコードは実行されないため、明示の呼び出し順序だけでは `finally` を保証できない。そこで、`metrics_kit_value.rs` の中だけに置く非公開の RAII ガード（タイマーへの参照を持ち、`Drop` で `stop()` を呼ぶ）を使い、ガードを `run()` の呼び出しの前から関数の終わりまでのスコープに置く。通常の戻りでもパニックの伝播中でも、スコープを抜けるときに必ず `stop()` が呼ばれる。ガードは `Drop` に頼るため、クロージャに `UnwindSafe` の制約は課さない。パニック時に止まることは単体テストで確かめる対象として §10 に挙げる。
3. **キーの `/` は名前付きのメソッド `child` にする。** Scala の演算子 DSL を Rust の `Div` 実装で真似ることはしない。キーの整形規則そのものは原典どおりに写す（§4）。
4. **登録キーの生成規則はメソッドごとに原典どおりにする。** `hdr_histogram` は、引数のキーに `"hdr-histogram"` を繋いだキー（例：`metrics-kit.hist.hdr-histogram`）で登録する（原典 `MetricsKitOps.scala` の `(key / "hdr-histogram")`）。そのため、同じキーで `average_gauge` と `hdr_histogram` を両方呼んでも衝突しない。`measure_file_descriptors` は、引数のキーに `"file-descriptors"` を繋いだ接頭辞の下に、`file-descriptors.open`・`file-descriptors.max`・`file-descriptors.ratio` を繋いで整形した3キーで登録する（ケース1の項の実例を参照）。同じキーでの再呼出は、同種でも再利用せずエラーにする。原典の `registerAll`（`MetricRegistry.java` 595〜603行）は1件ずつ `register` を呼び、`register` は既存の名前なら `IllegalArgumentException("A metric named " + name + " already exists")` を投げる（164〜169行）からである。`getOrRegister` を使う他の3つのメソッド（`average_gauge`・`timed_with_known_ops`・`hdr_histogram`）とはここが違う（I2）。原典は1件ずつ登録するため、途中のキーが衝突すると、それより前に登録したキーは残る（全か無かではない）。当初の Rust 実装（`metrics_kit_value.rs` 282〜298行（ed9fba5））は事前の全件検査で全か無かとしていたが、#351 で原典どおり `open` → `max` → `ratio` の順に 1 件ずつ登録し、衝突時点で `"A metric named <key> already exists"` を返して中断する（先行登録分は残る）振る舞いへ揃えた（I8）。
5. **`hdr_histogram` の再取得では導出キーを先に照合する。** 同種なら引数を検証せず既存ハンドルを返す。空きなら要求側を構築して登録する。異種では診断のために要求側を構築するので、不正な引数による構築エラーが先に届く（`MetricsKit.scala` 165〜175行、`HdrHistogram.scala` 34行）。Rust 側の変更点は [#452 の設計](issue-452-metric-kind-conflict.ja.md) に従う。
6. **異種の要求で構築に成功したら型付きの衝突エラーを返す。** `MetricsError::KindConflict { key, existing, requested }` の existing は登録済みの種類を保持する。三つの登録メソッドでは候補の具体型が要求型に一致するため、Was と expected はともに requested を表示する。

### 設定（HOCON を写す部分）

原典の Spec は `ConfigFactory.load()` で設定を読み、`MetricsKitSettings` が `pekko.test.metrics.reporters`、`pekko.test.metrics.reporter.console.scheduled-report-interval`、`pekko.test.metrics.reporter.console.verbose` を読む。既定値は testkit 本体の `reference.conf` ではなく、テスト側の `src/test/resources/reference.conf` にだけある（reporters は `[console]`、scheduled-report-interval は `0 ms`、verbose は `false`）。HOCON のパーサーは作らず、#154 の決定 D1 と G0b の決定 E の前例どおり型付きの入力にする。

```rust
pub struct MetricsKitSettings {
  pub reporters: Vec<MetricsReporterKind>,       // 既定は [Console]
  pub console: ConsoleReporterSettings,
}
pub enum MetricsReporterKind { Console }
pub struct ConsoleReporterSettings {
  pub scheduled_report_interval: core::time::Duration,  // 既定は 0（定期報告をしない）
  pub verbose: bool,                                    // 既定は false
}
impl Default for MetricsKitSettings;  // 上のテスト側 reference.conf の値を写す
```

なお、このコード片は3型の形をまとめて示したものであり、実際の配置はファイル表のとおり3ファイルに分ける（`type-per-file`）。

`reporters` の意味は原典の `settings.Reporters.contains("console")` どおりにする。`Console` が重複して入っていてもレポーターは最大で1台だけ作り、空の場合は0台であり、その場合の `report_metrics()` は何もしない。`verbose` が `true` のときは、報告に百分位の分布（原典 `PekkoConsoleReporter` の `outputPercentileDistribution` 相当）を含め、`false` のときは含めない。タイマーの報告の時間の整形には、`crates/actor/bundle` に実装済みの `PrettyDurationInput`（`fraktor_actor::kernel::pretty_duration::PrettyDurationInput`）を再利用する。

この置き換えで表せなくなるのは、HOCON の文字列としての不正（型の違う値、存在しないキーへの文字列指定）であり、それらは移植では作れない入力として §4 に書く。なお、原典の設定には graphite レポーターの項目もあるが、`MetricsKit.initMetricReporters` が作るのは console だけであり、graphite は設定だけの死んだ表面であるため作らない。これはケースの除外ではなく、原典でも動かない表面を作らない判断である。

### ヒストグラムの実装方法（新しい依存）

値の分布の記録（バケットとサブバケットによる対数階級の集計）は、Java の HdrHistogram ライブラリの振る舞いである。Rust で同じ振る舞いを作る方法を2つ比べ、**方法 A を推奨する**。

- **方法 A（推奨）: `hdrhistogram` クレートを `fraktor-testkit` の依存に足す。** このクレートは Gil Tene の HdrHistogram の Rust 移植であり、記録・件数・最小・最大・百分位の意味論が原典の基になった Java 版と対応する。既定の機能（直列化など）は外し（`default-features = false`）、同期版も使わず、こちらで `Mutex` で包む。エラーの型が違うため、範囲外の記録が返したエラーは §2 の判断1の `MetricsError` に翻訳し、Pekko の文面を作る。依存を足すのは std 前提の testkit だけであり、`fraktor-actor` の kernel の no_std には触らない。
- **方法 B: バケット集計を自前で実装する。** 依存は増えないが、Java 版 HdrHistogram の添字計算（バケット幅、サブバケットの半分ずらし、百分位の丸め）をすべて写すことになり、分量と誤りの余地がこの issue の大きさ（size 1）を超える。方法 A がレビューで採られない場合の代替として残す。

原典の5ケースは百分位を検査しない（ケース4も件数と溢れが無いことだけである）。第2段では、原典の入力列に対する件数・最小・最大を単体テストで固定した。百分位と平均と分布は、#299 で報告の出力の形として原典と完全に一致させる（§2「ヒストグラムの値の求め方」、§15 の R15〜R19・R21）。クレートの `iter_quantiles` は原典と一致しないため、分布と百分位と平均は `iter_recorded()` の列から原典の規則で求める。

### ファイルディスクリプタ

原典は `UnixOperatingSystemMXBean` のメソッドハンドルで開いている数と上限と比率を取る（`FileDescriptorMetricSet.scala` 35〜40・48〜63行）。値を作るのは JVM である。#340 で macOS 上の JVM（Java 26）を動かして挙動を確かめた（2026-11-28）。Rust では unix 系に限り、次のように原典と同じ値を取る設計にする。

- **開いている数。** Linux では `/proc/self/fd` の要素数を優先し、読めない場合は `/dev/fd` の要素数に落とす（最小のコンテナ環境でも安定させるため）。原典の JVM は、読み取りのために自分が開いたディスクリプタを数に入れない。Rust の `read_dir` は、開いたディレクトリのディスクリプタも1本として数える。そこで要素数から1を引き（`saturating_sub(1)`。要素には自分の1本が必ず入るので、0にはならない）、同じプロセスで原典と同じ数にする。#299 の実装でこの控除を反映した（PR #354）。
- **上限。** `getrlimit(RLIMIT_NOFILE)` が要るため、`fraktor-testkit` に unix 限定で `libc` 依存を足す。これも testkit だけの依存であり、kernel の no_std には触らない。原典の JVM も、`getrlimit(RLIMIT_NOFILE)` の soft（`rlim_cur`）を返す。無制限の特別扱いは無い。Pekko の振る舞いは「soft を返す」ことであり、fraktor はそれを写す（`file_descriptor_gauge.rs` 77〜95行（ed9fba5）の `rlim_cur`）。
  - **原典の JVM は起動時に `-XX:+MaxFDLimit` で soft を上げるので、同じ環境でも値が違う。** JVM は起動時に既定で有効な `-XX:+MaxFDLimit` によりプロセスの soft 上限を引き上げるため、soft が 1024 の環境でも、soft が無制限の環境でも、原典の値は 1048576 になった（macOS で実測。`-XX:-MaxFDLimit` を付けたときだけ、soft そのもの（1024、または `9223372036854775807`）が返った）。この書き換えは JVM が自分のプロセスに対して行うことで、Pekko の振る舞いではない。
  - **fraktor のライブラリはプロセスの rlimit を書き換えない。** `setrlimit` は呼ばない。テストのプロセスの soft がそのまま値になる。
  - **無制限の値。** `RLIM_INFINITY` は macOS では `2^63 - 1`（`9223372036854775807`）、Linux では `u64::MAX` である。ただし Linux のカーネルは `RLIMIT_NOFILE` に `nr_open`（既定 1048576）を超える値を許さないので、Linux では無制限にならない。公開ゲージは上限を `FileDescriptorValue::Max(u64)` で返し、報告には10進の整数で書く。macOS の無制限では `9223372036854775807` と書き、原典の `Long` の `%s`（`-XX:-MaxFDLimit` のとき）と同じ文字列になる。`i64` への素朴な変換はしない。#528 で公開ゲージも `2^63 - 1` を正確に返すようになった（#353）。
- **比率。** 開いている数を上限で割った `f64` である（`FileDescriptorRatioGauge.java` 43〜45行の `Ratio.of(open, max)` と、`RatioGauge.java` 41〜47行の `numerator / d`。分母が0・`NaN`・無限なら `NaN`）。報告では `Double.toString` の規則で書く（§2「書式の規則」）。比率が 0.001 未満のときは指数表記になる。原典の JVM で確かめた例は、`4.0 / 1048576.0` が `3.814697265625E-6`、`42.0 / 1048576.0` が `4.00543212890625E-5`、`4.0 / 9223372036854775807.0` が `4.336808689942018E-19` である。Rust の `{}` の十進（`0.000003814697265625`）は使わない。
- **試験。** テストは、そのプロセスで `libc::getrlimit(RLIMIT_NOFILE)` を呼んで soft を読み、報告の上限の値の行がその10進と一致することを確かめる。1048576 のような数を決め打ちしない（§15 の R6w）。
- **台帳。** JVM の環境の違いとして記録し、移植済みに数える（§7）。

unix でないプラットフォーム（CI の Windows を含む）でも、3つのゲージの登録は行い、ケース1はスキップしない。原典のケース1も Windows でスキップせず通る（登録だけを検査し、ゲージの値は呼ばないためであり、値を読む側を止めるのは別ファイルの `FileDescriptorMetricSetSpec` だけである）。非 Unix の開数と上限は `Err(Unsupported)`、比率は `Ok(FileDescriptorValue::Ratio(f64::NAN))` になる。Unix では要求した値の取得に失敗すると、その `io::Error` を返す。比率は開数、上限の順で読み、最初の取得失敗を返す。両方の取得に成功し、上限が0なら比率は `NaN` になる。CI は Linux と Windows を動かしており（macOS は無い）、`fraktor-actor` の dev-dependencies 経由で Windows でも `fraktor-testkit` がビルドと lint の対象になるため、非 unix の分岐も警告ゼロで通る形にする。

### レポーターと報告の形

#### 行番号の書き方

本項では、原典の行は「ファイル名 N行」と書き、Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の行番号である。ファイル名を省かない。リポジトリの行は「`パス` N行（ed9fba5）」と書き、`origin/main` の `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d` の行番号である。このブランチは ed9fba5 の上に、設計の文書と `docs/design/issue-299/` と `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt` だけを足したものなので（`git diff --name-only ed9fba5` で確かめる）、Rust のコードの行は ed9fba5 と同じである。ただし、PR #354 の枝では本番のコードも変わったので、§17 の改訂で足した文は、その枝の行を「`パス` N行（ff00fe4）」と書く。前の改訂の「（ed9fba5）」の行は書き換えない。原典のファイルは次のとおりである。

| 略さない名前 | 置き場所 |
|:---|:---|
| `PekkoConsoleReporter.scala` | `testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/`（Pekko v2.0.0） |
| `KnownOpsInTimespanTimer.scala`・`FileDescriptorMetricSet.scala`・`FileDescriptorMetricSetSpec.scala`・`MetricsKit.scala`・`MetricsKitOps.scala`・`HdrHistogram.scala` | `testkit/src/test/scala/org/apache/pekko/testkit/metrics/`（Pekko v2.0.0） |
| `PrettyDuration.scala` | `actor/src/main/scala/org/apache/pekko/util/`（Pekko v2.0.0） |
| `Dependencies.scala` | `project/`（Pekko v2.0.0）。metrics-core 4.2.40、HdrHistogram 2.2.2、Scala 2.13.18 と 3.3.9（45〜48行。既定は先頭の 2.13.18、58行） |
| `AbstractHistogram.java`・`PercentileIterator.java`・`AbstractHistogramIterator.java` | HdrHistogram 2.2.2 の sources jar の `org/HdrHistogram/` |
| `MetricRegistry.java`・`RatioGauge.java`・`ScheduledReporter.java` | metrics-core 4.2.40 の sources jar の `com/codahale/metrics/` |
| `FileDescriptorRatioGauge.java` | metrics-jvm 4.2.40 の sources jar の `com/codahale/metrics/jvm/` |

#### 出力の例の導き方

本項の出力の例は、すべて原典のコードを動かして得たものである。手順はスクリプト `docs/design/issue-299/derive-console-reporter-examples.sh` に置いた。スクリプトは、Pekko v2.0.0 の `PekkoConsoleReporter.scala`・`AveragingGauge.scala`・`HdrHistogram.scala`・`KnownOpsInTimespanTimer.scala`・`FileDescriptorMetricSet.scala`・`PrettyDuration.scala` と、`MetricsKit.scala` 203〜217行の `PekkoMetricRegistry` を `git show v2.0.0:<path>` で取り出し、Maven Central から取った jar（Scala 2.13.18 のコンパイラ、metrics-core と metrics-jvm 4.2.40、HdrHistogram 2.2.2、slf4j-api 1.7.36。`.sha1` で照合する）で、駆動のプログラム `docs/design/issue-299/ConsoleReporterExamples.scala` と一緒にコンパイルして動かす。出力は `docs/design/issue-299/console-reporter-examples.expected` と比べ、一致すれば `the output matches console-reporter-examples.expected` と出して 0 で終わる。`--print` を付けると比べずに出力だけを出す。2回の `java` の実行は、どちらもロケールを en-US に固定する（`-Duser.language=en -Duser.country=US` と、FORMAT の区分を決める `-Duser.language.format=en -Duser.country.format=US`）。原典の `"...".format` は JVM の既定の FORMAT のロケールを使うので、固定しないとドイツ語のロケールの機械では `mean = 10,09 ns` のように `,` が出て、`.` で書いた `.expected` と食い違う（§2「書式の規則」の `Locale` の行）。`JAVA_TOOL_OPTIONS` でドイツ語のロケールを与えても、固定した版は一致し、固定しない前の版は `mean = 789666,04 ns` と `stddev = 455913,92` で食い違うことを確かめた（2026-11-28）。`MetricsKit.scala` の残りは scalatest と設定のライブラリを要し、報告の形には関わらないため取り込まない。駆動のプログラムは、原典のコンストラクタが受ける `OperatingSystemMXBean`（`FileDescriptorMetricSet.scala` 31行）に代わりの Bean を渡してファイルディスクリプタの値を決め、`KnownOpsInTimespanTimer` の `elapsedTime`（`KnownOpsInTimespanTimer.scala` 42行、`def`）を上書きして経過時間を決める。`avgDuration` と `opsPerSecond` は原典の定義（44・46行）のまま `elapsedTime` から計算される。

`PekkoConsoleReporter.scala` 152行の `data.outputPercentileDistribution(output, 1)` は、`AbstractHistogram.java` 1737〜1740行の `(PrintStream, Double outputValueUnitScalingRatio)` 版に解決される（`1` は `Double` の比 1.0。`int` を取る版は 1752〜1756行の3引数だけである）。この版は刻みを既定の 5（半距離あたり5本）にして 1769行の版を呼ぶ。

この改訂では Java 26 の JVM で動かし、出力は `.expected` と一致した（2026-11-28）。§17 の改訂で、百分位の順位と分布の末尾の桁を確かめる4つの節（`=== HdrHistogram: 999 1s and one 2, the 99.9% rank at 1000` から `=== HdrHistogram: 0 significant digits, verbose` まで）を `=== class names` の前に足した。前からある節の行番号は変わらない。足した後も、Java 26 で一致した（2026-11-28）。

#### 原典の構造と Rust の対応

原典の `report`（`PekkoConsoleReporter.scala` 38〜60行）は、8つの種類を固定の順に印字する。標準の5種類（ゲージ、カウンタ、ヒストグラム、メーター、タイマー、46〜51行）と、独自の3種類（`KnownOpsInTimespanTimer`、`HdrHistogram`、`AveragingGauge`、53〜56行）である。1つの種類について `printMetrics`（`PekkoConsoleReporter.scala` 62〜71行）は、空でなければ（63行）見出しを1行出し（64行）、項目ごとに `"  " + key` の行（66行）と値の行を出し、種類の終わりに空行を1つ出す（69行）。空の種類は見出しも空行も出さない（63行の `if (metrics.nonEmpty)`）。報告の最後にもう1つ空行を出して flush する（58〜59行）。したがって、空のレジストリの報告は改行1つだけになり、空でない報告の末尾には空行が2つ続く。

見出しは `printWithBanner`（`PekkoConsoleReporter.scala` 159〜168行）が作る。`s = "-- " + simpleName(...)` を出し、空白を1つ出し、`-` を `ConsoleWidth - s.length - 1` 個（`ConsoleWidth = 80`、36行）出して改行する。名前の長さを `n` とすると `-` は `76 - n` 個で、改行を除いた行の長さは80になる（`n` が76を超えると `-` は0個で、行は80を超える）。`simpleName`（171〜175行）は実行時クラスの完全名の最後の `.` の後ろを取る。名前は、種類ではなく、その種類の先頭の項目の実行時クラスから取る（64行の `metrics.head._2.getClass`）。

Rust の `Metric`（`crates/actor-testkit/bundle/src/metrics_kit/metric.rs` 23〜32行（ed9fba5））は4つの列挙子だけを持つ。原典の8つの種類のうち、Rust が印字するのは次の4つであり、この順に出す。

| 順 | 原典の種類 | 入る Rust の列挙子 | 原典の行 |
|:---|:---|:---|:---|
| 1 | ゲージ（標準） | `AveragingGauge` と `FileDescriptorGauge` | `PekkoConsoleReporter.scala` 47行、`printGauge` 85〜87行 |
| 2 | `KnownOpsInTimespanTimer` | `KnownOpsInTimespanTimer` | `PekkoConsoleReporter.scala` 54行、128〜136行 |
| 3 | `HdrHistogram` | `HdrHistogram` | `PekkoConsoleReporter.scala` 55行、138〜153行 |
| 4 | `AveragingGauge` | `AveragingGauge` | `PekkoConsoleReporter.scala` 56行、155〜157行 |

- **`AveragingGauge` は2回出る。** 原典の `AveragingGauge` は `Gauge[Double]` でもある（`AveragingGauge.scala` の `extends Gauge[Double]`）ため、ゲージの種類（`value = ...`）と `AveragingGauge` の種類（`avg = ...`）の両方に現れる。
- **ファイルディスクリプタの3つはゲージの種類にだけ出る。** 原典では3つとも `Gauge` であり（`FileDescriptorMetricSet.scala` 35〜40行）、独自の種類には入らない。
- **カウンタ、Codahale のヒストグラム、メーター、タイマーは出さない。** Rust のレジストリにこれらの種類が無いため、原典で空の種類を出さない規則（63行）と同じ結果になる。

#### 見出しの名前（問い1の決定）

見出しの名前は原典の規則（`PekkoConsoleReporter.scala` 64行、171〜175行）どおり、その種類の先頭の項目の実行時クラスの名前にする。原典の実行時クラスは、Pekko の既定の Scala 2.13.18 でコンパイルした `FileDescriptorMetricSet.scala` から確かめた（`.expected` の `=== class names`）。

| Rust の項目 | 原典の実行時クラス | 見出しの名前 |
|:---|:---|:---|
| `Metric::AveragingGauge` | `org.apache.pekko.testkit.metrics.AveragingGauge` | `AveragingGauge` |
| 開数の `FileDescriptorGauge` | `FileDescriptorMetricSet.scala` 35行の無名クラス `...FileDescriptorMetricSet$$anon$1` | `FileDescriptorMetricSet$$anon$1` |
| 上限の `FileDescriptorGauge` | 38行の無名クラス `...FileDescriptorMetricSet$$anon$2` | `FileDescriptorMetricSet$$anon$2` |
| 比率の `FileDescriptorGauge` | 40行の `com.codahale.metrics.jvm.FileDescriptorRatioGauge` | `FileDescriptorRatioGauge` |
| `Metric::KnownOpsInTimespanTimer` | `...KnownOpsInTimespanTimer` | `KnownOpsInTimespanTimer` |
| `Metric::HdrHistogram` | `...HdrHistogram` | `HdrHistogram` |

ゲージの種類はキー順であるため、ファイルディスクリプタの3つだけなら先頭は `...file-descriptors-max` で、見出しは `-- FileDescriptorMetricSet$$anon$2 ` に `-` 45個が続く。前の版の問い1の案A（`-- FileDescriptorGauge`）は原典に無い名前なので採らない。Rust で同じ名前を作れるため、問い1はこれで閉じる。

#### 種類ごとの行

値の行は、原典の書式文字列をそのまま写す。空白の数は原典の文字列のとおりである。

**ゲージ**（`PekkoConsoleReporter.scala` 85〜87行）: `             value = {値}`（`value` の前に空白13）。`{値}` は `getValue` を `%s` で書いたものである。

| 項目 | 原典の値 | `%s` の結果 | 原典の行 |
|:---|:---|:---|:---|
| `AveragingGauge` | `Double`（和 / 個数） | `Double.toString`（`2.5`、`2.0`、`1.0E-4`、`NaN`） | `AveragingGauge.scala` の `getValue` |
| 開数・上限（unix） | `Long` | 10進の整数（`42`、`1024`） | `FileDescriptorMetricSet.scala` 35〜39行、55〜63行 |
| 開数・上限（非 unix） | 値は返らず、`getValue` が `ClassCastException` を投げる | 値の行は出ない（下の「非 unix のファイルディスクリプタ」） | `FileDescriptorMetricSet.scala` 48〜53行、61〜63行 |
| 比率（unix） | `Double`（開数 / 上限。上限が0なら `NaN`） | `Double.toString`（`0.041015625`。0.001 未満は `3.814697265625E-6` のような指数表記） | `FileDescriptorRatioGauge.java` 43〜45行、`RatioGauge.java` 41〜47行 |
| 比率（非 unix） | `Double.NaN` | `NaN` | `FileDescriptorRatioGauge.java` 46〜47行、`RatioGauge.java` 43〜44行 |

**`KnownOpsInTimespanTimer`**（`PekkoConsoleReporter.scala` 128〜136行）: 4行。

```
               ops = {getCount を %d}
              time = {elapsedTime ナノ秒の PrettyDuration}
             ops/s = {opsPerSecond を %2.2f}
               avg = {avgDuration ナノ秒の PrettyDuration}
```

値の定義は `KnownOpsInTimespanTimer.scala` 29〜46行である。`elapsedTime = stopTime.get - startTime`（42行）で、未停止では `stopTime` が0なので `0 - startTime`（`startTime = System.nanoTime`、29行）になる。`avgDuration = (elapsedTime.toDouble / expectedOps).toLong`（44行）、`opsPerSecond = expectedOps.toDouble / (elapsedTime.toDouble / 1_000_000_000)`（46行）である。`PrettyDuration` は `PrettyDuration.scala` 42〜61行で、`chooseUnit`（63〜73行）が日・時・分・秒・ミリ・マイクロのうち変換した値が0より大きい最初の単位を選び、どれも0以下ならナノ秒にする。値は `%.4g` を `Locale.ROOT` で書き（51〜55行）、単位は `ns`・`μs`・`ms`・`s`・`min`・`h`・`d`（75〜83行）である。したがって負のナノ秒は常に `ns` で、`%.4g` の指数表記になりうる。

原典で確かめた値（`.expected` の `=== timers`）:

| 操作回数 | 経過（ns） | `time` | `ops/s` | `avg` |
|---:|---:|:---|:---|:---|
| 10 | 1,234,567 | `1.235 ms` | `8100.01` | `123.5 μs` |
| 10 | 0 | `0.000 ns` | `Infinity` | `0.000 ns` |
| 10 | −123,456,789,012,345（未停止） | `-1.235e+14 ns` | `-0.00` | `-1.235e+13 ns` |
| 0 | 1,000 | `1.000 μs` | `0.00` | `1.068e+05 d`（`avgDuration` が `Long.MaxValue`） |
| 0 | 0 | `0.000 ns` | `NaN` | `0.000 ns` |
| 0 | −123,456,789,012,345 | `-1.235e+14 ns` | `-0.00` | 行は出ない。`avgDuration` が `Long.MinValue` になり、`.nanos` が `IllegalArgumentException` を投げる（`scala.concurrent.duration.FiniteDuration` は ±(2^63−1) ns まで） |

**`HdrHistogram`**（`PekkoConsoleReporter.scala` 138〜153行）: 9行。`count` と `median` は出さない（それがあるのは Codahale のヒストグラム用の `printHistogram`、89〜102行）。

```
               min = {getMinValue を %d} {単位}
               max = {getMaxValue を %d} {単位}
              mean = {getMean を %2.2f} {単位}
            stddev = {getStdDeviation を %2.2f}
              75% <= {getValueAtPercentile(75.0) を %d} {単位}
              95% <= {getValueAtPercentile(95.0) を %d} {単位}
              98% <= {getValueAtPercentile(98.0) を %d} {単位}
              99% <= {getValueAtPercentile(99.0) を %d} {単位}
            99.9% <= {getValueAtPercentile(99.9) を %d} {単位}
```

`stddev` だけ単位を付けない（144行）。`verbose` が `true` のときは、この9行の後ろに百分位の分布を続ける（151〜152行）。

**`AveragingGauge`**（`PekkoConsoleReporter.scala` 155〜157行）: `                avg = {getValue を %2.2f}`（`avg` の前に空白16）。

#### 改行

原典の行の終わりは、`%n`（`PekkoConsoleReporter.scala` 74〜157行の各行）と `println`（58・66・69・167行）であり、どちらも JVM の `line.separator`（Windows では CRLF、他では LF）である。百分位の分布だけは `AbstractHistogram.java` 1777・1789・1790・1825〜1831行の書式が `\n` を直に書くため、どのプラットフォームでも LF である。スクリプトは `-Dline.separator=$'\r\n'` で同じ報告を動かし、この混ざり方を確かめた（`.expected` の `=== crlf:` の節。CR を `<CR>` と書いている）。

Rust も同じにする。報告の行の区切りは `cfg(windows)` で `"\r\n"`、それ以外で `"\n"` とし、分布の表の行（見出し・空行・各行・`#[` の3行）は常に `"\n"` とする。CI の `windows-latest` で動くテストは、期待の文字列をこの区切りで組み立てる。

#### 出力の例

`.expected` から2つを抜き出す。どちらも報告の末尾には空行が2つ続く（ここでは省く）。

ゲージの種類と `AveragingGauge` の種類（`metrics-kit.avg-size` に 1, 2, 3, 4 を足した平均ゲージと、開数42・上限1024のファイルディスクリプタの3つ。`=== gauges: averaging gauge and file descriptors 42/1024`）。ゲージの見出しが `-- AveragingGauge` なのは、キー順の先頭が平均ゲージだからである。

```
-- AveragingGauge --------------------------------------------------------------
  metrics-kit.avg-size
             value = 2.5
  metrics-kit.file-desc.file-descriptors.file-descriptors-max
             value = 1024
  metrics-kit.file-desc.file-descriptors.file-descriptors-open
             value = 42
  metrics-kit.file-desc.file-descriptors.file-descriptors-ratio
             value = 0.041015625

-- AveragingGauge --------------------------------------------------------------
  metrics-kit.avg-size
                avg = 2.50
```

`HdrHistogram`（0〜4 を1回ずつ、最大 100,000,000、4桁、単位 `ns`、`verbose = true`。`=== HdrHistogram: 0..4, verbose`）。

```
-- HdrHistogram ----------------------------------------------------------------
  metrics-kit.hist.hdr-histogram
               min = 0 ns
               max = 4 ns
              mean = 2.00 ns
            stddev = 1.41
              75% <= 3 ns
              95% <= 4 ns
              98% <= 4 ns
              99% <= 4 ns
            99.9% <= 4 ns
       Value     Percentile TotalCount 1/(1-Percentile)

      0.0000 0.000000000000          1           1.00
      0.0000 0.100000000000          1           1.11
      0.0000 0.200000000000          1           1.25
      1.0000 0.300000000000          2           1.43
      1.0000 0.400000000000          2           1.67
      2.0000 0.500000000000          3           2.00
      2.0000 0.550000000000          3           2.22
      2.0000 0.600000000000          3           2.50
      3.0000 0.650000000000          4           2.86
      3.0000 0.700000000000          4           3.33
      3.0000 0.750000000000          4           4.00
      3.0000 0.775000000000          4           4.44
      3.0000 0.800000000000          4           5.00
      4.0000 0.825000000000          5           5.71
      4.0000 1.000000000000          5
#[Mean    =       2.0000, StdDeviation   =       1.4142]
#[Max     =       4.0000, Total count    =            5]
#[Buckets =           13, SubBuckets     =        32768]
```

#### キーの順序

- **標準のゲージはキー順である。** `ScheduledReporter.report()` が渡す `getGauges(filter)` は、`MetricRegistry.java` 533〜542行で `TreeMap` に入れて返す。順は `String.compareTo`、すなわち UTF-16 の符号単位の辞書順である。
- **独自の3種類はキー順ではない。** `PekkoMetricRegistry.filterFor`（`MetricsKit.scala` 212〜216行）は `MetricRegistry.getMetrics`（`MetricRegistry.java` 606〜608行、`ConcurrentHashMap` を包んだ `Map`）をそのまま辿るため、ハッシュ表の並びになる。`.expected` の `=== averaging gauges` の `avg` の節は `b-tiny`・`a-empty`・`c-quarter`・`e-eighth`・`d-whole` の順で、キー順ではないことを確かめた。原典のテストも文書もこの順を約束していない。

Rust では4つの種類のすべてをキー順に出す。オーナー指示（項目の並びはキー順）に従い、原典が約束していない順をキー順に確定させる選択であり、`pekko-semantics-first.md` の「許している範囲の中で選べる振る舞いを狭めることはずれにしない」に当たる。比較は UTF-16 の符号単位で行う。Rust の `BTreeMap` は UTF-8 のバイト順なので、U+10000 以上の文字と U+E000〜U+FFFF の文字が混ざると順が変わる（Java では U+1F600 が U+E000 より先、UTF-8 では逆。`.expected` の `=== key order` で確かめた）。そのため、種類に分けた後に UTF-16 の符号単位で並べ直す。

#### 書式の規則

| 書式 | 原典の結果 | Rust の作り方 |
|:---|:---|:---|
| `%d` | 10進、桁区切りなし | `i64`・`u64` の `Display` |
| `%s` の `Double` | `Double.toString`：`1e-3 <= abs(v) < 1e7` は小数、外は `1.0E-4` のような指数表記、整数値にも `.0`、`NaN`・`Infinity`・`-Infinity` | 同じ規則の関数を testkit に置く。最短の桁は Rust のもの（下の違いの表の2行目） |
| `%2.2f`・`%12.4f`・`%2.12f`・`%14.2f` | `Double.toString` の最短桁を HALF_UP で丸める（`0.125` は `0.13`、`1.125` は `1.13`）。負は `-` を付け、`-0.0` と負の小さい値は `-0.00`。`NaN`・`Infinity`・`-Infinity` はその綴り。幅は右寄せ | 最短桁を HALF_UP で丸める関数を1つ置き、幅は右寄せで埋める。Rust の `{:.2}` は2進の正確な値を偶数丸めする（`0.125` が `0.12`）ので使わない |
| `%.4g`（`PrettyDuration`） | 最短桁を HALF_UP で4桁に丸め、丸めた後の指数が −4 以上 4 未満なら小数、外なら `1.235e+14` の形。負は `-` を付ける | 正のナノ秒は `fraktor_actor::kernel::pretty_duration::PrettyDurationInput::Finite(..).pretty()` を使う（同じ規則）。0以下は `fraktor-actor` の `pretty_duration_format::format_g`（`pub(crate)` で非負だけを受ける）と同じ作りの関数を testkit に置き、負の値は `-` と絶対値の書式で書く。単位は常に `ns` |
| `Locale` | `PekkoConsoleReporter.scala` の `"...".format` は JVM の既定のロケール、分布は `Locale.US`（`AbstractHistogram.java` 1796・1802・1824〜1831行）、`PrettyDuration` は `Locale.ROOT` | 常に `.`（下の違いの表の3行目） |

#### ヒストグラムの値の求め方

- **百分位の9行。** `getValueAtPercentile`（`AbstractHistogram.java` 1432〜1454行）は、要求百分位を1ulp下げ（1435〜1436行）、`ceil(p × 全件数 / 100)`（1439〜1440行、1未満は1、1442行）を数え、累積件数がそれ**以上**になった最初の添字の値を返す（1446行の `>=`）。`p` が0なら階級の下端（`lowestEquivalentValue`）、それ以外は上端（`highestEquivalentValue`）である（1448〜1450行）。0〜4 の5件で 75% は、`ceil(3.75)` = 4 件目の値 3 になる。
  - **順位の式（原典の計算の順のまま写す）。** 原典は次の3つの段で数える。Rust もこの順のとおりに計算する。
    1. 1436行：`requestedPercentile = Math.min(Math.max(Math.nextAfter(percentile, Double.NEGATIVE_INFINITY), 0.0D), 100.0D)`。1 ulp 下げてから、0〜100 に収める。
    2. 1439〜1440行：`(long) Math.ceil((requestedPercentile * getTotalCount()) / 100.0D)`。百分位に全件数を**掛けてから** 100 で**割り**、切り上げる。
    3. 1442行：1 未満は 1 にする。
  - Rust の対応は `f64::next_down`（1 ulp 下げ。`Math.nextAfter(x, NEGATIVE_INFINITY)` と同じ）、`clamp(0.0, 100.0)`、`(p * total as f64) / 100.0` の `ceil`、`max(1.0)` である。`(p / 100.0) * total` のように割ってから掛ける順にしない。
  - ff00fe4 の本番（`console_reporter.rs` 318行（ff00fe4））は `((percentile / 100.0) * self.total as f64).ceil().max(1.0)` で、1 ulp の補正が無く、計算の順も逆である。原典と違う値が出る。
    - 例：値 1 を999件と値 2 を1件入れると、原典は `99.9% <= 1 ns`、本番は `99.9% <= 2 ns` を出す。
  - **どの形が原典とずれるか。** 全件数 n を動かし（いまの本番の形は 1〜10^6、ほかの2つの形は 1〜10^8）、報告に出る5つの百分位（75・95・98・99・99.9）について、Python で3つの形を原典の式と比べた（2026-11-28）。
    - いまの本番の形 `ceil((p / 100) × n)`：99.9 で 991 件ずれる（n = 1000・2000・3000……）。
    - 順だけ直して 1 ulp を下げない形 `ceil((p × n) / 100)`：99.9 で 4198 件ずれる（最初は n = 41000。原典の順位 40959 に対し 40960）。
    - 1 ulp を下げて順を直さない形 `ceil((nextAfter(p) / 100) × n)`：ずれは 0 件。そのため、この形と原典の違いはテストでは捕まえられない。順は、テストではなく上の式で決める。
    - どの形も、75・95・98・99 のずれは 0 件だった。
    - 捕まえる入力は §15 の R24（n = 1000）と R25（n = 41000）である。
- **原典と同じ振る舞い（直さない）。一つの値の件数が 2^53 前後になると、詳細表示の分布の表が終わらない。** 原典と同じ所で止まるので、原典とのずれではない（PR #354 のレビューのスレッド PRRT_kwDOVqFd6869BW72 への答え。直さないのは運用担当の決め、2026-11-28）。
  - HdrHistogram 2.2.2 の `PercentileIterator` では、次の百分位を `percentileLevelToIterateTo += 100.0 / percentileReportingTicks` で進める（`PercentileIterator.java` 78〜82行）。100 のすぐ手前では、この足す量が `double` の刻みより小さくなるので、百分位が進まなくなる。
  - 一方、累積の百分率 `(100.0 * totalCountToCurrentIndex) / arrayTotalCount`（89行）は 100.0 に丸まる。そのため、90行の `>=` は同じ添字で真のままになり、同じ行が出続ける。
  - レビューの読み手が、有効数字4で `updateWithCount(1, 2^53)` と `update(2)` を入れた入力で確かめた。原典の JVM（`PekkoConsoleReporter` 経由）は 20 秒で終わらず、百分位は 99.99999999999996 で止まった。fraktor（ff00fe4）も同じ百分位の行を繰り返した。詳細表示なしなら、どちらも終わる。
  - 有限で終わらせると原典に無い振る舞いになる。入れるときは、issue を立てて `docs/pekko-differences.md` に足してから設計する。
- **`mean` と `stddev`。** `getMean`（1385〜1397行）は各階級の中点（`medianEquivalentValue`）× 件数の和を全件数で割る。`getStdDeviation`（1404〜1418行）は同じ中点からの偏差の二乗 × 件数の和を全件数で割った平方根である。どちらも全件数0では0。
- **分布の表。** 見出しは `%12s %14s %10s %14s\n\n`（1777行）、行は `%12.{桁}f %2.12f %10d %14.2f\n`、100%の行は `%12.{桁}f %2.12f %10d\n`（1789〜1790行）、末尾の3行は 1824〜1832行である。`{桁}` は有効数字の桁数。
  - 末尾の3行の書式は次のとおりである。`Mean`・`StdDeviation`・`Max` の小数の桁も、データの行と同じく有効数字の桁数である。4 に決め打ちしない。
    - 1824〜1827行：`#[Mean    = %12.{桁}f, StdDeviation   = %12.{桁}f]\n`
    - 1828〜1830行：`#[Max     = %12.{桁}f, Total count    = %12d]\n`
    - 1831〜1832行：`#[Buckets = %12d, SubBuckets     = %12d]\n`
  - `{桁}` が0なら、Java の `%12.0f` は小数点を出さない（HALF_UP で整数に丸める）。たとえば 384.1667 は `         384` になる。
  - 有効数字5で値が大きいと、幅 12 をはみ出す（例：`#[Max     = 1000003.00000`）。原典も同じようにはみ出すので、そのまま写す。
  - 原典を動かして得た例は `.expected` の `=== HdrHistogram: 5 significant digits, verbose` と `=== HdrHistogram: 0 significant digits, verbose` の節にある。
  - ff00fe4 の本番（`console_reporter.rs` 376〜379行（ff00fe4））は、`Mean`・`StdDeviation`・`Max` を `format_fixed(.., 4, 12)` で4桁に決め打ちしているので、有効数字が4以外のときは原典と違う。データの行は既に `snapshot.sigfig()` の桁で書いている。各行の値は `valueIteratedTo / 1.0`（1797行）、百分位は `percentileLevelIteratedTo / 100`（1798行）、累積件数（1799行）、`1/(1 − 百分位/100)`（1800行）である。
- **分布の刻み。** `PercentileIterator.java` の刻みは、`percentileLevelToIterateTo` に `100 / (5 × 2^(floor(log2(100 / (100 − 現在の百分位))) + 1))` を足して進む（78〜82行）。各値の添字で、`100 × 累積件数 / 全件数 >= 次の百分位` であれば（`PercentileIterator.java` 86〜91行。件数0の添字は飛ばす）その添字の値の上端（`AbstractHistogramIterator.java` 133〜135行）で行を出し、同じ添字のまま次の百分位を試す（`AbstractHistogramIterator.java` 75〜98行）。全件数を数え終えた後に、同じ値で百分位100の行をもう1つ出して止まる（`PercentileIterator.java` 50〜58行）。

Rust の `hdrhistogram` 7.6.0 の `iter_quantiles(5)` は、この刻みと値が原典と一致しない。0〜4 の5件で実測すると、クレートは14行、原典は15行であり、百分位 0.6 の行（原典は値2・累積3、クレートは値3・累積4）、0.8 の行（原典は値3・累積4、クレートは値4・累積5）が違い、原典の 0.825 の行がクレートには無い。そのため分布はクレートの `iter_quantiles` を使わず、`iter_recorded()` の（値、件数）の列から上の規則で組み立てる。`value_at_percentile` も使わず同じ累積から求め、`mean` と `stddev` も上の式で求める。

`iter_recorded()` の1歩は、件数が0でない1つの添字である。各歩の `IterationValue` から次の2つだけを使う（hdrhistogram 7.6.0 の `src/iterators/mod.rs`）。

- **値** は `value_iterated_to()`（114行）である。`iter_recorded()` では、その添字の値の階級の上端（`highest_equivalent(value_for(index))`、226〜228行）になる。原典の `AbstractHistogramIterator` の `valueIteratedTo` と同じく上端である。百分位の9行と分布の表の値には、これをそのまま使う。`mean` と `stddev` には、この値から `median_equivalent(...)` で中点を取って使う（原典 `getMean` 1385〜1397行の `medianEquivalentValue`）。
- **件数** は `count_at_value()`（137行）、すなわちその添字の件数である。分布の表の `TotalCount` と百分位の判定は、これを先頭から足した累積の件数を使う。`count_since_last_iteration()`（142行）は使わない。

原典は `getData` でヒストグラムを複製してから読む（`HdrHistogram.scala` 58行）。Rust も同じにし、`Mutex` の中では `hdrhistogram::Histogram` を複製するだけにして、読み取りと出力は複製の上で行う。そのため `HdrHistogram` に非公開の `with_snapshot`（複製を渡して閉包を呼ぶ）を置き、いまの `report_values` と `PERCENTILES`（`crates/actor-testkit/bundle/src/metrics_kit/hdr_histogram.rs` 27行、165〜173行（ed9fba5））は置き換える。`min`・`max`・`unit`・`count` の公開メソッドはそのまま残す。

#### 未停止のタイマー（問い2の決定）

公開 API とコンソールは #337 で同じ符号付き経過値と計算式を使う。タイマーが停止するまで、経過値は構築時に決まった値を保つ。

- **開始時刻の読み。** 原典の `startTime` は `System.nanoTime` の値であり、その起点は Java の契約で「固定だが任意」である。Rust の `Instant` は数値を取り出せないため、`KnownOpsInTimespanTimer` に構築時の `SystemTime::now()` の `UNIX_EPOCH` からのナノ秒（`i64`）を非公開で持たせ、未停止の報告の `elapsedTime` を `0 - その値` とする。`duration_since(UNIX_EPOCH)` の `as_nanos()` は `u128` なので、`i64` へは `i64::try_from(..).unwrap_or(i64::MAX)` で飽和させる（`as i64` は上位を切り捨てて負や小さい値になるので使わない）。`UNIX_EPOCH` より前の時計（`duration_since` が `Err`）は0とする。`i64::MAX` ナノ秒は 2262-04-11 に当たるので、飽和はそれ以降に起きる。2026年の値は約 1.8×10^18 であり、`time = -1.8xxe+18 ns`、`ops/s = -0.00`、操作回数が10なら `avg = -1.8xxe+17 ns` になる。指数が18になるのは、値が 10^18（2001-09-09）以上で飽和の前（2262-04-11）までの間である。数字は原典でも機械の時計で変わるので、テストは構築の前後に読んだ時計から期待の範囲を決める（§15 の R13）。
- **停止後の経過。** 単調時計 `Instant` の差を ns に換算し、先に `i64::MAX` に飽和させてから平均・処理率を計算する。原典の Long 減算は上限で折り返すため、上限を超えると符号も異なる。
- **`avg` が `i64::MIN` になる場合**（負の経過で操作回数0の場合など。経過が −MAX で1件、または MAX で −1件でも f64 の丸めで MIN になる）。原典は `IllegalArgumentException` で報告が止まる（上の表の最後の行）。Rust は `ops/s` の行まで書いてから `ConsoleReporter::report` が `Err`（`io::ErrorKind::InvalidInput`）を返す。`as i64` の変換は Java の `toLong` と同じく飽和し、`NaN` は0になる。
- **採取の単位。** 各 getter は呼び出しごとに経過値を一度読む。並行する停止を挟む複数の getter は別の状態を読みうる。一方、同一報告内の同じタイマーの各行は一組の件数・経過値から計算する。Pekko は行ごとに getter を呼ぶ。

#### 非 unix のファイルディスクリプタ

原典の開数と上限のゲージは、`UnixOperatingSystemMXBean` のメソッドハンドルを `(Object)Object` の形に変えて呼ぶ（`FileDescriptorMetricSet.scala` 48〜53行、61〜63行）。`com.sun.management.UnixOperatingSystemMXBean` は Windows の JVM でもクラスとして存在するため `findVirtual` は成功する。Windows の OS Bean はこのインタフェースを実装しないため、`invokeExact` の引数の型変換で `ClassCastException` が投げられる。スクリプトで、`UnixOperatingSystemMXBean` を実装しない Bean を渡して確かめた（`.expected` の `=== gauges: file descriptors on a non-unix bean`）。報告は見出しと先頭の項目のキーの行まで出て、`getValue` の例外が `report` から外へ出る。比率のゲージは `FileDescriptorRatioGauge.java` 43〜47行で `NaN` を返すので、比率だけなら `value = NaN` が出る（`=== gauges: the ratio alone on a non-unix bean`）。原典の `FileDescriptorMetricSetSpec.scala` 31〜32行も、Bean が `UnixOperatingSystemMXBean` でなければ値の検査を `cancel` する。

Rust は報告をこれに合わせる。開数と上限の読みが無い（非 unix）とき、そのゲージの値の行は書かず、`ConsoleReporter::report` は `Err`（`io::ErrorKind::Unsupported`）を返す。それまでに書いた見出しとキーの行はそのまま残る。比率の読みは非 unix でも `NaN` であり、比率の項目まで書き進んだとき（比率だけを報告するとき）は `value = NaN` と書く。3つがそろっているときは、キー順の先頭の上限（`...-max`）で止まるので、比率の行は出ない（`.expected` 39〜42行、§15 の R6）。

#338 の差は PR #528 で解消した。公開ゲージは非 Unix の開数・上限の取得失敗を `Err(Unsupported)` で返す。手動の `report_metrics()` もこの失敗で報告が止まれば同じエラーを返す（§2「報告の失敗の扱い」）。

#### 報告の作りと、確かめる口

報告を「読む」と「書く」の2段に分ける。

1. **読む。** `ConsoleReporter::report` は、受け取った写像の各項目から、印字に要る値だけを持つ非公開の読み（次の形）を作る。計測値を読むためのロック、OS、時計へのアクセスはこの段で行う。ヒストグラムは `with_snapshot` の複製を持つ。ファイルディスクリプタの取得に失敗した場合は、見出し名と元のエラーを保持する。
2. **書く。** 読みの列と `verbose` と行の区切りだけを受ける非公開の関数が、種類に分け、UTF-16 の順に並べ、見出しと行を書く。取得失敗に達したら、該当キーの行を書き終えた時点で元のエラーを一度だけ取り出す。値と後続の行は書かず、flush にも進まない。先に書き込みが失敗すれば、そのエラーで報告が止まる。

```rust
// 非公開（pub(crate) 以下）。名前と置き場所は実装の担当が syn-check の決まりに従って決める。
enum MetricReading {
  AveragingGauge { value: f64 },                           // 見出し AveragingGauge
  FileDescriptor(FileDescriptorReading),
  KnownOpsInTimespanTimer { ops: i64, elapsed_nanos: i64 }, // 未停止は 0 - 開始時刻の読み
  HdrHistogram { snapshot: hdrhistogram::Histogram<u64>, unit: String },
}
enum FileDescriptorReading {
  Open(Option<u64>),   // 見出し FileDescriptorMetricSet$$anon$1。テストでは None で非 Unix 相当を作れる
  Max(Option<u64>),    // 見出し FileDescriptorMetricSet$$anon$2
  Ratio(f64),          // 見出し FileDescriptorRatioGauge
  Failed { banner_name: &'static str, error: std::sync::Mutex<Option<io::Error>> },
}
fn render(readings: &[(String, MetricReading)], verbose: bool, line_separator: &str,
  output: &mut dyn Write) -> io::Result<()>;
```

これに伴い、`FileDescriptorGauge` に種類と値を返す非公開の口（例: `pub(crate) fn reading(&self) -> FileDescriptorReading`）を足す。タイマーの報告には公開の `elapsed()` で採取した符号付きナノ秒を使う。`FileDescriptorKind`（`file_descriptor_gauge.rs` 21〜25行（ed9fba5））と `Metric::FileDescriptorGauge` の公開の形は変えない。

確かめる口は2つになる。

- **単体テスト**（`console_reporter.rs` に `#[cfg(test)] #[path = "console_reporter_test.rs"] mod tests;` を置く、このクレートの慣例の形）は、読みを手で作って `render` を呼ぶ。ファイルディスクリプタの値（42・1024・0.041015625、非 unix の `None`）とタイマーの経過時間（0、1,234,567、負の値）を注入でき、期待の文字列を完全一致で比べられる。区切りも `"\n"` と `"\r\n"` の両方を渡せる。
- **結合テスト**（`crates/actor-testkit/bundle/tests/` の新しいファイル）は、公開の `ConsoleReporter::new(verbose)` と `report(&self, metrics: &BTreeMap<String, Metric>, output: &mut dyn Write) -> io::Result<()>`（`console_reporter.rs` 38・49行（ed9fba5））と `Vec<u8>` で動かす。値が入力で決まる `AveragingGauge` と `HdrHistogram` は完全一致で比べる。OS と時計を読む項目は、テストが同じ値を自分で読んで期待を決める。ファイルディスクリプタの上限はテストが読んだ `getrlimit` の soft と完全一致、開数と比率は形で比べる（R6w）。止めたタイマーの `time` と `avg` は公開の `elapsed()`・`avg_duration_nanos()` から `PrettyDurationInput` で作った文字列と完全一致、`ops/s` は形と差で比べる（R14）。止めていないタイマーは、構築の前後に読んだ時計から決めた範囲で比べる（R13）。

`with_output` は `MetricsKit` 側に既にあり（`metrics_kit_value.rs` 168行（ed9fba5））、`ConsoleReporter` には足さない。

#### 原典と違う点

Rust で同じにできないもの、または直すのに公開 API の判断が要るもの。

| 違い | 理由 | 原典の行 |
|:---|:---|:---|
| `Double.toString` の最短の桁 | Rust 側で同じ規則を実装するが、最短の桁は Rust のものを使う。JDK 19 以降は同じ最短表現で、JDK 18 以前は同じ値でも桁が増えることがある。JDK の版による差であり、Rust で一つに決める | `AveragingGauge.scala` の `getValue`、`PekkoConsoleReporter.scala` 86行 |
| `Locale` | 原典の `"...".format` は JVM の既定のロケールを使うため、小数点が `,` のロケールでは Pekko も `,` を出す。Rust は常に `.` である。CI のロケールでは差は出ない | `PekkoConsoleReporter.scala` 74〜157行 |
| タイマーの開始時計・停止差分・採取単位 | 未停止の既定時計は Unix epoch、停止後は派生計算前に飽和。Pekko は任意原点と Long の折り返しを使う。並行停止時の報告の読みも異なる（§2「未停止のタイマー」、#337） | `KnownOpsInTimespanTimer.scala:29-46`、`PekkoConsoleReporter.scala:132-135` |
| ファイルディスクリプタの上限の値（JVM の環境の違い） | Pekko の振る舞いは soft を返すことであり、Rust はそれを写す。原典の JVM は起動時に `-XX:+MaxFDLimit` でプロセスの soft を上げるので、同じ環境でも値が違う（soft が 1024 や無制限でも 1048576 になる）。これは JVM が自分のプロセスにすることで、ライブラリはプロセスの rlimit を書き換えない（#340、2026-11-28）。直さない | `FileDescriptorMetricSet.scala` 51〜53・58〜59行 |
| `measure_file_descriptors` の衝突 | 原典の `registerAll` は1件ずつ登録するため、途中のキーが衝突すると先行登録分が残り、文面は `A metric named <key> already exists` になる。以前の Rust 実装は事前の全件検査で全か無か（旧 I8）としていた（#351）。#351 で原典どおり `open` → `max` → `ratio` の順に 1 件ずつ登録し、衝突時点で先行登録分を残したまま `"A metric named <key> already exists"` を返すよう修正した（原典の `MetricsPrefix` 経由の反復順は `mutable.HashMap` のハッシュ順で決定的でないため、fraktor は `FileDescriptorMetricSet` の定義順を採る） | `MetricsKitOps.scala:105-106`、`FileDescriptorMetricSet.scala:34-40`、`MetricRegistry.java` 164〜169・595〜603行 |
| `hdr_histogram` の種類の衝突と不正な引数 | 原典は種類の衝突でも構築するので、引数が不正なら構築子の例外が先に出る。以前の Rust 実装は検証前に `KindConflict` を返していた（#352）。[#452](issue-452-metric-kind-conflict.ja.md) で要求側の構築を先に行うようにした | `MetricsKit.scala` 165〜175行、`MetricsKitOps.scala` 59〜66行、`HdrHistogram.scala` 34行 |
| `report_and_clear_metrics` の write・flush 失敗後の登録 | Pekko は通常の出力エラーを `PrintStream` が吸収し、報告が正常に戻ると計測を消す。Rust は write の失敗で出力を打ち切り、write・flush の各失敗後に登録を復元する。次の報告にも計測が出る。PR #528 が現行の復元を検査している。この差は #530 で扱う | `MetricsKit.scala` 96〜99・108〜111行、`PekkoConsoleReporter.scala` 28・58〜59行 |
| 報告中の同名・同型ゲージの取得 | Pekko は既存のゲージを返す。Rust は報告前に登録を取り出すため、新しいゲージを作る。旧ゲージに11を入れ、報告中に同じ名前と型で取得したゲージに33を加えると、Pekko では両方が22、Rust では旧11・新33になる。この差は #531 で扱う | `MetricsKit.scala` 165〜175行、`MetricsKitOps.scala` 38行 |
| 停止のときの最後の報告 | 原典の `ScheduledReporter.stop()` は、`start` 済み（`scheduledFuture != null`）なら最後に `report()` を1回呼ぶ。そのため、定期報告を有効にした kit では、停止のたびに報告が1つ多く出る。Rust の `shutdown_metrics()` とドロップは出さない。この PR（#299）では扱わず、#364 で扱う（§6 の停止の手順にも報告の段が要る） | metrics-core 4.2.40 `ScheduledReporter.java` 218〜252行（最後の報告は 223〜230行）、`MetricsKit.scala` 161〜163行 |

PR #354 で報告の整数表記と見出しを原典に合わせ、列挙用のディスクリプタ1本を開数から除いた。PR #528 では、公開ゲージも開数と上限を整数で返し（#353）、公開ゲージと手動報告が取得失敗を返すようにした（#338）。

#### 定期報告スレッド

定期報告（Console レポーターが有効であり、かつ `scheduled_report_interval` が 0 より大きい場合）は標準ライブラリのスレッドで回す。これはアクターの dispatcher ではなく、レポーター自身のスレッドであり、[Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) の実行器とは無関係である（§8）。既定値では間隔が 0 のためスレッドは起動しない。スレッドと本体は、レジストリ・停止フラグ・出力先を含む共有状態を `Arc` で共有し、レジストリは `Mutex<BTreeMap<String, Metric>>` とする。スレッドの待ちは `thread::sleep` ではなく、停止フラグと対になった `Condvar::wait_timeout_while`（述語は「フラグが立っていない」）とし、`shutdown_metrics()` が呼ばれたら長い間隔の途中でも即座に目覚めて終わる。スレッドはフラグの確認のために停止ロックを取るが、報告はロックを解放してから行うため、報告の途中でも停止側はフラグを立てられる。`shutdown_metrics()` は冪等であり（2回目以降は何もしない）、呼ばれないまま `MetricsKit` がドロップされた場合も、`Drop` が同じ停止手順（停止ロックの中でフラグを立て、解放して Condvar で起こし、ハンドルの状態を見て、スレッドを接合するか接合の完了を待つ）を行うため、スレッドは残らない。このライフサイクルは状態遷移であるため、Quint で検査する（§6）。テストから出力を差し替えられるよう、出力先は `with_output` 構築子で `Box<dyn Write + Send>` を受け取り、`new` では標準出力にする。

#### 停止の境界

停止の保証の境界は、停止フラグを立てた時点ではなく、`shutdown_metrics()`（または `Drop` の停止手順）が戻った時点である。スレッドは報告の前に停止フラグを読むため、停止要求の直前に始まっていた報告は、停止手順が戻る前に完了することがある。戻った後に新しい報告が始まることはない。並行して `shutdown_metrics()` を呼んだ場合も、全ての呼び出しがスレッドの終了を待ってから戻る（接合中の呼び出しは完了を待つ）。

#### 出力のロックの契約

報告は2つのロックをこの順に取る。

1. **出力の `Mutex`。** `MetricsKit` が持つ `output: Mutex<Box<dyn Write + Send>>`（`metrics_kit_value.rs` 43行（ed9fba5））を、`report_snapshot`（64〜70行、取るのは68行）が報告の間だけ取る。報告スレッドの報告も、呼び出し側の `report_metrics()` と `report_and_clear_metrics()` も同じ口を通る。呼び出し側がこの `Mutex` を外から持つ口は無い。
2. **書き手のロック。** 出力の `Mutex` の中で、書き手（`Write`）の呼び出しが取るロックである。呼び出しは、各 `write` と、報告の最後の `flush`（`console_reporter.rs` 156行（ff00fe4））である。`flush` だけで取る書き手もあるので、`write` に限らない（レビューの読み手が、`write` では取らず `flush` で共有の `Mutex` を取る書き手で確かめた。その `Mutex` を持ったまま `report_metrics()` を呼ぶと、報告スレッドが無くても戻らない）。
   - `MetricsKit::new` の書き手は標準出力である。`Stdout` の `write` と `flush` は再入できる `StdoutLock` を取る。どのスレッドも `std::io::stdout().lock()` で同じロックを持てる。
   - `with_output` に渡す書き手は、呼び出し側も持てるロックを取ることがある。既存のテストの `CapturedOutput` は `Arc<Mutex<Vec<u8>>>` で、この `Mutex` は再入できない。
   - ロックを取らない書き手もある（いつも失敗する書き手など）。

あるスレッドが書き手のロックを持ったまま次のどれかを呼ぶと、行き詰まり**うる**。必ず行き詰まるわけではなく、そのときの報告スレッドの位置と、書き手のロックの種類による。

- **`shutdown_metrics()` を呼ぶか、kit をドロップする。**
  - 行き詰まるのは、報告スレッドが報告の途中にあるとき（フラグを読んだ後で、出力の `Mutex` を持って、またはこれから持って書き手のロックを待つとき）である。報告スレッドは書き手のロックを待ち、停止の手順はスレッドの終了を待つ。
  - 報告スレッドが待機中なら、スレッドはフラグを見て報告せずに終わるので、停止は戻る。報告スレッドが無いとき（Console が無いか、間隔が0）も、すぐ戻る。
- **`report_metrics()` か `report_and_clear_metrics()` を呼ぶ。** 停止とは関係なく起きる。
  - 報告スレッドがそのとき出力の `Mutex` を持って書き手のロックを待っていれば、行き詰まる。呼び出し側は書き手のロックを持って出力の `Mutex` を待つので、ロックの順が逆になる。
  - 書き手のロックが再入できない場合は、Console が有効なら、報告スレッドの有無によらず必ず行き詰まる。呼び出し側が自分を待つからである。
  - 再入できる `StdoutLock` で、報告スレッドが書き手のロックを待っていなければ、戻る。

レビューの読み手が実測で確かめた（2026-11-28）。`StdoutLock` を持ったまま、Console があり間隔が0の kit で `report_metrics()`・`shutdown_metrics()`・ドロップを呼ぶと、どれも戻った。間隔 3600 秒でスレッドが待機中のときの `shutdown_metrics()` も戻った。

別のスレッドが書き手のロックを持っているだけなら、そのスレッドが手放すまで遅れるだけで、行き詰まりにはならない。ただし、遅れで済むのは、そのスレッドが停止や報告の完了を待たずにロックを手放せる場合に限る。そのスレッドが、停止や報告をしているスレッドを待つ（`join`、チャネル、`Condvar` など）と、待ちの輪になる。これはこの kit の外の待ちなので、kit の側では防げない。呼び出し側が避けるものとして、契約の外に置く。

書き手の呼び出しの中から同じ kit を呼び返すことも、行き詰まりうる。書き手の `write` と `flush` は報告の中で呼ばれ、そのとき報告は出力の `Mutex` を持っているからである。

- **停止かドロップを呼ぶ。** 停止の手順は報告スレッドの終了を待つ。そのとき報告スレッドが出力の `Mutex` を待っていれば、待ちの輪になる。
  - レビューの読み手が確かめた。間隔 1 ms の kit で、名前 `manual` のスレッドから `report_metrics()` を呼び、その最初の `write` で 30 ms 待ってから同じ kit の `shutdown_metrics()` を呼ぶと、3秒待っても戻らなかった。
  - 報告スレッド自身の書き込みから停止を呼ぶと、スレッドが自分を接合することになる。
- **`report_metrics()` か `report_and_clear_metrics()` を呼ぶ。** 出力の `Mutex` は再入できないので、同じスレッドが自分を待つ（コードを読んで確かめた。走らせてはいない）。
- **登録はよい。** 登録（§15 の R12）はレジストリの `Mutex` しか取らず、出力の `Mutex` に関わらない。

そのため契約は次の2つとする。

1. **「書き手のロックを持っているスレッドは、そのロックを手放してから、`shutdown_metrics()`・kit のドロップ・`report_metrics()`・`report_and_clear_metrics()` を呼ぶ」。** 書き手のロックとは、`new` では `StdoutLock`、`with_output` では渡した書き手が `write` と `flush` の中で取るロックである。別のスレッドが持つことは禁じない（kit の外の待ちは上のとおり）。
2. **「書き手の呼び出し（`write`・`flush`）の中から、同じ kit の `shutdown_metrics()`・ドロップ・`report_metrics()`・`report_and_clear_metrics()` を呼ばない」。** 同じ kit への登録はよい。

ed9fba5 の本番の文書（`metrics_kit_value.rs` 149〜154行（ed9fba5））の「no `StdoutLock` may be held while `shutdown_metrics` runs or the kit is dropped」は、この契約と3点で違っていた。どのスレッドにも禁じているので広すぎる。`report_metrics()` と `report_and_clear_metrics()` が入っていない。`with_output` の書き手のロックが入っていない。

ff00fe4 の本番の文書（`metrics_kit_value.rs` 149〜160・173〜175行（ff00fe4））は、この3点を直した。それでも、次の4点が契約と違う。

- 書き手のロックを「`write` の中で取るロック」とだけ書き、`flush` が無い。
- 「so a thread that holds the writer's lock across one of those calls deadlocks」と、必ず行き詰まるように書いている。
- 「Another thread holding the writer's lock does not deadlock; that only delays …」に、そのスレッドが停止や報告を待つ場合の但し書きが無い。
- 2つ目の契約（書き手の呼び出しの中からの停止・ドロップ・報告）が無い。

本番の文書の直しは、本番の担当へ申し送る（§15 の末尾）。

1つ目の契約と、それを守る限り待ちの輪ができないことは、`console_reporter.qnt` で検査する（§6）。

- 出力の `Mutex` は `outputMutex`、書き手のロックは `writerLock`、書き手の種類は `writer`（`NoSharedLock`・`ReentrantLock`・`PlainLock`）である。
- 契約は `beginShutdown`・`beginDrop`・`beginReport` のガードで、不変条件 `noStopOrReportHoldsTheWriter` で表す。
- 行き詰まりは、ガードとは別に定義した待ちの輪 `deadlocked` と、不変条件 `noDeadlock` で表す。
- `write` と `flush` は、どちらも同じ `writerLock` を通る1回の書き込みにまとめた（§6 (d)）。

2つ目の契約（書き手の呼び出しからの再入）と、kit の外の待ちは、モデルに無い（§6 (d)）。

#### 報告の失敗の扱い

`ConsoleReporter::report` はファイルディスクリプタの取得、write、flush、整形（タイマーの `avg` が `i64::MIN` のとき）のうち、報告を止めた原因の `io::Error` を返す。手動の `report_metrics()` は、報告を止めた原因がファイルディスクリプタの取得失敗なら元の `Err` を返す。write・flush・整形で報告が止まった場合や、レポーターが無効な場合は `Ok(())` を返す。手動報告では計測は登録されたまま残る。定期報告はその回に失敗しても次の周期に進む。

`report_and_clear_metrics()` は、レジストリから報告対象を取り出して出力する。flush まで成功すると、出力のロックを解放してからレジストリの `Mutex` を取り、そこにある計測をすべて消す。このロックを取るまでに登録された計測も消える。レポーターが無効な場合は出力せず、同じ手順で消す。

取得・write・flush・整形のいずれかで報告に失敗した場合は、取り出した計測のうち、同じキーで再登録されていないものをレジストリに戻す。報告中の新しい登録はそのまま残る。出力の途中で失敗した場合、既に出力された行が再報告で重複することがある。消去と復元の手順はテストで確かめる（§6、§15）。

### no_std の判断

`fraktor-testkit` は no_std のクレートではない（`#![no_std]` を持たず、スレッドと時刻と標準入出力を使うテスト支援専用のクレートである）。原典の metrics も、ファイルディスクリプタ、実時間（`System.nanoTime`）、標準出力への報告という std と OS の機能に依存する内部ユーティリティであり、actor の kernel に属さない。したがって新しいモジュールは `fraktor-testkit` の中で std を使い、`fraktor-actor` の kernel（`core` と `alloc` だけ）の no_std は変更によって影響を受けない。時刻は port 越しにせず `std::time::Instant` を直接使う。これは kernel の規約（Clock や Scheduler の port）ではなく、testkit の既存の実装（実時間を直接読む `TestLatch` など）と同じ扱いである。

## 3. 守る性質（不変条件）

- **I1（キーの整形の一貫性）。** `MetricKey` のパスは、生成（`from_string`）と連結（`child`）のどちらでも、原典の `sanitizeMetricKeyPart` を通した部品だけから組み立てる。整形の順序は原典どおりで、先に `"..."` を `"…"`（U+2026）に置き、次に `"."` を `"-"` に、`]`・`[`・`(`・`)`・`<`・`>` を `"|"` に、空白を `"-"` に、`"/"` を `"-"` に置く。ここでいう空白は原典の `.replaceAll(" ", "-")` どおり ASCII の半角スペース（U+0020）だけであり、タブ・改行・全角スペース（U+3000）は置換しない（`char::is_whitespace()` で広く解釈しない）。
- **I2（レジストリの一意性）。** 1つのキーに登録できる計測は1つだけである。原典の `getOrRegister`（`MetricsKit.scala` 165〜175行）を使う `average_gauge`・`timed_with_known_ops`・`hdr_histogram` では、同じキーで同じ種類を再び求めると、既存のハンドルが返り、状態は共有される。同じキーで違う種類を求めると、要求側を一度構築する。失敗なら構築エラーをそのまま返し、成功なら `MetricsError::KindConflict` を返す。どちらも登録済みのハンドルとその状態を保つ（[#452 の設計](issue-452-metric-kind-conflict.ja.md)）。原典の `registerAll` を使う `measure_file_descriptors` は再利用せず、3キーのどれかが既存なら、種類によらず `MetricsError::InvalidArgument` になる（§2 の判断4、I8）。
- **I3（平均の定義）。** `AveragingGauge::value` は、加えられたすべての値の合計を個数で割ったものに等しい。一括の加算（`add_slice`）は、要素ごとの加算と同じ結果になる。個数が 0 のときは原典どおり `NaN` である（`0.0 / 0.0`。原典の `LongAdder` の和と個数でも同じになる）。
- **I4（ヒストグラムの件数と記録できる範囲）。** 成功した `update` の回数と `count` は常に等しい。範囲外の値で失敗した `update` は件数を変えない。記録できる値の下限は `0` である。上限は、構築時に決めた追跡可能な最大値そのものではなく、対数バケットの上界（その最大値を含むバケットの等価階級の上限）である。これは原典の Java 版 HdrHistogram と、方法 A の `hdrhistogram` クレートの両方に共通する振る舞いであり、たとえば最大値 `100_000_000`・有効数字4桁では、記録できる上限は `134_217_727`（`2^27 - 1`）であり、`100_000_001` も記録でき、`134_217_728` から範囲外のエラーになる。追跡可能な最大値で厳密に弾く狭めはしない（原典準拠）。
- **I5（タイマーの一回限り）。** クローン間で停止状態を共有し、最初の `stop()` が時刻を固定して true、以後は false を返す。件数は常に expected_ops。3つの getter は停止前後とも数値を返す。未停止の開始時計が epoch 以前の場合と停止差分がゼロの場合はどちらも経過値が 0 になる。停止状態は符号やゼロだけでは判定できない。
- **I6（消去の完全性）。** `clear_metrics` の後はレジストリが空になり、同じキーで新しい計測を作り直せる（原典の `after { clearMetrics() }` がケース間の干渉を断つ前提である）。
- **I8（ファイルディスクリプタの逐次登録）。** `measure_file_descriptors` は `open` → `max` → `ratio` の順に 1 件ずつ登録する（#351 で旧「全か無か」から原典どおりへ変更）。既存キーと衝突した時点で `MetricsError::InvalidArgument`（`"A metric named <key> already exists"`）を返して中断し、衝突より前に登録されたゲージはレジストリに残る。同種であっても再利用しない（§2 の判断4）。
- **I7（報告の無害性）。** `report_metrics` はレジストリを変えない。消去まで含めるのは `report_and_clear_metrics` だけである。報告が有効かどうか（`reportMetricsEnabled`）は原典では常時 `true` のフックであり、Rust では設定の表面にせず、メソッドを呼ぶかどうかで表す。

## 4. 壊しうる入力

- **空文字のキー。** `MetricKey::from_string("")` は空のパスのキーを作る（原典も例外にしない）。空の部品を `child("")` で繋ぐと、パスは末尾に `"."` が付いた形になる。例外にせず原典どおりに写し、PBT の入力に含める。
- **ドットとワイルドカード状の連続。** `".."` は `"--"` に、`"...."` は `"…-"` になる（先に `"..."` が置換されるため）。キー自体にワイルドカードの意味は無い。原典で正規表現を使うのは報告の絞り込み（`.*\.mem\..*` など）だけであり、本設計の範囲（全体の消去と全体の報告）では絞り込みを作らないため、連続するワイルドカードを解釈する入力は存在しない。この点は調べた結果として書く。
- **極端な長さのキー。** 長さの上限は設けない（原典にも無い）。メモリの確保はキーの長さに比例するだけで、添字計算には使わない。
- **ヒストグラムの境界値。** 記録できる上限はバケット上界である（I4）。最大値 `100_000_000`・有効数字4桁の構成では、`134_217_727` は記録でき、`134_217_728` は範囲外のエラーになり、追跡可能な最大値に1を足した `100_000_001` は記録できる。負の値は範囲外のエラーになる（原典では Java 版 HdrHistogram の `ArrayIndexOutOfBoundsException` を包んで同じ文面のエラーになる経路である）。有効数字の桁数が 0 から 5 の範囲を出る場合と、最大値が最小の識別可能な値の2倍未満の場合は、構築時に型付きのエラーにする（原典の Java 版の構築子の検査に対応する）。
- **ヒストグラムの極端な最大値。** バケットは対数階級であるため、`i64::MAX` 級の最大値で構築しても内部の配列は小さく（64ビット環境では数 MB 程度）、構築は成功する。生成エラーとして翻訳するのは、有効数字の範囲外など、クレートが型付きで返す構築の失敗だけであり、メモリ確保の失敗（abort）はエラーの対象にしない。
- **`update_with_count` の個数。** 個数が負の場合は型付きのエラーにし、件数は変えない。個数が 0 の場合は何も記録しない成功（no-op）とする。個数が正の場合、記録の前に値の範囲と、現在の件数との加算が溢れないことを検査し、失敗する場合は1件も記録せずにエラーを返す。
- **タイマーの境界値。** 停止前後とも平均は浮動小数点で経過 ns を件数で割り、ゼロ方向に切り捨てて i64 に飽和させる。0件では経過が負なら MIN、正なら MAX、0 なら 0。処理率は件数を経過秒で割り、経過が 0 なら件数に応じて正負の無限大または NaN になる。
- **平均ゲージの溢れ。** 和は `AtomicI64` の `fetch_add` で加え、溢れは原典の `LongAdder` と同じく回り込む（wrapping）意味論にする。デバッグ構築でもパニックさせない。一括の加算（`add_slice`）の内部の合計も、`sum()` ではなく `fold(0i64, i64::wrapping_add)` で求める（`i64::MAX` を含む列でもパニックしない）。
- **設定で表せない入力。** HOCON の文字列としての不正（数値の場所に文字列を書くなど）は、型付きの設定にした時点で作れない。これは移植の忠実さの判断として、#154 の D1 の前例と同じ扱いである。

## 5. PBT を足すか

**足す。** 対象は `crates/actor-testkit/bundle/tests/metrics_kit_property_test.rs` とし、原典外のテストとして台帳の件数には含めない。ワークスペースには proptest の依存が無いため、[issue-177-frequency-sketch.md](issue-177-frequency-sketch.md) の前例どおり、固定の種の SplitMix64 で入力を作る手製の性質テストにし、失敗時に種を出す。

- **P1（キーの整形）。** 任意の文字列について、`from_string` で作った単一部品のキーのパスは `"."`、半角スペース（U+0020）、`"/"`、`[`、`]`、`(`、`)`、`<`、`>` を含まない。`child` で連結したパスには部品の区切りとして `"."` が入るため、この性質は単一部品にだけ主張し、連結したパスについては「各部品が整形済みである」ことを主張する。整形は冪等である（整形した文字列をもう一度整形しても変わらない）。
- **P2（平均）。** 任意の値の列について、一括の加算と要素ごとの加算で `value` が一致し、参照実装（列の合計を `i64` の回り込む加算で求めて個数で割る値）と一致する。空の列では `NaN` である。
- **P3（ヒストグラム）。** バケット上界以下の値だけを記録したとき `count` は記録回数に等しく、最小と最大は記録した値の最小と最大の階級の中にある。バケット上界を超える値を混ぜたとき、失敗した回数だけ `count` が記録の試行回数より少なくなる。追跡可能な最大値を超えてバケット上界以下の値は、失敗ではなく記録される。
- **P4（レジストリ）。** `average_gauge`・`timed_with_known_ops`・`hdr_histogram` で、同じキーへの同じ種類の再取得は状態を共有する（片方への加算がもう片方から見える）。`measure_file_descriptors` は対象にしない（I2）。消去の後は再取得で新しい状態になる。違う種類の再取得は常にエラーになり、既存の登録は壊れない。
- **P5（タイマー）。** `stop` を何回呼んでも `true` は最大で1回だけであり、`count` は常に入力した操作回数に等しい。
- **P6（ファイルディスクリプタのキー）。** 空のレジストリ（または対象のキー配下）に対して `measure_file_descriptors` を呼んだ後は、そのキーから導かれる3キーがちょうど登録される。プラットフォームは限定しない（非 unix でも登録はされる）。

## 6. Quint を書くかどうか

**定期報告スレッドのライフサイクルについて書く。** 対象は `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt` である。モデルは1つの状態列挙ではなく、次の3つの状態と、報告の段階（`Print`）と、停止フラグ・停止ロック・出力の `Mutex`・書き手のロックで表す（出力のロックは 2026-11-28 に足し、同じ日の3回目の改訂で2つのロックに分けた。下の「`console_reporter.qnt` の見直し」）。

- スレッドの状態 `Thread`：`NotStarted`（未起動）・`Waiting`（待機中）・`Reporting`（報告中）・`Finished`（終了）。スレッドが起動するのは、Console レポーターが有効であること（`console`）と、間隔が正であること（`positiveInterval`）の両方が成り立つときだけであり、この2つの条件は分けて持つ。
- ハンドルの状態 `Handle`：`Running`・`Joining`・`Joined`。実装の `ReporterThreadState`（`Running`・`Joining`・`Finished`）に対応し、実装の `Finished` をモデルでは `Joined` と呼ぶ。
- 停止の呼び出し側の状態 `Call`：`Idle`・`Flagging`・`Flagged`・`Joiner`・`WaitingForTheJoin`・`Returned`。`shutdown_metrics()` の呼び出しと `Drop` のどちらも、この同じ遷移を通る。
- 報告の段階 `Print`：`NoPrint`・`WantsTheOutput`（出力の `Mutex` を待つ）・`HasTheOutput`（`Mutex` を持って書く）。報告スレッドと、`report_metrics()`・`report_and_clear_metrics()` を呼ぶ呼び出し側が持つ。

停止のロックは、停止フラグ（`stopFlag`）の読み書きの間だけ保持する。報告スレッドはロックを解放してから報告するため、報告の途中でも停止側はフラグを立てて接合へ進める。停止手順は、ロックを取り、フラグを立て、ロックを解放して起こし、ハンドルの状態を見る、という順序でそろえる。最初に `Running` を見つけた呼び出しが `Joiner` として接合し、`Joining` を見つけた呼び出しは `WaitingForTheJoin` として完了を待ち、`Joined` を見つけた呼び出しはそのまま `Returned` になる。停止の保証の境界は、フラグを立てた時点ではなく、呼び出しが戻った時点であり、不変条件 `noReportOnceACallReturned`（呼び出しが戻った後は、報告は走っておらず新しく始まることもない）で表す。ほかの不変条件は、`threadOnlyWithConsoleAndInterval`（Console と間隔の条件が無ければスレッドは起動せず報告も無い）、`flagOnlyAfterAStopBegins`、`leavesOnlyOnTheFlag`（スレッドはフラグが立ったときにだけ終わる）、`stopLockOnlyAroundTheFlag`（ロックはフラグの読み書きの間だけ）、`oneJoinerAtATime`、`joinedAtMostOnce`、`nothingRunsAfterTheDrop`、`noStopOrReportHoldsTheWriter`（停止や報告の中のスレッドは書き手のロックを持たない）、`theOutputIsHeldOnlyToPrint`、`noDeadlock`（待ちの輪が無い）である。あわせて、`shutdown_metrics()` の冪等性、ドロップ時の停止、長い待機の途中での停止要求による即時の終了をモデル化する。なお、以前の版が挙げた「停止要求済み」という状態はモデルには無い。停止要求は `stopFlag` と `Call` の遷移で表す。定期報告スレッドは、待ちと時間とロックと停止要求が絡む並行の状態遷移であり、`fraktor-testkit` の既存の Quint 仕様 `watch_handle.qnt`（監視スレッド）と同型であるため、検査の対象にする。

書かない部分も明記する。タイマーの「計測中→停止済み」の2状態は、停止が一回限りである性質を I5 と P5 で直接に確かめられるため Quint にはしない。レジストリの登録・取得・消去は写像の意味論であり、順序の interleaving をモデル化しても得られる検査が増えないため Quint にはしない。

出力の形（§2）も Quint にはしない。§2 の「報告の作りと、確かめる口」のとおり、報告は「読む」と「書く」に分かれる。取得に成功した読みの出力は、読みの列と `verbose` と行の区切りで決まる。「書く」の段（非公開の `render`）は、取得に失敗した読みのエラーを一度だけ取り出す。「読む」の段は、ヒストグラムの `Mutex` の中の複製、OS のファイルディスクリプタ、時計を読むため、呼ぶたびに値が変わりうる。取得失敗時の出力位置とエラーの引き渡しはテストで確かめる。並び順と書式は §15 のテストが確かめる。単体テストは非公開の `render` を読みから直接に呼び、結合テストは公開の `ConsoleReporter::report` と `MetricsKit` を通す（§15 の「口」の列）。

`report_and_clear_metrics()` はテストで確かめる。報告対象を取り出して出力し、成功時はレジストリのロック内で全件を消す。失敗時は `or_insert` で取り出した計測を戻し、その間の同名再登録を残す（§2「報告の失敗の扱い」）。R12 は最初の書き込みの中で同じ `MetricsKit` に登録し、報告から戻った直後のレジストリを調べる。別のテストでは、最初の flush の途中で別キーの登録を済ませ、復帰直後のレジストリと次回報告の出力を調べる。

#### `console_reporter.qnt` の見直し（2026-11-28、3回目の改訂で作り直した）

quint-modeling の見直しの手順で読み、次の4つを確かめた。quint は 0.32.0（`package-lock.json` の版）である。再現の手順は `docs/design/issue-299/check-console-reporter-qnt.sh` に置いた。要るコマンドは bash、npm（先に `npm ci`）、python3（壊した版を書く）、jq（(b) の数え上げ）である。スクリプトは最初に python3 と jq があるかを確かめ、無ければその名前を出して止まる（`PATH` から jq を外して、`jq is required but not found on PATH` で止まることを確かめた）。リポジトリの根で動かすと、(0) の検査、(a) の13版、(a') の2版、(b) の数え上げをして、すべて通れば `all checks passed` を出して0で終わる（このホストで約2分20秒）。壊した版は一時ディレクトリに作り、`crates/*/specs` には置かない（`scripts/quint-check-specs.sh` がそこを調べるため）。

**前の版の何が違っていたか。** 2回目の改訂の版（16d1afc）には、次の3つの問題があった。

1. **本番の2つのロックを1つに写していた。** `outputLock` は、出力の `Mutex`（`metrics_kit_value.rs` 43行（ed9fba5））と呼び出し側の `StdoutLock` を1つにまとめていた。そのため、`with_output` の書き手がロックを取らない場合も、呼び出し側の `StdoutLock` が報告を止めることになっていた。また、呼び出し側の `report_metrics()` の中のロックの順（出力の `Mutex`、次に書き手のロック）が無かった。
2. **ガードが本番の文書の契約と違っていた。** `beginShutdown` は `HeldBy(c)` だけを、`beginDrop` は `HeldBy(Drop)` だけを見ていた。本番の文書（149〜154行）は、どのスレッドにも `StdoutLock` を禁じている。どちらが正しいかは §2「出力のロックの契約」で決めた。
3. **行き詰まりを検査していなかった。** `noStopHoldsTheOutput` はガードが保つ状態を言い直しただけであり、行き詰まりそのものは定義されていなかった。また、`releaseTheOutput` のガードは `outputLock == HeldBy(c)` だけだったので、接合を待って止まっているスレッドも手放せた。

レビューの反例（`initWith(true, true)` → `construct` → `wakeToReport` → `holdTheOutput("A")` → `beginDrop` → `setTheFlag("D")` → `lookAtTheThread("D")`）は、前の版では不変条件に違反しない。これを新しい版で読み直した。ロックを持つ A がドロップする D と別のスレッドなら、A は止まっていないので手放せ、ドロップは遅れるだけである（run `aHolderOtherThanTheDropperOnlyDelaysTheDropTest`）。ドロップするスレッド自身がロックを持っていれば、行き詰まりになる（run `theDropperHoldingTheWriterDeadlocksTest`、契約を外した場合）。前の版では、この2つの区別がつかなかった。

**直したこと。**

- 出力の `Mutex` を `outputMutex`、書き手のロックを `writerLock` に分けた。書き手の種類を `writer` で選ぶ。`NoSharedLock` はロックを取らない書き手、`ReentrantLock` は `StdoutLock`（`new`）、`PlainLock` は共有のバッファの `Mutex` のように再入できないロックである。
- 報告の段階 `printing`（`NoPrint`・`WantsTheOutput`・`HasTheOutput`）を、報告スレッドと呼び出し側の両方に持たせた。呼び出し側の報告 `beginReport`（`report_metrics()` と `report_and_clear_metrics()`）を足した。報告は `takeTheOutput`（出力の `Mutex` を取る）、`finishPrinting`（書き手のロックを通して書き、`Mutex` を返す）の順に進む。前の版の `startPrinting`・`finishReport` はこの2つに置き換えた。
- 契約のガードを `contract implies writerLock != HeldBy(c)` の形にし、`beginShutdown`・`beginDrop`・`beginReport` に置いた。`contract` は既定の `init` では真であり、契約を外した場合の行き詰まりを示す run だけが偽で始める。
- `holdTheWriter`・`releaseTheWriter` は、止まっていないスレッド（`isFree`：停止の中でも報告の中でもない）だけができる。
- 行き詰まりを、ガードとは別に、待ちの関係 `waitsFor` の輪 `deadlocked` として定義した。待ちの関係は次の4つである。出力の `Mutex` を待つ報告は、その持ち主を待つ。`Mutex` を持って書けない報告は、書き手のロックの持ち主を待つ。再入できないロックでは自分自身も持ち主になりうる。接合する呼び出しは、終わっていない報告スレッドを待つ。接合の完了を待つ呼び出しは、接合する呼び出しを待つ。スレッドは4本なので、関係を4回たどれば、すべての輪が見つかる。
- 不変条件は11個になった。`noStopHoldsTheOutput` は `noStopOrReportHoldsTheWriter` に、`theThreadHoldsTheOutputOnlyToPrint` は `theOutputIsHeldOnlyToPrint` に置き換え、`noDeadlock`（`not(deadlocked)`）を足した。
- run は36個である（すべて名前が `Test` で終わる。§17 の改訂で33個から1つを置き換え、3つを足した。下の (a')）。待ちの状態に実際に至ること（`waitsFor` が空でない状態）を確かめる run と、契約を外すと輪ができることを確かめる run 4つを含む。後者は、ドロップするスレッドが持つ場合、停止するスレッドが持つ場合、報告スレッドが `Mutex` を持つ間に `StdoutLock` を持つスレッドが報告する場合、再入できないロックを持つスレッドが報告する場合である。そのため `deadlocked` が空の定義ではないことも、`quint test` で確かめられる。
- `quint typecheck`、`quint test`（36 passing。§17 の改訂の前は 33 passing）、`quint run --invariant=invariant --max-steps=20 --max-samples=10000`（違反なし）を通した。`scripts/quint-check-specs.sh` も通る。

**(a) わざと壊した版。** 1か所だけを変えた版を13作り、狙った不変条件だけを `quint run --invariant=<名前> --max-steps=20 --max-samples=10000 --seed=0x2a` で調べた。スクリプトは、それぞれの版について、変更が1か所に当たったこと、型が通ること、壊していない仕様が同じ種で違反しないこと、壊した版が `[violation]` を出すことを確かめる。13版すべてが違反を返した。

| 不変条件 | 変えた箇所 | 結果 |
|:---|:---|:---|
| `threadOnlyWithConsoleAndInterval` | `construct` で `if (console and positiveInterval)` を `if (console)` にする | 違反 |
| `flagOnlyAfterAStopBegins` | `lookAtTheThread` で `Joined => Returned` を `Joined => Idle` にする | 違反 |
| `leavesOnlyOnTheFlag` | `wakeToStop` のガード `stopFlag` を外す | 違反 |
| `stopLockOnlyAroundTheFlag` | `setTheFlag` で停止ロックを返さない（`stopLock' = stopLock`） | 違反 |
| `noReportOnceACallReturned` | `joinReturn` のガード `thread == Finished` を外す | 違反 |
| `oneJoinerAtATime` | `lookAtTheThread` でハンドルを `Running` のままにする | 違反 |
| `joinedAtMostOnce` | `joinReturn` でハンドルを `Joined` ではなく `Running` に戻す | 違反 |
| `nothingRunsAfterTheDrop` | `beginDrop` のガード「停止中・報告中の呼び出しが無い」を外す | 違反 |
| `noDeadlock` | `beginShutdown` の契約のガードを外す | 違反 |
| `noDeadlock` | `beginDrop` の契約のガードを外す | 違反 |
| `noDeadlock` | `beginReport` の契約のガードを外す | 違反 |
| `noStopOrReportHoldsTheWriter` | `holdTheWriter` のガード `isFree(c)` を外す | 違反 |
| `theOutputIsHeldOnlyToPrint` | `finishPrinting` で出力の `Mutex` を返さない | 違反 |

契約のガードを外した3版は、`noDeadlock` に違反する。つまり、ガードの言い直しではない不変条件で、契約が要ることを確かめられる。

**(a') 不変条件では見えないガードの、わざと壊した版。** 報告スレッドの目覚め（`wakeToStop` と `wakeToReport`）は、停止ロックが空いていること（`stopLock == Free`）をガードに持つ。このガードを外した版は、どの不変条件にも違反しない（どちらも `quint run --invariant=invariant` で違反なし）。理由は、壊した版が至る状態は、壊していない仕様でも2つの歩みの順を入れ替えれば至れるからである。

- `wakeToStop` の場合：「B が停止ロックを取る → スレッドが抜ける」で至る状態に、壊していない仕様でも「スレッドが抜ける → B が停止ロックを取る」で至れる。
- `wakeToReport` の場合：「A が停止ロックを取る → スレッドが報告を始める」で至る状態に、「スレッドが報告を始める → A が停止ロックを取る」で至れる。

状態の不変条件では捕まえられないので、名前を決めた run で捕まえる。スクリプトの (a') は、それぞれの版について、変更が1か所に当たったこと、型が通ること、壊していない仕様でその run が通ること（`quint test --match`）、壊した版でその run が落ちることを確かめる。2版とも落ちた。

| ガード | 変えた箇所 | 捕まえる run | 結果 |
|:---|:---|:---|:---|
| `wakeToStop` の `stopLock == Free` | 外す | `theThreadCannotWakeToStopWhileTheStopLockIsHeldTest` | 落ちる |
| `wakeToReport` の `stopLock == Free` | 外す | `theThreadCannotWakeToReportWhileTheStopLockIsHeldTest` | 落ちる |

前の版の `theThreadCannotWakeWhileTheStopLockIsHeldTest` は、フラグが立つ前に `wakeToStop` を試していた。そのため、フラグのガード `stopFlag` で先に落ち、停止ロックのガードを外しても通っていた（PR #354 のレビューのスレッド PRRT_kwDOVqFd6869BW7x）。

新しい run は、A がフラグを立てて停止ロックを返し、B が停止ロックを取った状態で `wakeToStop` を試す。フラグは立っているので、止めるのは停止ロックのガードだけである。対になる正の run `theThreadWakesToStopOnceTheStopLockIsFreeTest` は、B が停止ロックを返した後に同じ歩みが通ることを確かめる。`wakeToReport` にも、同じ形の負の run と正の run（`theThreadWakesToReportOnceTheStopLockIsFreeTest`）を置いた。

**(b) 各 action が起きること。** `quint run --mbt --max-steps=20 --max-samples=1000 --n-traces=1000 --seed=0x1` の1000本の実行で、`mbt::actionTaken` を数えた。14の action すべてが1回以上起きた（括弧の中は起きた実行の本数）: `construct` 1000、`wakeToReport` 125、`takeTheOutput` 328、`finishPrinting` 326、`wakeToStop` 239、`beginShutdown` 541、`beginReport` 280、`beginDrop` 850、`setTheFlag` 999、`lookAtTheThread` 995、`joinReturn` 226、`waitReturn` 18、`holdTheWriter` 682、`releaseTheWriter` 682。§17 の改訂の後に数え直し、同じ本数だった（変えたのは run だけで、action は変えていない）。

**(c) 状態と action と本番の対応。** 行は `crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_value.rs`（ed9fba5）である。

| モデル | 本番 |
|:---|:---|
| `console`・`positiveInterval` | `with_output` の `has_console` と `scheduled_report_interval > Duration::ZERO`（169・180行） |
| `writer` | `new`（163〜165行）の書き手 `std::io::stdout()` は `ReentrantLock`。`with_output`（168行）は渡した書き手による。共有のバッファの `Mutex` を取るもの（`metrics_kit_edge_case_test.rs` 41〜64行（ed9fba5）の `CapturedOutput`）は `PlainLock`、ロックを取らないもの（`metrics_kit_review_followup_test.rs` 53〜63行（ed9fba5）の `FailingOutput`）は `NoSharedLock` |
| `contract` | この設計の契約（§2「出力のロックの契約」）。本番のコードは検査しない。いまの本番の rustdoc（149〜154行）は違う文面であり、直しは申し送った |
| `thread` | 報告スレッドの閉包（182〜193行）。`Waiting` は `wait_timeout_while` の中、`Reporting` は `report_once`（192行）の中、`Finished` は `break`（189行）の後 |
| `handle` | `ReporterThreadState`（31〜38行）。モデルの `Joined` は本番の `Finished` |
| `stopFlag`・`stopLock` | `stop_requested: Mutex<bool>`（46行）とそのロック |
| `outputMutex` | `output: Mutex<Box<dyn Write + Send>>`（43行）のロック。取るのは `report_snapshot` の68行で、69行の `report` から戻ると返る |
| `writerLock` | 書き手が `write` と `flush` の中で取るロック。`Stdout` では `StdoutLock`、`CapturedOutput` では `bytes` の `Mutex`。呼び出し側も同じロックを持てる |
| `printing` | `report_snapshot`（64〜70行）の中の位置。`WantsTheOutput` は68行の `lock()` の待ち、`HasTheOutput` は69行の `report` の中 |
| `calls` | `stop_reporter_thread`（93〜118行）の中の位置。`Flagging` は95〜96行、`Flagged` は98行の後、`Joiner` は107〜110行、`WaitingForTheJoin` は104行、`Returned` は102・114行 |
| `construct` | `with_output`（168〜197行） |
| `wakeToReport`・`wakeToStop` | 183〜191行（フラグを読んで報告へ進むか抜ける） |
| `beginReport` | `report_metrics`（305〜307行）と `report_and_clear_metrics`（315〜320行）から `report_snapshot` に入るところ。Console レポーターが無ければ65〜67行で何も取らずに戻るので、モデルでは `console` のときだけ起きる |
| `takeTheOutput`・`finishPrinting` | 68行の出力の `Mutex` の取得と、69行の `report` の書き込み（各 `write` と最後の `flush` が書き手のロックを通る）から戻って `Mutex` を返すまで |
| `holdTheWriter`・`releaseTheWriter` | 呼び出し側が `std::io::stdout().lock()` や共有のバッファの `Mutex` を取って返すこと（本番のコードには無い） |
| `beginShutdown`・`beginDrop` | `shutdown_metrics`（334〜336行）と `Drop::drop`（339〜343行）から `stop_reporter_thread` に入るところ |
| `setTheFlag`・`lookAtTheThread`・`joinReturn`・`waitReturn` | 95〜98行、99〜108行、110〜114行、104行の待ちからの戻り |
| `beginShutdown`・`beginDrop`・`beginReport` の契約のガード | この設計の契約。本番のコードは検査しない |
| `waitsFor`・`deadlocked` | 本番には無い。スレッドがどのロックやどのスレッドの終わりを待つかを、上の対応から定義したもの |

**(d) 検査の大きさと、見られないもの。** スレッドは、`shutdown_metrics` と `report_metrics` を呼ぶ2本（A、B）、ドロップする1本（D）、報告スレッド（T）である。報告スレッドの報告は3回まで、`shutdown_metrics` の呼び出しは合わせて4回まで、呼び出し側の報告は合わせて2回まで、呼び出し側が書き手のロックを取るのは2回までで、1本の実行は20歩まで、10,000本の無作為の実行である（`scripts/quint-check-specs.sh` と同じ）。全探索ではなく、違反が無かったことは「調べた実行の中に反例が無かった」という意味である。

`noDeadlock` が見るのは、この4本のスレッドの間の待ちの輪である。停止ロックと報告スレッドの状態のロック（`reporter_thread`、99〜108行）は待ちの関係に入れていない。どちらも持ち主が止まらずに手放すからである（停止ロックを持つのは `Flagging` の呼び出しだけで、`setTheFlag` は常にできる。`reporter_thread` は接合の前に109行で手放す）。

モデルが見られないものは次のとおりである。

- 報告の中身とレジストリ（§2 の `render` と §15 のテストの対象）。`report_and_clear_metrics` の取り出しと戻し（テストの対象）。
- 報告スレッドの中のパニックと、ロックの poisoning（本番は `expect` で落ちる）。
- `Condvar` の見かけの目覚め（`wait_timeout_while` の述語が吸収するため、モデルでは目覚めを1つの action にまとめた）。間隔の長さ（時間はモデルに無い）。`thread::spawn` の失敗。
- 1回の報告の書き込みは、書き手のロックを1回通るものとしてまとめた。本番は `write` のたびと最後の `flush` で取って返すので、呼び出しの合間に別のスレッドがロックを取れる。ただし、それで増えるのは遅れだけで、待ちの輪は増えない。`flush` だけでロックを取る書き手も、同じ `writerLock` を1回通るものとして表せる。
- 書き手の呼び出し（`write`・`flush`）が同じ kit を呼び返すこと。§2「出力のロックの契約」の2つ目の契約であり、モデルに無い。
  - 登録（R12）は出力の `Mutex` と関わらないので問題ない。
  - 呼び出し側の報告の `write` から停止を呼ぶと、その呼び出しは出力の `Mutex` を持ったまま報告スレッドの終了を待つ。報告スレッドが出力の `Mutex` を待っていれば輪になる（レビューの読み手が実測した）。
  - 報告スレッドの `write` から停止を呼ぶと、スレッドが自分を接合する。
  - `write` から報告を呼ぶと、再入できない出力の `Mutex` を同じスレッドが待つ。
  - モデルに入れるなら、報告の中（`HasTheOutput`）から停止や報告に入る action と、その待ちの関係が要る。この改訂では入れず、契約の文と本番の文書で扱う。
- kit の外の待ち。たとえば、書き手のロックを持つ別のスレッドが、停止するスレッドを待つ場合である（§2「出力のロックの契約」では、呼び出し側が避けるものとして契約の外に置いた）。
- 停止のときの最後の報告（§2「原典と違う点」、#364）。いまのモデルの停止の手順には報告の段が無い。#364 で原典どおりに最後の報告を足すときは、停止の手順の中に報告の段（出力の `Mutex` と書き手のロックを通るもの）を足し、`noReportOnceACallReturned` と待ちの輪を見直す。
- 生存性。「いずれ戻る」は不変条件では表せない。止まっていないスレッドが書き手のロックを手放さないまま、いつまでも動かない場合は、遅れが終わらない。これは行き詰まり（待ちの輪）とは別であり、モデルの外である。

**設計とテストの項目との読み直し。** `.qnt` を直した後に、§2「停止の境界」「出力のロックの契約」と §15 を読み直した。§2 の1つ目の契約の文は、3つのガードと `noStopOrReportHoldsTheWriter` と同じことを言う（書き手のロックに `flush` を足しても、モデルの `writerLock` は同じである）。2つ目の契約（書き手の呼び出しからの再入）はモデルに無く、上の「見られないもの」に書いた。契約を守る限り待ちの輪ができないことは `noDeadlock` が言う。§15 の項目は、出力のロックの契約をテストに求めていない。行き詰まりをテストで起こすと、テストが止まるためである。§15 が使う書き手は、`Vec<u8>`（ロックを取らない）、いつも失敗する書き手、R12 の登録する書き手であり、どれもテストの中でロックを持ったまま停止や報告をしない。食い違いは無い。

## 7. 台帳の見込みと、区分の提案

第1段では台帳（`ledger/nodes.yaml`）を触らない（第1段の前例どおり）。第2段の見込みは次のとおりである（実装はマージ済みであり、いまの台帳の状態は下の「この issue（#299）の台帳への影響」に書く）。

- 対象ノード `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala` を、`cases.total: 5`、`ported: 5`、`passing: 5`、`rust.crate: fraktor-testkit`、`rust.test_file: crates/actor-testkit/bundle/tests/metrics_kit_spec.rs` として green にする見込みである。
- ノードの `goal` は、第1段の設計を書いた時点（`b591452`）では null だった。周囲の testkit のノードは `G0b` に属しているため、第2段では台帳の決まりに従って goal の帰属を確認してから書くとしていた。第2段の後の `ed9fba5` の `ledger/nodes.yaml` では、対象ノード（33460〜33486行）の33485行が `goal: G0issue183` である。
- **ケース単位の除外（`cases.excluded`）と作らない区分（`cases.not_built`）の提案は無い。** 5件すべてを移す。区分は人間だけが決めるものであり、本設計は提案すら要らないという判断である。
- 5件が使わない原典の表面は、この issue の範囲の外として作らない。対象は、`counter`、通常の `histogram`（Codahale の蓄積型）、`measureMemory`、`measureGc`、`gc`（`System.gc()` の委譲）、メモリと GC とファイルディスクリプタに絞った報告である。これらは JVM の管理 Bean とガベージコレクションに固有のものを含むが、ケースの除外ではないため、人間の承認を要する提案としては上げない。将来に別の Spec が必要としたときに、その issue で扱う。

### この issue（#299）の台帳への影響

行番号は `origin/main` の `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d` の `ledger/nodes.yaml` である。

- **`cases` は動かない。** 対象ノード（33460〜33486行）は `total: 5`、`ported: 5`、`passing: 5` のままである。出力の形を確かめるテストは原典の5ケースの検査ではなく、原典外の単体テストだからである。
- **`verified_against: v2.0.0` は付いたままである。** 対象ノードの33486行に既にあり、付け直しも書き換えもしない。
- **ファイルディスクリプタの上限の値は、JVM の環境の違いとして記録し、移植済みに数える（オーナー決定、#340、2026-11-28）。** 原典の JVM は HotSpot の `MaxFDLimit` でプロセスの soft を上げるので、同じ環境でも原典と fraktor の値が違うことがある（§2「ファイルディスクリプタ」）。Pekko の振る舞い（soft を返す）は写しているので、ノードは移植済み（`cases` の5件、green）のまま数える。台帳のノードには、この種の違いを持つ欄が無い（`ledger/README.md`）。そのため記録はこの設計の §2「ファイルディスクリプタ」と「原典と違う点」の表に置き、ノードの値は変えない。
- したがって第2段で `ledger/nodes.yaml` を触る必要は無い。

## 8. 複数スレッドの実行器・dispatcher との関係

5件を1件ずつ確かめた結果、**[Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234)（1つの ActorSystem を複数のスレッドで回す実行器。段の issue は #250〜#260）の前提になるケースは無い。** 根拠は、原典の `MetricsKit` が ActorSystem を起動しない設計であること（原典のコメントにも、計測対象が ActorSystem を必要としない場合があるため拡張にしなかったと書かれている）、5件すべてが単一スレッドの同期の呼び出しで完結すること、である。レポーターの定期報告だけがスレッドを使うが、これはレポーター自身の標準ライブラリのスレッドであり、アクターの dispatcher ではない。そのライフサイクルは §6 の Quint で検査するが、実行器の段を前提にはしない。したがって「#234 の段X の後」に分けるケースは無く、5件すべてを先に進められる。

## 9. 影響

- 変更は `crates/actor-testkit/bundle` の追加だけであり、既存の公開 API は変えない。`fraktor-actor` は変更せず、kernel の no_std は維持される。
- 新しい依存は2件の提案を含む（`hdrhistogram` と、unix 限定の `libc`）。どちらも `fraktor-testkit` のみに足す。第2段では、依存を足した後の CI と同じ検査を通す。検査の列挙は、`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、台帳の Python テストに加え、新規 `.rs` ファイルのライセンスヘッダーの検査（`license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`）、kernel の no_std の検査（`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`）、`syn-check`（`type-per-file` を含む）、`npm run check:aislop`、および §6 の Quint の検査である。
- ケース4は約1,737万回の記録を行うため、テスト全体の実行時間が延びる。第2段では所要時間を測り、CI の制限に触れる場合は回数を減らさず、テストの分割ではなく報告として上げる。

## 10. 第2段の進め方（設計レビューが通ってから）

1. Claude Opus の担当が、本設計の対応表どおりに `metrics_kit_spec.rs` の5件と PBT を書き、red を確認してブランチに置く（進め方の変更、2026-11-26）。
2. 実装は red のテストを通す範囲だけを書き、テストは書き換えない。テストが誤りだと思った場合は、実装でごまかさず、判断の依頼として運用担当へ上げる。
3. あわせて、原典外の単体テストとして、タイマーのパニック時の停止（`catch_unwind` の後にタイマーが停止済みであり、2回目の `stop()` が `false` を返すこと）、種類の衝突のエラー、ヒストグラムの境界値（最大値 `100_000_000`・有効数字4桁で、バケット上界ちょうどの `134_217_727` と追跡可能な最大値+1 の `100_000_001` は記録でき、バケット上界+1 の `134_217_728` と負の値は範囲外のエラーになること。I4・§4）、`update_with_count` の負の個数と 0 の個数、未停止のタイマーの `elapsed()` が構築時の読みで固定され、平均・処理率がその値から求まること、ファイルディスクリプタ登録の衝突時にレジストリが変わらないことを固定する。
4. 台帳の対象ノードを green に更新し、`ledger/tools` の検査を通す。Quint は §6 の `console_reporter.qnt` を書き、Quint の検査を通す。
5. CI と同じ検査をすべて流し、PR をドラフトから外す。マージはしない。

### #452 の Rust 独自の回帰テスト

`metrics_kit_edge_case_test.rs` の4件で異種衝突を検査する。うち2件は `latency.hdr-histogram` にゲージを登録し、基底キー `latency` でヒストグラムを要求する。有効桁が6なら構築時の `InvalidArgument` が返る。有効桁が2なら `KindConflict` に導出キーと既存・要求の種類が残り、Was と expected はともに `HdrHistogram` になる。両方で登録キーと元のゲージの状態共有を確かめる。

残り2件はタイマー要求とゲージ要求の衝突メッセージを全文で照合する。タイマーの衝突では利用者のクロージャが走らないことも確かめる。同種のヒストグラムを不正引数で再取得する経路は既存のテストが単位と計数の共有を検査する。移植台帳の `MetricsKitSpec` は原典の5例を数え、total / ported / passing は 5 / 5 / 5 のままとする。

## 11. 第1段で動かしたコマンドと結果

- `git@github.com:fraktor-io/fraktor-rs.git` を専用のローカル作業ディレクトリへ clone し、main（`b591452`）から作業ブランチを切った。
- 原典は、ローカルの Pekko v2.0.0 取得済みコピーで `MetricsKitSpec.scala` と metrics パッケージの全ファイルを読んだ。
- Rust のビルドとテストは、第1段（設計のみ）では実行していない。

## 12. 設計レビューへの回答表

独立レビュー（判定は要修正、高5件・中4件・低3件）への回答である。各指摘を一次情報（原典のソース、`hdrhistogram` クレートについてレビュー担当が行った実測の記述、リポジトリの決まりと CI の構成）で裏取りしたうえで、直す・別件・採らないのいずれかにした。採らなかった指摘は無い。

| 指摘 | 対応 | 理由と直した場所 |
|:---|:---|:---|
| 高-1 ヒストグラムの上限・溢れ仕様がクレートと原典と矛盾する | 直す | レビュー担当の実測（`record(100_000_001)` が成功し、範囲外になるのはバケット上界 `134_217_728` から）を受け入れ、原典の Java 版も同じ仕組みであることを確かめた。記録できる上限はバケット上界であることを I4・§1 のケース5・§4・P3・§10 に明記し、境界テストをバケット上界ちょうど／バケット上界+1 と原典の `10_000_000_000` に改めた。追跡可能な最大値で厳密に弾く狭めは、原典準拠を優先して採らない。`update_with_count` の負の個数（エラー）・0 の個数（no-op）・件数の加算の溢れ（事前検査して記録しない）を §4 に定義し、`i64::MAX` 級の最大値でも構築が成功する事実に合わせて §4 の説明を直した。 |
| 高-2 `measure_file_descriptors` と `hdr_histogram` の登録キーの誤り | 直す | 原典 `MetricsKitOps.scala` で、接頭辞が引数のキーに `"file-descriptors"` を繋いだものであること、`hdrHistogram` が `(key / "hdr-histogram")` で登録することを確かめた。ケース1の実際に登録される3キーを全文で書き、登録キーの生成規則を §2 の判断4・§5 の P6 に明記した。 |
| 高-3 `timed_with_known_ops` のパニック時の停止が Rust と矛盾する | 直す | Rust ではパニックの巻き戻し中に後続のコードは実行されず、明示の呼び出し順序では保証できない指摘が正しい。非公開の RAII ガードの `Drop` で `stop()` を呼ぶ形に §2 の判断2を書き換え、`UnwindSafe` の制約を課さないことと、パニック時の停止を単体テストで固定することを §10 に書いた。 |
| 高-4 定期報告スレッドと公開 API・Quint 不採用判断の矛盾 | 直す | レジストリを `Arc<Mutex<BTreeMap<String, Metric>>>` の共有にし、`registered_metrics` は借用ではなく複製したスナップショットを返す形に改めた。`with_output` 構築子、`Condvar::wait_timeout` による即時の停止、`shutdown_metrics` の冪等性、`Drop` での停止手順を §2 に明記した。定期報告スレッドのライフサイクルは並行の状態遷移であり既存の `watch_handle.qnt` と同型であるため、§6 を「`console_reporter.qnt` を書く」に改めた。 |
| 高-5 ファイル配置が `syn-check`（`type-per-file`）に違反する | 直す | リポジトリの決まり（1ファイルに `pub` の型は1つまで）と CI の `syn-check` の実行を確かめた。設定の3型を `metrics_kit_settings.rs`・`metrics_reporter_kind.rs`・`console_reporter_settings.rs` の3ファイルに分け、`metrics_kit.rs` から再エクスポートする形に §2 のファイル表を直し、`file_descriptor_metric_set.rs` の公開型が `FileDescriptorMetricSet` の1つだけであることも明記した。 |
| 中-1 ファイルディスクリプタの重複登録・原子性、`RLIM_INFINITY`、Windows CI と P6 の不整合 | 直す | 原典の `registerAll` の意味（再呼出は同種でもエラー）を確かめ、3キーの事前全件検査による原子性を判断4と I8 に書いた。上限は `u64` のまま扱い `RLIM_INFINITY` を負の値にしないこと、Linux では `/proc/self/fd` を優先することを §2 に書いた。CI は Linux と Windows であり macOS は無いこと、Windows でもケース1をスキップしないこと、非 unix の値の表現（`Option<u64>` の `None`、比率は `NaN`）を §2 に確定させ、P6 の unix 限定を外して空のレジストリ前提に直した。 |
| 中-2 `elapsed()` の未停止時の仕様の欠落 | 直す | 原典の `elapsedTime` は未停止では負の値になり、`Duration` では表せないことを確かめた。未停止では `elapsed()`・`avg_duration_nanos()`・`ops_per_second()` のいずれも `None` を返す形に公開 API と I5 を改めた。 |
| 中-3 `MetricKey` 整形の「空白」の範囲と P1 の対象 | 直す | 原典の置換は半角スペース（U+0020）だけであることを確かめ、I1 に明記した。P1 は `from_string` の単一部品にだけ主張し、連結したパスは部品ごとに整形済みである主張に直した。 |
| 中-4 `add_slice` の加算溢れと P2 の参照実装 | 直す | `add_slice` の内部の合計と P2 の参照実装のどちらも `i64` の回り込む加算（`fold(0i64, i64::wrapping_add)`）で定義することを §4 と P2 に明記した。 |
| 低-1 `reporters` の重複・空、`verbose` の百分位分布、`PrettyDuration` の再利用 | 直す | 原典の `contains("console")` の意味（重複してもレポーターは最大1台、空なら0台で報告は何もしない）、`verbose` が `true` のとき百分位の分布を含めること、タイマーの報告の整形に実装済みの `PrettyDurationInput` を再利用することを §2 の設定の項に書いた。 |
| 低-2 第2段の CI 検証チェックリストの補完 | 直す | §9 の検査の列挙に、ライセンスヘッダーの検査、kernel の no_std の検査、`syn-check`、`npm run check:aislop`、Quint の検査を足した。 |
| 低-3 `hdr_histogram` の既存キー再取得と引数検証の順序 | 直す | 原典の `getOrRegister` の遅延評価の意味を確かめ、導出したキーで先にレジストリを照会し、同種の既存ハンドルがあれば引数を検証せずに返すことを §2 の判断5に明記した。 |

内訳は、直す12件、別件0件、採らない0件である。新しい依存2件（`hdrhistogram` を `default-features = false` で、`libc` を unix 限定で）の採用は妥当であるというレビューの結論に従い、§2 の依存の設計は維持した。

テストの担当が足した面：`Metric` の列挙子 `AveragingGauge`・`HdrHistogram`・`KnownOpsInTimespanTimer`（`#[derive(Clone)]`。ファイルディスクリプタの列挙子は実装の担当が決める）、`HdrHistogram::min` と `HdrHistogram::max`（原典 `getMinValue`・`getMaxValue`、空では 0）、`impl Default for AveragingGauge`（`new` と同じ値）。理由：ケース2の暗黙の検査（登録されたタイマーの件数と停止）と P3 の最小・最大を書くため。また、引数の無い `new` には `Default` が無いと clippy の `new_without_default` が `-D warnings` で落ちるため（運用判断、2026-11-27）。

追記（テストの担当による `console_reporter.qnt` のモデルの作り直しへの追従）：上記の回答表は当時の対応の記録であり、書き換えない。作り直し後のモデルでは、状態は `Thread`・`Handle`・`Call` の3つに分かれ、「停止要求済み」という状態は無く、停止の保証の境界は不変条件 `noReportOnceACallReturned` で表される。§6 の記述は、作り直し後の状態と遷移に合わせて直した。高-4 の理由に書いた `Condvar::wait_timeout` は当時の設計文面であり、実装は述語つきの `wait_timeout_while` であるため、§2 の記述は実態にそろえた。

## 13. 改訂（2026-11-28）

issue #299 のオーナーの点検（2026-11-27）の重い指摘「コンソールの出力の形が原典と違う」に合わせ、§2 の「レポーターと報告の形」を原典 `PekkoConsoleReporter` の出力の形に書き直した。コンソールの出力は利用者の目に触れる振る舞いであり、`pekko-semantics-first.md` により原典の意味論を優先するためである。行番号は `origin/main` の `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d` と Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）のものである。

変えた点は次のとおりである。

- 種類ごとの見出し（80桁のバナー）、種類の順、1項目1行の書式、キーの順序、空行の位置を、原典の行（`PekkoConsoleReporter.scala` 38〜175行）に対応づけて書いた。
- 原典のコードと、原典が使う Dropwizard 4.2.40 と HdrHistogram 2.2.2 のコードから出力の例を作って載せた。`HdrHistogram` の9行と百分位の分布は、原典が使う HdrHistogram 2.2.2 を JVM（Java 26）で動かして確かめた。Rust 側は `hdrhistogram` 7.6.0 で同じ入力を記録して比べた。（3回目の改訂で直した文。もとの文は「値と件数が一致し、違ったのは12桁の百分位の2行だけ」だったが、下の追記と §2 のとおり、クレートの `iter_quantiles(5)` は行の数も値も件数も原典と違う。）原典と同じになるのは、§2 の再構成（`iter_recorded()` の列から原典の刻みの規則で組み立てたもの）と、HALF_UP で丸める書式の関数を合わせたものである（§2「ヒストグラムの値の求め方」「書式の規則」）。
  - 追記（§14 の改訂）：ここで「一致」と書いたのは、§2 の独自の再構成（`iter_recorded()` の列から原典の刻みの規則で組み立てたもの）の値と件数である。クレートの `iter_quantiles(5)` そのものは一致しない。0〜4 の5件で、クレートは14行、原典は15行であり、百分位 0.6 と 0.8 の行の値と件数が違い、0.825 の行がクレートに無い（§2「ヒストグラムの値の求め方」）。原典の刻みは `PercentileIterator.java` 78〜91行、表の書式は `AbstractHistogram.java` 1789〜1790行である。
- JVM の書式のうち Rust で同じにできるもの（`%d`、HALF_UP の固定小数、`NaN`・`Infinity`、UTF-16 順）は同じにし、できないものだけを違いとして1行ずつ挙げた。
- red のテストの担当のための面（`report` で足りるか、確かめる項目）を書いた。
- 出力の形は Quint にしない理由を §6 に1段落で足した。
- §7 に、台帳の `cases` と `verified_against` が動かないことを書いた。
- 出力の形を確かめるテストは原典外であるため、台帳の件数と `verified_against` を変えない。

issue #299 の「あわせて」の2点は、PR #306（`68a48a7`、コミット `0992b1e`）でマージ済みである。設計し直さない。

- 中：`metrics_kit_value.rs` の複製してから retain する形を `mem::take` にする — 済み。`0992b1e`
- 中：hdrhistogram の推移の依存（byteorder（Unlicense OR MIT）、num-traits、autocfg）を `docs/design/issue-206-license-policy.md` §4.3 に記録する — 済み。`0992b1e`

§12 は前のレビューの記録であり、書き換えない。

## 14. 改訂（2026-11-28、2回目）：§2 のレビューへの対応

§13 の改訂に対する別のレビューの一覧を、1件ずつ原典と実測で確かめてから直した。直した場所は §2「レポーターと報告の形」（書き直し）、§3 の I5、§6（出力の形の段落と `console_reporter.qnt` の見直し）、§7、§13 の追記、`crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt`、新しい `docs/design/issue-299/`（出力の例を原典から導くスクリプト・駆動のプログラム・期待の出力）である。方針は `pekko-semantics-first.md` とオーナー決定（2026-11-28）による。Rust で同じ振る舞いを作れるものは原典どおりにし、直すのに公開 API の判断が要るものは §2「原典と違う点」に書いて報告に上げた。

| 指摘 | 対応 | 確かめたことと直した場所 |
|:---|:---|:---|
| 1-1 §2 の「以上」と「超える」の矛盾 | 採る | `AbstractHistogram.java` 1446行は `>=`。0〜4 の5件の 75% は3（`.expected` でも3）。§2「ヒストグラムの値の求め方」を「以上」にそろえた |
| 1-2 タイマーの4行と I5 と問い2 が両立しない | 採る | `KnownOpsInTimespanTimer.scala` 42〜46行と `PekkoConsoleReporter.scala` 128〜136行で、原典は未停止でも4行を出す。問い2を原典どおり（負の値を出す）に決め、I5 は公開の口の性質に限った（§2「未停止のタイマー」、§3） |
| 1-3 §13 の「一致」と §2 の「1刻みずれる」 | 採る | クレートの `iter_quantiles(5)` を実測し、14行対15行、0.6 と 0.8 の行の値と件数が違い 0.825 の行が無いことを確かめた。§2 を実測どおりに書き、§13 に追記した |
| 1-4 非 unix の値は NaN ではない | 採る（例外の種類は訂正） | 原典は非 unix で値を返さず例外を投げる。ただし例外は `NoSuchMethodException` ではなく `ClassCastException` である。`UnixOperatingSystemMXBean` は Windows の JVM でもクラスとして存在するため `findVirtual` は成功し、`invokeExact` の引数の型変換で落ちる。スクリプトで確かめた。関わる行は `FileDescriptorMetricSet.scala` 35〜40・48〜53・61〜63行、`FileDescriptorMetricSetSpec.scala` 31〜32行（§2「非 unix のファイルディスクリプタ」） |
| 1-5 §7 の「goal は null」 | 採る | ed9fba5 の `ledger/nodes.yaml` 33485行は `goal: G0issue183`。§7 を時点つきの記述に直した |
| 1-6 行番号の宣言が原典とリポジトリを区別しない | 採る | §2 の冒頭に書き方を定め、原典はファイル名つき、リポジトリは「（ed9fba5）」つきに書き分けた |
| 2-1 出力の例の導き方が無い | 採る | `docs/design/issue-299/derive-console-reporter-examples.sh` を置いた（§2「出力の例の導き方」）。152行の呼び出しが2引数の `Double` 版（1737〜1740行）で刻みが5であることも書いた |
| 2-2 ファイルディスクリプタの3つを報告側が区別する口が無い | 採る | 非公開の読み `FileDescriptorReading` と `FileDescriptorGauge` の非公開の口を設計した。公開の形は変えない（§2「報告の作りと、確かめる口」） |
| 2-3 改行 | 採る | 原典は `%n`・`println` が `line.separator`、分布の表だけ `\n`。`-Dline.separator=$'\r\n'` で確かめた。Rust は `cfg(windows)` で CRLF、表は常に LF（§2「改行」） |
| 2-4 未停止のタイマーの期待の文字列 | 採る | §2「未停止のタイマー」と §15 の R10・R11・R13 |
| 3-1 ファイルディスクリプタの値を注入する口が無い | 採る | 読みを手で作って `render` を呼ぶ単体テストの口にした（§2、§15 の R3〜R7） |
| 3-2 item 4 の入力と、空の種類の見出しを出さない項目が無い | 採る | §15 の R20（入力つき）と R22 |
| 3-3 問い1が未決のまま例を固定している | 採る | 原典の規則（`PekkoConsoleReporter.scala` 64・171〜175行）で決め、原典の実行時クラスの名前を Scala 2.13.18 のコンパイル結果で確かめた（§2「見出しの名前」） |
| 3-4 item 13 の `ops/s` と `time`・`avg` の書式 | 採る | 経過0で `Infinity`、`%.4g` の指数表記を実測した。§15 の R10 は完全一致、R14 は1つの述語にした |
| 3-5 未停止のタイマーを確かめる項目が無い | 採る | §15 の R10・R11・R13 |
| 4-1 §6 の「同じ入力なら同じ文字列」が §2 と食い違う | 採る | 報告を「読む」と「書く」に分け、決定的なのは「書く」だけと §6 に書いた |
| 4-2 `report_and_clear_metrics` を Quint とテストのどちらで見るか | 採る | テストで見る（§6、§15 の R12）。当時は、原典と違い報告中の登録が残ることを §2「原典と違う点」に記録した。#339 で報告成功時の消去を原典に合わせた（`MetricsKit.scala` 96〜99行） |
| 4-3 出力のロックと停止の順序が Quint に無い | 採る | `outputLock` と不変条件 `noStopHoldsTheOutput` を足した（§6） |

採らなかった指摘は無い。1-4 だけは、指摘の結論（非 unix では値が返らない）を採り、例外の種類と行番号を一次情報で直した。

## 15. テストの担当への申し送り

置き場所は2つである。単体テストは `crates/actor-testkit/bundle/src/metrics_kit/console_reporter_test.rs`（`console_reporter.rs` に `#[cfg(test)] #[path = "console_reporter_test.rs"] mod tests;`）で、非公開の読みを手で作って `render` を呼ぶ。結合テストは `crates/actor-testkit/bundle/tests/console_reporter_output_test.rs` で、公開の `ConsoleReporter::new(verbose).report(&metrics, &mut Vec<u8>)` を呼ぶ。どちらも原典外のテストであり、台帳の5ケースに数えない（§7）。

共通の約束を先に書く。

- `NL` は結合テストでは `if cfg!(windows) { "\r\n" } else { "\n" }`、単体テストでは `render` に渡した区切りである。単体テスト（R2〜R7、R10、R11、R20）は区切り `"\n"` で `render` を呼ぶ。`"\r\n"` を渡すのは R21 だけである。単体テストの `verbose` は、R21 が `true`、ほかは `false` である（R15 の読みを使う R21 だけが分布を出す）。百分位の分布の表の行（見出し・その後の空行・各行・`#[` の3行）は常に `"\n"` である。
- 期待の文字列の元は `docs/design/issue-299/console-reporter-examples.expected` の節（`=== ` の行の名前で引く）である。そこから次の3点だけを差し替える。(1) 独自の3種類（タイマー、ヒストグラム、平均ゲージ）の項目の順をキー順にする（原典はハッシュ順、Rust はキー順。§2「キーの順序」）。(2) タイマーの見出しを `-- KnownOpsInTimespanTimer ` と `-` 53個にする（`.expected` には駆動のプログラムの無名の子クラスの名前が出ている）。(3) 行の区切りを `NL` にする。
- 見出しの `-` の数は `76 - 名前の長さ` である。`AveragingGauge` は62個、`FileDescriptorMetricSet$$anon$1` と `$$anon$2` は45個、`FileDescriptorRatioGauge` は52個、`KnownOpsInTimespanTimer` は53個、`HdrHistogram` は64個。どれも改行を除いて80文字である。
- 表の「red」は、いまの実装（`console_reporter.rs` 49〜77行（ed9fba5）の `key: gauge value=...` の形）で落ちる項目である。「緑のまま」はいまの性質を固定する項目である。

| # | 口 | 入力 | 期待 | いま |
|:---|:---|:---|:---|:---|
| R1 | 結合 | 空の `BTreeMap` | 出力は `NL` ちょうど | red |
| R2 | 単体 | 区切り `\"\n\"`、`verbose = false`。キー `k` に次の読みを1つだけ置いて、6回 `render` する。(1) `AveragingGauge { value: 2.5 }`、(2) `FileDescriptor(Open(Some(42)))`、(3) `FileDescriptor(Max(Some(1024)))`、(4) `FileDescriptor(Ratio(0.5))`、(5) `KnownOpsInTimespanTimer { ops: 10, elapsed_nanos: 1234567 }`、(6) 5 を1件記録したヒストグラムの `HdrHistogram { snapshot, unit: \"ns\" }` | 出力の1行目は順に、`-- AveragingGauge ` と `-` 62個、`-- FileDescriptorMetricSet$$anon$1 ` と `-` 45個、`-- FileDescriptorMetricSet$$anon$2 ` と `-` 45個、`-- FileDescriptorRatioGauge ` と `-` 52個、`-- KnownOpsInTimespanTimer ` と `-` 53個、`-- HdrHistogram ` と `-` 64個。どれも80文字 | red |
| R3 | 単体 | `metrics-kit.avg-size` に `AveragingGauge { value: 2.5 }`、`metrics-kit.file-desc.file-descriptors.file-descriptors-{max,open,ratio}` に `Max(Some(1024))`・`Open(Some(42))`・`Ratio(0.041015625)` | `.expected` の `=== gauges: averaging gauge and file descriptors 42/1024` の節（15行。末尾は空行2つ） | red |
| R4 | 単体 | R3 からファイルディスクリプタの3つだけ | `=== gauges: file descriptors only` の節。見出しは `-- FileDescriptorMetricSet$$anon$2 ` と `-` 45個 | red |
| R5 | 単体 | `Max(Some(0))`・`Open(Some(42))`・`Ratio(f64::NAN)` | `=== gauges: file descriptors with limit 0` の節（`value = 0`、`value = NaN`） | red |
| R6 | 単体 | `Max(None)`・`Open(None)`・`Ratio(f64::NAN)`（非 unix） | 書かれたのは見出しの1行と `  metrics-kit.file-desc.file-descriptors.file-descriptors-max` + `NL` だけで、`render` は `Err`（`io::ErrorKind::Unsupported`）を返す | red |
| R6w | 結合 | `MetricsKit::measure_file_descriptors(&MetricKey::from_string(\"metrics-kit\").child(\"file-desc\"))` の後の `registered_metrics()` を `ConsoleReporter::new(false)` で `report`。`cfg(unix)` では、テストが同じプロセスで `libc::getrlimit(libc::RLIMIT_NOFILE, ..)` を呼んで soft（`rlim_cur`）を読む（前提：`getrlimit` が0を返し、`/proc/self/fd` か `/dev/fd` の `read_dir` が成功すること。崩れていたら前提の崩れとして `panic!` する） | `cfg(windows)`: R6 と同じ出力と `Err`（`Unsupported`）。`cfg(unix)`: `Ok`。1行目は `-- FileDescriptorMetricSet$$anon$2 ` と `-` 45個。2〜7行目はキー順に `...-max`・`...-open`・`...-ratio` のキーと値の行。上限の値の行は `             value = ` の後がテストの読んだ soft の10進とちょうど一致する（1048576 のような数を決め打ちしない）。開数の値の行は `             value = ` の後が `^[0-9]+$`。比率の値の行は `             value = ` の後が `Double.toString` の形の `^[0-9]+\.[0-9]+(E-?[0-9]+)?$` で、`NaN` ではない（上限が大きいと `4.00543212890625E-5` のような指数表記になる。§2「ファイルディスクリプタ」） | red |
| R7 | 単体 | `...-ratio` に `Ratio(f64::NAN)` だけ | `=== gauges: the ratio alone on a non-unix bean` の節。見出しは `-- FileDescriptorRatioGauge ` と `-` 52個 | red |
| R8 | 結合 | `metrics-kit.a-empty`（何も足さない）、`b-tiny`（0 を9999個と 1）、`c-quarter`（0 を3個と 25）、`d-whole`（0 と 4）、`e-eighth`（0 を7個と 1）の `AveragingGauge` | ゲージの節は `.expected` の `=== averaging gauges` と同じ（`NaN`、`1.0E-4`、`6.25`、`2.0`、`0.125`）。平均ゲージの節はキー順で `avg = NaN`、`avg = 0.00`、`avg = 6.25`、`avg = 2.00`、`avg = 0.13` | red |
| R9 | 結合 | キーは `MetricKey::from_string(\"metrics-kit\").child(\"\u{E000}\")` と `MetricKey::from_string(\"metrics-kit\").child(\"\u{1F600}\")`（`from_string(\"metrics-kit.\u{E000}\")` は `.` を `-` に整形するので使わない。I1）。前者に 1、後者に 2 を足した `AveragingGauge` を `average_gauge` で作り、`ConsoleReporter::new(false)` で `report` | 2つの節のどちらも U+1F600 のキーが先（ゲージの節は `.expected` の `=== key order` の節（75〜88行）のゲージの部分（76〜80行）と同じ。平均ゲージの節もキー順で U+1F600 が先） | red |
| R10 | 単体 | タイマーの読み `(ops, elapsed_nanos)` を `metrics-kit.t1-ms` (10, 1234567)、`t2-zero` (10, 0)、`t3-unstopped` (10, −123456789012345)、`t4-no-ops` (0, 1000)、`t5-no-ops-zero` (0, 0) | キー順に、`=== timers` の節の各4行（例: `              time = 1.235 ms`、`             ops/s = 8100.01`、`               avg = 123.5 μs`、`             ops/s = Infinity`、`              time = -1.235e+14 ns`、`             ops/s = -0.00`、`               avg = -1.235e+13 ns`、`               avg = 1.068e+05 d`、`             ops/s = NaN`）。見出しは `-- KnownOpsInTimespanTimer ` と `-` 53個 | red |
| R11 | 単体 | `metrics-kit.t6-unstopped-no-ops` に (0, −123456789012345) | 見出し、キー、`               ops = 0`、`              time = -1.235e+14 ns`、`             ops/s = -0.00` まで書き、`render` は `Err`（`io::ErrorKind::InvalidInput`）を返す（`=== a timer whose avg is Long.MinValue`） | red |
| R12 | 結合 | 設定は `MetricsKitSettings::default()`（`scheduled_report_interval` が0なので定期報告のスレッドは起動しない）。kit は `Arc::new_cyclic(\|weak\| MetricsKit::with_output(settings, Box::new(RegisteringOutput { kit: weak.clone(), registered: false, bytes })))` で作る（`Weak<MetricsKit>` を構築の前に得る）。`RegisteringOutput` の `write` は、最初の呼び出しだけ `kit.upgrade()` で得た kit に `average_gauge(&MetricKey::from_string(\"metrics-kit\").child(\"late\"))` を呼び、`buf` を `bytes` に足す。先に `metrics-kit.avg-size` を登録してから `report_and_clear_metrics()` | 後の `registered_metrics()` は空。最初の write で登録した `metrics-kit.late` も消える。kit への参照は `Weak` で持たせ、循環させない | 緑のまま |
| R13 | 結合 | `b` = 構築の直前の `SystemTime::now().duration_since(UNIX_EPOCH)` のナノ秒、`KnownOpsInTimespanTimer::new(10)`、`a` = 構築の直後の同じ値（前提：`10^18 <= b <= a <= i64::MAX`、すなわち 2001-09-09 から 2262-04-11 の間。外れたら前提の崩れとして `panic!` する）。止めずに `Metric::KnownOpsInTimespanTimer` で `ConsoleReporter::new(false)` の `report` | 4行が `               ops = 10`、`time` の行、`             ops/s = -0.00`、`avg` の行。`time` の行は `^              time = -([1-9]\.[0-9]{3})e\+18 ns$` に合い、取り出した `-m × 10^18` を `t` とすると `-a - 5×10^14 <= t <= -b + 5×10^14`（4桁に丸めた幅）。`avg` の行は `^               avg = -([1-9]\.[0-9]{3})e\+17 ns$` に合い、`-m × 10^17` を `v` とすると `-a/10 - 5×10^13 <= v <= -b/10 + 5×10^13` | red |
| R14 | 結合 | `KnownOpsInTimespanTimer::new(10)` を `stop()` してから `ConsoleReporter::new(false)` で `report` | 4行が `               ops = 10`、`time`、`ops/s`、`avg` の順。`time` の行は `              time = ` の後が `PrettyDurationInput::Finite(Duration::from_nanos(timer.elapsed() as u64)).pretty()`（`fraktor_actor::kernel::pretty_duration::PrettyDurationInput`）とちょうど一致する。`avg` の行は `               avg = ` の後が `PrettyDurationInput::Finite(Duration::from_nanos(timer.avg_duration_nanos() as u64)).pretty()` とちょうど一致する（`ops` が10で経過が非負なので `avg` は非負）。単位は `ns`・`μs`・`ms`・`s`・`min`・`h`・`d` のどれでもよく、`1000 μs`（999.96 μs の4桁）や `1.068e+05 d` の形も含む。`ops/s` の行は `             ops/s = ` の後が `^([0-9]+\.[0-9]{2}\|Infinity)$` に合い、数なら `timer.ops_per_second()` との差が 0.005 以下 | red |
| R15 | 結合 | `HdrHistogram::new(100_000_000, 4, "ns")` に 0〜4 を1回ずつ、`verbose = true` | `=== HdrHistogram: 0..4, verbose` の節。9行と、分布の見出し・空行・15行・`#[` の3行。分布の部分の区切りは常に `"\n"`、それ以外は `NL` | red |
| R16 | 結合 | R15 と同じで `verbose = false` | 9行だけで、`       Value     Percentile TotalCount 1/(1-Percentile)` の行が無い。`count` と `median` の行も無く、`stddev` の行に単位が無い | red |
| R17 | 結合 | 空の `HdrHistogram`、`verbose = true` | `=== HdrHistogram: empty, verbose` の節（`min = 0 ns` … `99.9% <= 0 ns`、分布は見出し・空行・`#[` の3行だけ） | red |
| R18 | 結合 | 1 を7件と 2 を1件 | `=== HdrHistogram: seven 1s and one 2` の節（`mean = 1.13 ns`、`stddev = 0.33`、`75% <= 1 ns`、`95% <= 2 ns`） | red |
| R19 | 結合 | ケース4の入力（0〜1,579,331 を11回と 1,579,331）、`verbose = false` | `=== HdrHistogram: case 4 input, not verbose` の節（`max = 1579391 ns`、`mean = 789666.04 ns`、`stddev = 455913.92`、`75% <= 1184511 ns` …）。約1,737万回の記録のため、このファイルで1本だけにする | red |
| R20 | 単体 | `metrics-kit.avg-size` に `AveragingGauge { value: 2.5 }`、`metrics-kit.hist.hdr-histogram` に 5 を1件のヒストグラム、`metrics-kit.timer` に (10, 1234567) | 種類の順がゲージ、タイマー、ヒストグラム、平均ゲージ。`=== kinds in order` の節と同じ（タイマーの見出しだけ差し替え） | red |
| R21 | 単体 | R15 の読みを区切り `"\r\n"` で `render` | `=== crlf: HdrHistogram 0..4, verbose` の節の `<CR>` を `"\r"` にしたもの | red |
| R22 | 結合 | `HdrHistogram` だけを登録 | `-- ` で始まる行がちょうど1つ（`-- HdrHistogram`）で、`-- AveragingGauge`・`-- KnownOpsInTimespanTimer`・`-- FileDescriptor` で始まる行が無い。出力の末尾は `NL` + `NL` | red |
| R23 | 結合 | いつも失敗する `Write` | `report` は `Err` を返す | 緑のまま |
| R24 | 結合 | `HdrHistogram::new(100_000_000, 4, "ns")` に `update_with_count(1, 999)` と `update_with_count(2, 1)`（全件数 1000）、`verbose = false` | `=== HdrHistogram: 999 1s and one 2, the 99.9% rank at 1000` の節と完全一致。要の行は `            99.9% <= 1 ns`（順位は 999。§2「ヒストグラムの値の求め方」の順位の式） | red（ff00fe4 は `99.9% <= 2 ns`） |
| R25 | 結合 | 同じ構築子に `update_with_count(1, 40959)` と `update_with_count(2, 41)`（全件数 41000）、`verbose = false` | `=== HdrHistogram: 40959 1s and 41 2s, the 99.9% rank at 41000` の節と完全一致。要の行は `            99.9% <= 1 ns`（順位は 40959）。R24 は通るが 1 ulp を下げていない形（`ceil((p × n) / 100)`、順位 40960）を、この項目が捕まえる | red（ff00fe4 は `99.9% <= 2 ns`） |
| R26 | 結合 | `HdrHistogram::new(100_000_000, 5, "ns")` に `update_with_count(0, 2)` と `update_with_count(1, 1)`、`verbose = true` | `=== HdrHistogram: 5 significant digits, verbose` の節と完全一致。要の行は `#[Mean    =      0.33333, StdDeviation   =      0.47140]` と `#[Max     =      1.00000, Total count    =            3]`（小数5桁） | red（ff00fe4 は小数4桁の `0.3333`・`0.4714`・`1.0000`。データの行は一致する） |
| R27 | 結合 | `HdrHistogram::new(100_000_000, 0, "ns")` に `update_with_count(0, 2)`、`update_with_count(1, 1)`、`update_with_count(1000, 3)`、`verbose = true` | `=== HdrHistogram: 0 significant digits, verbose` の節と完全一致。要の行は `#[Mean    =          384, StdDeviation   =          384]` と `#[Max     =         1023, Total count    =            6]`（小数点が無い） | red（ff00fe4 は `384.1667`・`383.8335`・`1023.0000`） |

R24〜R27 の「いま」は、ff00fe4 の本番に対するものである（ほかの行の「いま」は ed9fba5 に対するもの）。期待の節は、どれも原典を動かして得たものである（§2「出力の例の導き方」）。

百分位の順位は、R24 と R25 の2つで捕まえる。R24 は、いまの本番の形（1 ulp の補正が無く、割ってから掛ける）で落ちる。R25 は、順だけ直して 1 ulp を下げない形でも落ちる。1 ulp を下げて割ってから掛ける形は、全件数 1〜10^8 のどれでも原典と同じ順位になる。そのため、この形を捕まえる入力は無い。計算の順は、テストではなく §2 の式で決める。

書式の関数（`Double.toString`、HALF_UP の固定小数、負を受ける `%.4g`）は、上の項目の期待の文字列で決まる。別に関数だけを確かめる項目を足すなら、`0.125` の2桁が `0.13`、`-0.0` の2桁が `-0.00`、`f64::INFINITY` の2桁が `Infinity`、`1.0e-4` の `Double.toString` が `1.0E-4`、`2.0` が `2.0`、−1.23456789012345e14 の4桁の `%g` が `-1.235e+14` を入れる。ファイルディスクリプタの比率の `Double.toString` では、`4.0 / 1048576.0` が `3.814697265625E-6`、`42.0 / 1048576.0` が `4.00543212890625E-5`、`4.0 / 9223372036854775807.0` が `4.336808689942018E-19` を入れる（原典の JVM で確かめた値。§2「ファイルディスクリプタ」）。上限の読み `Max(Some(9223372036854775807))` の値の行は `             value = 9223372036854775807` である。

既存のテストとの関係。`metrics_kit_edge_case_test.rs` の `an_unstopped_timer_has_no_elapsed_time`（公開の口が `None`）と、`metrics_kit_review_followup_test.rs` の `report_and_clear_keeps_the_metrics_when_the_output_fails` は、この設計でも変わらない。報告の文字列の中身を確かめている既存のテストは、`output.text().matches("metrics-kit.avg-size")` のようにキーの文字列だけを見ているので、形が変わっても落ちない見込みである（第2段で確かめる）。

### 本番の担当への申し送り

#299 の設計の3回目の改訂で、本番コードと rustdoc の担当（muse）に申し送った事項を記す。当時の申し送りに公開型の変更は含まれていなかった。

1. **出力のロックの契約の rustdoc。** §17 の改訂で、§2「出力のロックの契約」を直した。ff00fe4 の `metrics_kit_value.rs` の文書（`MetricsKit` の 149〜160行と `with_output` の 173〜175行（ff00fe4））を、それに合わせる。直すのは次の4点である（PR #354 のレビューのスレッド PRRT_kwDOVqFd6869BRNB・BW75・BW77・BW78・BW8A に当たる）。
   - 書き手のロックを、`write` だけでなく `flush` でも取るロックとする（報告は最後に `flush` を呼ぶ。`console_reporter.rs` 156行（ff00fe4））。
   - 「deadlocks」を「can deadlock」にし、条件を書く。停止・ドロップは、報告スレッドが報告の途中で書き手のロックを待っていれば行き詰まる。報告は、報告スレッドが出力のロックを持って書き手のロックを待っていれば行き詰まる。再入できない書き手のロックなら、報告は必ず行き詰まる。
   - 「Another thread holding the writer's lock does not deadlock; that only delays …」に条件を付ける。そのスレッドが停止や報告の完了を待たずにロックを手放せる限り、遅れるだけである。そのスレッドが停止や報告をしているスレッドを待てば、待ちの輪になる。この待ちは kit の外のものなので、呼び出し側が避ける。
   - 2つ目の契約を足す。書き手の `write` と `flush` の中から、同じ kit の `shutdown_metrics`・ドロップ・`report_metrics`・`report_and_clear_metrics` を呼ばない。同じ kit への登録はよい。`with_output` の文書にも書く。
   - `report_metrics`・`report_and_clear_metrics`・`shutdown_metrics` の文書の、契約への参照（313・326・348行（ff00fe4））は、そのまま残す。
2. **ファイルディスクリプタの開数。** #299 の申し送りでは、`read_dir` の要素数から列挙用の1本を引くよう求めた。PR #354 で反映済み。PR #528 で公開ゲージの開数の型も `u64` になった。
3. **未停止のタイマーの開始時刻の読み。** これから足す非公開の読みでは、`as_nanos()` から `i64` へ `i64::try_from(..).unwrap_or(i64::MAX)` で飽和させる（§2「未停止のタイマー」）。
4. **百分位の順位（§17 の改訂で足した）。** `console_reporter.rs` 318行（ff00fe4）の `value_at_percentile` の順位を、§2「ヒストグラムの値の求め方」の順位の式にする。`percentile.next_down().clamp(0.0, 100.0)` に全件数を掛けてから 100 で割り、`ceil` し、`max(1.0)` を取る。R24・R25 が red から緑になる。原典と同じ、`p` が0のときに階級の下端を返す分岐（`AbstractHistogram.java` 1448〜1450行）は、報告の5つの百分位では通らない（PR #354 のレビューのスレッド PRRT_kwDOVqFd6869BRLz・BWlp・BW70 に当たる）。
5. **分布の末尾の桁（§17 の改訂で足した）。** `console_reporter.rs` 376〜379行（ff00fe4）で、`Mean`・`StdDeviation`・`Max` の桁を4ではなく `snapshot.sigfig() as usize` にする（データの行と同じ）。桁が0のときは、小数点を出さずに HALF_UP で整数に丸める。`format_fixed(.., 0, 12)` がそう書くかも確かめる。R26・R27 が red から緑になる（スレッド PRRT_kwDOVqFd6869BRMV に当たる）。


## 16. 改訂（2026-11-28、3回目）：敵対的な読みと #340 への対応

77c2acf の設計と `.qnt` に対する敵対的な読み（DS41F、2026-11-28）を、1件ずつ原典・本番のコード・実測で確かめてから直した。あわせて #340 の結果とオーナー決定（#340 のコメント、2026-11-28）を入れた。表の行番号は 77c2acf のものである（この改訂で行がずれた）。§12 と §14 は前の改訂の記録であり、書き換えない。

| 指摘 | 対応 | 確かめたことと直した場所 |
|:---|:---|:---|
| 1-1 §10 の境界値が「記録できる」と読める | 採る | I4・§4 と同じく、`134_217_727` と `100_000_001` は記録でき、`134_217_728` と負の値は範囲外と書き分けた（§10 の 3.） |
| 1-2 百分位の「参考値」と R15〜R19 の完全一致 | 採る | 204行を、#299 で百分位を原典と完全に一致させる文に直した（§2「ヒストグラムの実装方法」） |
| 1-3 I2・P4 と measure_file_descriptors の再呼出 | 採る | 原典 `MetricsKitOps.scala` 38・47・64〜66行は `getOrRegister`、106行は `registerAll`。I2・P4 を `getOrRegister` の3メソッドに限り、`measure_file_descriptors` は種類によらず `InvalidArgument`（`metrics_kit_value.rs` 288〜291行）と書いた |
| 1-4 「registerAll と同じく一括」と I8 の全か無か | 採る | `MetricRegistry.java` 595〜603行は1件ずつ `register`（164〜169行）。判断4と I8 を原典どおりの説明に直し、全か無かを「原典と違う点」に足した。直すには既存のテスト（`measuring_file_descriptors_registers_all_or_nothing`）を変えるので、設計には書かず報告に上げた |
| 1-5 §13 の「2行だけ」 | 採る | 文を置き換え、もとの文を括弧で残した（§13） |
| 1-6 判断5の「種類が違う場合にも検証と構築と登録」 | 一部を採る | 原典 `MetricsKit.scala` 170〜172行は、種類の衝突のメッセージのために名前渡しの `metric` を評価し、`HdrHistogram.scala` 34行は構築のときに Java の `Histogram` を作るので、衝突でも構築（検証）はする。誤りは「登録」だけである。判断5を原典どおりに直した。当時の本番（263〜273行）は衝突時に検証を省き、原典と異なるエラーを返していた。この差を報告し、後に #452 で修正した |
| 1-7 §6 の「単体テストが render で」 | 採る | 単体と結合の両方の口で確かめると直した（§6） |
| 1-8 §2 の「計測のモジュールは無い」「依存は fraktor-actor だけ」 | 採る | 第1段（b591452）の記録と明記し、いまの13ファイルと `Cargo.toml` 9〜15行の依存を書いた |
| 1-9 220行の HEAD 74cff4c | 採る | HEAD の SHA は書かず、「ed9fba5 の上に文書と `.qnt` だけ」を `git diff --name-only ed9fba5` で確かめる形にした |
| 1-10 251〜253行のファイル名の省略 | 採る | `PekkoConsoleReporter.scala` を足した |
| 1-11 433行の「比率は NaN と書く」 | 採る | 比率まで書き進んだときだけと限り、3つでは上限で止まることを書いた（`.expected` 39〜42行） |
| 1-12 158行の「即座に止める」 | 採る | 停止を求めて終わるまで待つ、と境界の節に合わせた |
| 2-1 開始時刻の i64 と「2286年」 | 採る | `i64::MAX` ナノ秒は 2262-04-11。`i64::try_from` で飽和させ、指数18の範囲を 2001-09-09〜2262-04-11 と書いた（§2「未停止のタイマー」、R13） |
| 2-2 `iter_recorded()` の値と件数 | 採る | `value_iterated_to()`（上端）と `count_at_value()` を使い、中点は `median_equivalent` と書いた（hdrhistogram 7.6.0 `src/iterators/mod.rs` 114・137・226〜228行） |
| 2-3 出力のロックの契約は誰に対してか | 採る | `.qnt` の待ちの輪で確かめた。行き詰まるのは、書き手のロックを持つスレッド自身が停止・ドロップ・報告をする場合だけで、別のスレッドが持つのは遅れだけである。494行の「停止する呼び出し側」が近いが報告が抜けており、本番の文書（149〜154行）は全員に禁じて広すぎる。正しい契約を §2「出力のロックの契約」に書き、本番の文書の直しを申し送った |
| 2-4 R6w の unix 側が OS の読み取りの成功を前提にする | 採る | 前提（`getrlimit` と `read_dir` の成功）をテストが確かめて `panic!` する形にした（R6w） |
| 2-5 `with_output` の書き手と `StdoutLock` | 採る | 書き手のロックを `new` の `StdoutLock` と `with_output` の書き手のロックに分けて契約に書き、`.qnt` の `writer` にした |
| 2-6 R14 が `d` と指数表記を落とす | 採る | `PrettyDuration.scala` 75〜83行は `d` を持つ。JVM で `%.4g` の 999.96 が `1000`、`1.0e5` が `1.000e+05` になることを確かめ、R14 を公開の `PrettyDurationInput` との一致に直した |
| 3-1 R9 のキーの作り方 | 採る | `from_string("metrics-kit").child(..)` と書いた |
| 3-2 単体テストの区切り | 採る | 共通の約束に、単体は `"\n"`、R21 だけ `"\r\n"` と書いた |
| 3-3 R12 の `Weak` の注入と間隔0 | 採る | `Arc::new_cyclic` と `MetricsKitSettings::default()` を書いた |
| 3-4 R6w の期待が OS で変わる | 採る | 上限はテストが読んだ soft と一致、開数と比率は形、とした |
| 3-5 R13 の期待が時計に依存 | 採る | 構築の前後の時計から期待の範囲を決める形にした |
| 3-6 R14 の述語 | 採る | 2-6 と同じ |
| 3-7 R2 の読みの入力 | 採る | 6つの読みと、名前ごとの1行目を書いた |
| 4-(a) 壊した版 | 採る | 作り直したモデルで13版を作り、すべて違反した。スクリプトを置いた（§6） |
| 4-(b) 各 action | 採る | 14の action の本数を数え直した（§6） |
| 4-(c) `outputLock` が2つのロックを1つに写す | 採る | `outputMutex` と `writerLock` に分け、書き手の種類を `writer` にした。対応表を作り直した（§6） |
| 4-(d) 行き詰まりを検査していない、反例 | 採る（反例は一部訂正） | 行き詰まりを待ちの輪 `deadlocked` として定義し、`noDeadlock` を足した。止まっているスレッドはロックを手放せない形にした。反例そのものは、A と D が別のスレッドなら A が手放せるので遅れであり、D 自身が持つときに行き詰まる。どちらも run にした（§6） |
| 5-1〜5-5 回答表と本文の食い違い | 採る | 1-5、1-9・1-10、2-1、2-3・4、1-7 の直しで本文を回答表に合わせた |

#340 から入れたこと（オーナー決定の条件の (1)〜(4) と書式）。

- (1) 「原典の JVM は HotSpot の `MaxFDLimit` で soft を上げるので、同じ環境でも値が違う。Pekko の振る舞いは soft を返すことで、それは写している」を §2「ファイルディスクリプタ」と「原典と違う点」に書いた。210〜212行の `u64::MAX` の前提を、macOS の `2^63 - 1` と Linux では無制限にできないことに直した。210行の開数は、原典が読み取りの1本を数えないので1を引くと直した（本番は申し送り）。
- (2) ライブラリはプロセスの rlimit を書き換えない、と書いた。
- (3) 試験はその環境の `getrlimit` の soft と一致を確かめ、数を決め打ちしない（R6w）。
- (4) 台帳は JVM の環境の違いとして記録し、移植済みに数える（§7）。
- 比率が 0.001 未満のときは、原典どおり `Double.toString` の指数表記にする（§2「ファイルディスクリプタ」、書式の例は §15）。

読みに無かったが、`.qnt` を作り直して見つかったこともある。書き手のロックを持つスレッドが `report_metrics()` を呼ぶと、停止が無くても、報告スレッドとの間でロックの順が逆になって行き詰まる。前の版の §6 (d) は、これを「`StdoutLock` は再入できる」として範囲の外に置いていたが、誤りだった。契約に `report_metrics()` と `report_and_clear_metrics()` を足した（§2「出力のロックの契約」）。

## 17. 改訂（2026-11-28、4回目）：PR #354 のレビューのスレッドへの対応

PR #354（枝 `j5ik2o/issue-299-console-reporter`、ff00fe4 に main の ad9d351 を取り込んだもの）の未解決スレッド15件を、Opus の読み手が原典と実測で読んだ（15件中14件が当たる）。この改訂では、そのうち設計・`.qnt`・スクリプトの分を直した。テストと本番のコードは書かず、§15 に申し送った。§12〜§16 は前の改訂の記録であり、書き換えない。スレッドの番号は GitHub の issue の番号と紛れるので、PRRT の ID で書く。

| スレッド | 当否 | 対応 | 直した場所 |
|:---|:---|:---|:---|
| PRRT_kwDOVqFd6869BRLz（Devin、99.9% の順位） | 当たる | 原典の順位の式（1 ulp 下げ、掛けてから割る、1 未満は1）を原典の行つきで書いた | §2「ヒストグラムの値の求め方」、§15 の R24・R25、本番の申し送り4 |
| PRRT_kwDOVqFd6869BRMV（Devin、分布の末尾の桁） | 当たる（指摘より広い。有効数字4以外はすべて違う） | 末尾の3行の書式を原典の行つきで書いた | §2「ヒストグラムの値の求め方」、§15 の R26・R27、本番の申し送り5 |
| PRRT_kwDOVqFd6869BRNB（Devin、別スレッドの外の待ち） | 当たる | 設計には但し書きがあった。遅れで済む条件を明確にした | §2「出力のロックの契約」、本番の申し送り1 |
| PRRT_kwDOVqFd6869BRNj（Devin、開数の −1 の検査が弱い） | 当たる | テストの担当の分。この改訂では直さない | ― |
| PRRT_kwDOVqFd6869BWlp（Cursor、1 ulp） | 根は当たる。75〜99% もずれるという部分は外れる | PRRT_kwDOVqFd6869BRLz と同じ。全件数 1〜10^6 の総当たりで、ずれるのは 99.9% だけ | §2「ヒストグラムの値の求め方」 |
| PRRT_kwDOVqFd6869BW7x（CodeRabbit、`.qnt` の run のガードの順） | 当たる | run を、フラグを立てた後で停止ロックを持つ形に置き換えた。対になる正の run と、`wakeToReport` の同じ形の2つを足した。壊した版の (a') を足した | `console_reporter.qnt`、§6 (a')、`check-console-reporter-qnt.sh` |
| PRRT_kwDOVqFd6869BW70（CodeRabbit、1 ulp） | 当たる | PRRT_kwDOVqFd6869BRLz と同じ | 同上 |
| PRRT_kwDOVqFd6869BW72（CodeRabbit、2^53 件で終わらない） | 事実は当たる。原典も同じに止まるので、直す対象としては当たらない | 直さない（運用担当の決め）。原典と同じ振る舞いとして書いた | §2「ヒストグラムの値の求め方」 |
| PRRT_kwDOVqFd6869BW75（CodeRabbit、`flush` のロック） | 当たる | 書き手のロックを `write` と `flush` で取るロックにした | §2「出力のロックの契約」、§6 (c)(d)、`.qnt` のコメント、本番の申し送り1 |
| PRRT_kwDOVqFd6869BW77（CodeRabbit、「必ず行き詰まる」） | 当たる | 「行き詰まりうる」とし、行き詰まる条件と戻る場合を書いた | §2「出力のロックの契約」、本番の申し送り1 |
| PRRT_kwDOVqFd6869BW78（CodeRabbit、「遅れるだけ」） | 当たる | PRRT_kwDOVqFd6869BRNB と同じ | 同上 |
| PRRT_kwDOVqFd6869BW8A（CodeRabbit、書き手からの再入） | 当たる | 2つ目の契約（書き手の呼び出しの中から同じ kit の停止・ドロップ・報告を呼ばない。登録はよい）を足した。モデルには無いことを書いた | §2「出力のロックの契約」、§6 (d)、`.qnt` の冒頭のコメント、本番の申し送り1 |
| PRRT_kwDOVqFd6869BW8D（CodeRabbit、ops/s の許容） | 当たる | テストの担当の分。この改訂では直さない | ― |
| PRRT_kwDOVqFd6869BW8F（CodeRabbit、python3 と jq） | 当たる | スクリプトの冒頭で python3 と jq を確かめ、要るコマンドを書いた | `check-console-reporter-qnt.sh`、§6 |
| PRRT_kwDOVqFd6869BW8H（CodeRabbit、JVM のロケール） | 当たる | 2回の `java` の実行でロケールを en-US に固定した（FORMAT の区分の鍵も） | `derive-console-reporter-examples.sh`、§2「出力の例の導き方」 |

スレッドには無い差が1つ見つかった。停止のときの最後の報告（原典の `ScheduledReporter.stop()` は `start` 済みなら最後に1回報告する）である。§2「原典と違う点」の表に1行足した。この PR では扱わず、#364 で扱う。

`.qnt` を直した後に、オーナーの決まりの (a)〜(d) を確かめ直した（`docs/design/issue-299/check-console-reporter-qnt.sh`、quint 0.32.0、2026-11-28）。

- (0) `quint typecheck` は通り、`quint test` は 36 passing、`quint run --invariant=invariant`（20歩、10,000本、種 0x2a）は違反なし。
- (a) 13の壊した版が、どれも狙った不変条件に違反した。前の版から変わっていない。
- (a') 停止ロックのガードを外した2版は、どの不変条件にも違反しない（2つの歩みの順の入れ替えで至れる状態だからである）。名前を決めた run が、2版とも落ちた。
- (b) 14の action の本数は、前の版と同じだった（action は変えていない）。
- (c) 対応表の `writerLock` と `takeTheOutput`・`finishPrinting` の行に `flush` を足した。ほかは変わらない。
- (d) 見られないものに、書き手の呼び出しからの再入（2つ目の契約）と、#364 の最後の報告を足した。
- `scripts/quint-check-specs.sh` も通した。
