# Serialization の移植の計画：crate の配置・型の割り当て・検証・段（#65）

> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

- 状態：計画。製品のコード、`ledger/nodes.yaml`、`docs/pekko-differences/` は変えていない。除外・`not_built`・`do_not_port` の候補は、すべて「オーナー未承認」の提案である。
- 固定の版：原典 Apache Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）、fraktor-rs `5ce09a989`。原典は `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>` で読んだ。以下、原典の `file:line` は `actor/src/main/scala/org/apache/pekko/serialization/` からの相対で書き、ほかのディレクトリはパスを全部書く。試験は `actor-tests/src/test/scala/org/apache/pekko/` からの相対で書く（例：`serialization/SerializeSpec.scala:186`）。
- 判断の進め方：型の割り当て、`no_std` での文脈の運び方、Lean に載せる範囲、JVM 固有のケースの扱いは、設計者案をアドバイザー（Fable 5.2）に当てて確かめた。表の「出どころ」の欄の「設計者案」は、オーナーの承認を受けていない。
- 前例：[stream-port-plan.md](stream-port-plan.md)（crate の配置と段の書き方）、[actor-typed-plan.md](actor-typed-plan.md)、[issue-190-bytestring-cases.md](issue-190-bytestring-cases.md)（legacy-1400 の 7 件の出どころ）。

## 結論

1. **新しい crate は作らない。** 直列化の本体は `fraktor-actor-kernel` の `kernel::serialization` に置き、判定だけを `fraktor-actor-domain` の `serialization` に切り出して Lean 4 にかける。`fraktor-actor-port` に足すのは gzip の展開の口 1 つだけで、その段（W7）まで足さない。`fraktor-actor-adaptor-tokio` には何も足さない。非同期の直列化器は `core::future::Future` を返すだけで、実行の口を要らない（§1）。
2. **型の割り当ては、名前つきの型の表と、宣言した親子の関係で解く（案 B2）。** 型は `TypeId` と安定した名前（`SerializableType`）で表の中に登録し、親子は `EventStream::declare_subclass`（`crates/actor/kernel/src/kernel/event/event_stream.rs:286`）と同じ形で宣言する。原典の `isAssignableFrom` を使う規則（もっとも狭い型を先にする並べ替え、`unique`、Java の直列化器を後回しにすること、競合の警告）を、この宣言した関係の上でそのまま写す。`linkme` の新しい使い方も、`core::any::type_name` に頼る照合も入れない（§2）。
3. **`reference.conf` の文字列の割り当ては、型つきの設定 `SerializationSettings` に写す。** fraktor には HOCON の読み手が無い（§0 の食い違い2）。`serializers`（別名から直列化器）と `serialization-bindings`（型の名前から別名）は 2 段の文字列の表として残し、`none` による無効化、未知の別名による起動の失敗も原典どおりにする（§2.4）。
4. **逆直列化の入れ子の深さは、スレッドローカルではなく引数で運ぶ。** `deserialize_binary` に `&mut DeserializeContext` を渡し、入れ子の逆直列化はその文脈を通す。`no_std` にスレッドローカルが無いことと、パニックで減算が抜ける穴の両方が、構造で消える（§3.2）。
5. **Lean 4 にかけるのは、スカラーと列挙だけを受ける 8 個の判定である。** 割り当ての選び方、識別子の重複、manifest の扱い、入れ子の深さ、展開の上限とその設定の読み方、`serialize-messages` の検査を飛ばすか、Java の直列化器の警告を出すか。`fraktor-actor-domain` は今 `alloc` を使っておらず（`crates/actor/domain/src/lib.rs`）、crate 全体を 1 本で抽出している（`tools/lean/targets/RestartHistory.json`）。だから並べ替えのような列の処理は kernel に残し、Quint と MBT で見る（§4）。
6. **Quint の仕様は 6 本で、どれも 1 本の MBT の再生と 1 対 1 で結ぶ。** 拡張の生成と再入、割り当ての解決とキャッシュの競合、manifest の扱いと入れ子の深さ、`serialize-messages` の検査とログの再入（Ticket 3165）、展開の上限、非同期の直列化器の同期の呼び出し（§5）。
7. **ケースの数。** 8 Spec の原典のケースは、書かれた `in` の数で 100 件、`foreach` を展開すると 169 件ある。関連の 3 issue が 9 件で、合わせて 178 件である。`WireConfigSpec` の 7 件は HOCON の読み手の判断待ちにする。残る 171 件のうち、132 件はそのまま写し、25 件は目的を保った代わりの試験で写す。14 件は、オーナーの承認が要る除外か `not_built` の候補として §6.4 に並べる（§6）。
8. **段は W1〜W8 の 8 段に分ける。** kernel-domain を触る段（W1・W2・W4・W5・W7）は、抽出のやり直しで生成物がぶつかるので、この順に1本ずつ進める。触らない段（W3・W3b・W6）は並べてよい。W7（展開）と W8（WireConfig）は、オーナーの判断が出てから始める（§7）。

---

## 0. 原典と issue の食い違い

この計画を書く前に、#65 の本文と原典を照らした。次の 6 点は issue の前提と原典が違う。計画は原典に合わせ、issue の受け入れ条件を直す材料としてここに置く。

| # | issue の前提 | 原典と fraktor の事実 | この計画の扱い |
|:---|:---|:---|:---|
| 1 | 「ID `0..=40` の内部予約チェック」 | 原典は予約を**検査していない**。予約はコメントだけ（`Serializer.scala:60`、`actor/src/main/resources/reference.conf:886`）。検査するのは識別子の重複だけ（`Serialization.scala:534-547`、`IllegalArgumentException`） | 重複の検査を写す。予約の範囲の検査は原典に無い拡張なので入れない。入れるならオーナーの承認が要る（§2.6、§8 の判断 J6） |
| 2 | 「既存実装の利用：`Config` パーサ」 | fraktor に HOCON の読み手は無い。`Settings` は名前と `ActorSystemSetup` だけを持つ（`crates/actor/kernel/src/kernel/actor/actor_system/configuration/settings.rs:50-73`）。設定は型つきの値で組む（例：`DnsSettingsConfig`） | 設定は型つきの `SerializationSettings` に写す（§2.4）。`WireConfig` は読み手が無いと写せないので、W8 をオーナーの判断待ちにする（§3.8） |
| 3 | 「`WireConfig` の include 禁止パース」「include 拒否規則」 | 原典は include を**拒否しない**。どの形の include も空のオブジェクトに解く（`WireConfig.scala:61-76`）。`include required(...)` も失敗しない（`serialization/WireConfigSpec.scala:63-65`） | 「拒否」ではなく「空に解く」を規則として写す（§3.8） |
| 4 | `Decompression`・`WireConfig` を actor の中で使う前提 | actor の中に呼び手は無い。`Decompression.gunzip` の呼び手は cluster・cluster-metrics・cluster-sharding・cluster-tools・distributed-data の直列化器、`WireConfig.parseString` の呼び手は cluster と remote の直列化器だけである（`git grep -n "Decompression\.\|WireConfig\." v2.0.0 -- '*/src/main/*'`）。actor-tests の Spec が直接呼ぶ | 段の最後に置き、actor の配送の経路にはつながない（§7） |
| 5 | `NestedDeserialization` を 8 Spec で確かめる前提 | 8 Spec にも関連 3 issue にも深さのケースは無い。深さを確かめる原典の試験は `remote/src/test/scala/org/apache/pekko/remote/serialization/NestedPayloadDepthSpec.scala`（remote の範囲）である | 深さは Quint・Lean・kernel の単体試験で受け持つ（§4、§5）。remote の Spec はこの計画の範囲の外 |
| 6 | 外部マクロ依存（`linkme` 等）を「増やさない」 | kernel はすでに `linkme = "=0.3.38"` に依存している（`crates/actor/kernel/Cargo.toml:36`、legacy-277 のライブラリ拡張）。原典の `SerializationExtension` はライブラリ拡張として起動時に読まれる（`actor/src/main/resources/reference.conf:78`） | 直列化器や型を集める新しい分散スライスは作らない。`SerializationExtension` の登録だけは、既存の `library_extension!` の列に 1 行足す形を案にする（§3.6、判断 J5） |

**ケースの数の食い違い。** 台帳の `test_cases_approx` は `PrimitivesSerializationSpec` を 5 件、`SerializeSpec` を 45 件と書いている。#65 は 23 件と 46 件と書いている。原典を数えると、`PrimitivesSerializationSpec` は書かれた `in` が 23 個で、`foreach` を展開すると 92 件になる（Long 7×3+1、Int 7×3+1、Boolean 4×3+1、String 4×3+1、ByteString 6×3+4）。`SerializeSpec.scala` は 7 クラスで 46 件である。台帳の台本 `ledger/tools/ledger_scala_cases.py` は、名前を文字列の補間で作るこのファイルを読めない（75 行目の `s"resolve serializer for value $item" in {` で止まる）。`SerializeSpec.scala` も 301 行目で読めない。移植の規約は「ケース数は近似でなく実数を数えて `cases` に記録する」（`docs/guides/porting-rules.md`）なので、この文書は展開した数を使う。台帳にどちらの数を書くかは、生成されるケースの数え方の前例に合わせて W3 の PR で決め、根拠をその PR に書く。

**原典の試験が何も確かめていない 5 件。** `PrimitivesSerializationSpec` の「have right serializer id」5 件（`serialization/PrimitivesSerializationSpec.scala:88-91`、`:111-114`、`:133-136`、`:157-160`、`:214-217`）は、`===` の結果を捨てているので何も確かめていない。しかも Int・String・ByteString の版は `1L` の型（Long、ID 18）を 19・20・21 と比べており、確かめれば偽になる。だから Rust の版は検索が成功することだけを見て、原典より強めない（`docs/guides/porting-rules.md` の「移植したテストを弱めない」と、原典の意味論を変えない決まりの両方を守る形）。この事実を移す PR に書く。

---

## 1. crate とモジュールの配置

### 1.1 依存の向き

依存の向きは変えない（`scripts/check_crate_dependencies.py:43-64`）。

```text
fraktor-actor (バンドル) ──┬──> fraktor-actor-kernel ──┬──> fraktor-actor-domain   （判定だけ。依存なし、alloc なし）
                           │                          └──> fraktor-actor-port            （W7 で展開の口を足す）
                           ├──> fraktor-actor-adaptor-std ──> fraktor-actor-port       （W7 で gzip の展開を足す）
                           └──> fraktor-actor-adaptor-tokio                             （足すものなし）
```

- kernel-domain を使ってよいのは kernel と kernel の試験だけである（`DOMAIN_USERS = {KERNEL, KERNEL_TESTS}`、`scripts/check_crate_dependencies.py:64`）。adaptor は Lean で確かめた判定を呼べない。だから展開の上限の判定は kernel が回し、adaptor は「次の塊を返す」だけの口を実装する（§3.7）。
- 1型1ファイル、`mod x; pub use x::X;` の親子の配線だけ、再エクスポートなし、`syn-check` の例外なし、kernel の `no_std` を保つ。kernel の中の `Arc` は `crate::kernel::sync::Arc` を使う。

### 1.2 `fraktor-actor-port`

| 足すもの | 段 | 中身 | 理由 |
|:---|:---|:---|:---|
| `GzipInflater`（trait） | W7 | `fn read(&mut self, out: &mut [u8]) -> Result<usize, InflateError>`。0 を返したら終わり | 原典の `GZIPInputStream.read` の繰り返し（`Decompression.scala:60-77`）を写す。塊ごとに返すので、kernel が上限を超えた時点で読むのを止められる（`serialization/DecompressionSpec.scala:64-72`） |
| `GzipInflaterFactory`（trait） | W7 | `fn open(&self, compressed: &[u8]) -> Box<dyn GzipInflater + '_>` | kernel が adaptor を知らずに展開を始めるための口 |
| `InflateError` | W7 | 壊れた gzip を表す値 | 原典の `IOException` に当たる |

スレッドローカルの口は足さない（§3.2）。非同期の実行の口も足さない（§3.3）。

### 1.3 `fraktor-actor-domain`

`src/serialization.rs` と `src/serialization/` を足す。どの型も `no_std`、`alloc` なし、外の crate なし、`Copy` の値とスカラーだけを受ける。中身と定理は §4 に書く。

| ファイル | 型 | 段 |
|:---|:---|:---|
| `serializer_id_verdict.rs` | `SerializerIdVerdict` | W1 |
| `binding_choice.rs` | `BindingChoice`、`BindingCandidates` | W2 |
| `java_serializer_warning.rs` | `JavaSerializerWarning` | W2 |
| `manifest_handling.rs` | `ManifestHandling`、`SerializerManifestKind` | W4 |
| `nesting_depth.rs` | `NestingDepth`、`NestingDepthExceeded` | W4 |
| `verification_verdict.rs` | `VerificationVerdict` | W5 |
| `marker_verdict.rs` | `MarkerVerdict` | #3709 |
| `max_decompressed_size.rs` | `MaxDecompressedSize` | W7 |
| `decompression_budget.rs` | `DecompressionBudget`、`DecompressionStep` | W7 |

### 1.4 `fraktor-actor-kernel`

`src/kernel/serialization.rs` と `src/kernel/serialization/` を足す。原典の 1 ファイルの中の型も、1型1ファイルに分ける。

| モジュール（ファイル） | 型と公開のシグネチャ（案） | 原典 | 段 |
|:---|:---|:---|:---|
| `serializer_id.rs` | `pub struct SerializerId(i32)`。`pub const fn new(i32) -> Self`、`pub const fn value(self) -> i32`。組み込みの ID を定数で持つ（`NULL = 0`、`JAVA = 1`、`BYTES = 4`、`PRIMITIVE_LONG = 18`、`PRIMITIVE_INT = 19`、`PRIMITIVE_STRING = 20`、`PRIMITIVE_BYTESTRING = 21`、`PRIMITIVE_BOOLEAN = 35`） | `Serializer.scala:62`、`actor/src/main/resources/reference.conf:887-895` | W1 |
| `serializer.rs` | `pub trait Serializer: Send + Sync + 'static`。`fn identifier(&self) -> SerializerId`、`fn class_name(&self) -> &str`、`fn include_manifest(&self) -> bool`、`fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError>`、`fn deserialize_binary(&self, bytes: &[u8], manifest: Option<&SerializableType>, cx: &mut DeserializeContext<'_>) -> Result<Message, SerializationError>`、`fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> { None }`、`fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> { None }`、`fn as_async(&self) -> Option<&dyn AsyncSerializer> { None }` | `Serializer.scala:56-93` | W1 |
| `serializer_with_string_manifest.rs` | `pub trait SerializerWithStringManifest: Serializer`。`fn manifest(&self, message: &Message) -> Cow<'static, str>`、`fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError>`、`fn deserialize_binary_with_manifest(&self, bytes: &[u8], manifest: &str, cx: &mut DeserializeContext<'_>) -> Result<Message, SerializationError>` | `Serializer.scala:140-186` | W1 |
| `byte_buffer_serializer.rs` | `pub trait ByteBufferSerializer`。`fn to_binary_into(&self, message: &Message, buf: &mut ByteBuffer) -> Result<(), SerializationError>`、`fn deserialize_binary_buffer(&self, buf: &mut ByteBuffer, manifest: &str, cx: &mut DeserializeContext<'_>) -> Result<Message, SerializationError>` | `Serializer.scala:223-236` | W1 |
| `serializers.rs` | `pub struct Serializers`。`pub fn manifest_for(serializer: &dyn Serializer, message: &Message, types: &SerializableTypes) -> Result<Cow<'static, str>, SerializationError>` | `Serializer.scala:95-102` | W1 |
| `serializable_type.rs` | `pub struct SerializableType { type_id: Option<TypeId>, name: Arc<str> }`。`type_id` が `None` のものは抽象の型（原典の trait や基底クラス）を表す | `EventClass`（`crates/actor/kernel/src/kernel/event/event_class.rs:36-66`）と同じ形 | W1 |
| `serializable_types.rs` | `pub struct SerializableTypes`。`pub fn register<T: Any>(&mut self, name: &str)`、`pub fn register_abstract(&mut self, name: &str)`、`pub fn register_no_verification<T: NoSerializationVerificationNeeded>(&mut self, name: &str) -> Result<SerializableType, SerializationError>`（W5）、`pub fn declare_subclass(&mut self, child: &str, parent: &str)`、`pub fn by_type_id(&self, TypeId) -> Option<&SerializableType>`、`pub fn by_name(&self, &str) -> Option<&SerializableType>`、`pub fn is_assignable_from(&self, parent: &SerializableType, child: &SerializableType) -> bool` | `Serialization.scala:465`（名前から型）、`:516`（`isAssignableFrom`） | W1（親子は W2） |
| `serializer_details.rs` | `pub struct SerializerDetails`。`pub fn new(alias: &str, serializer: Arc<dyn Serializer>, use_for: Vec<SerializableType>) -> Self` | `SerializationSetup.scala:48-79` | W1 |
| `serialization_setup.rs` | `pub struct SerializationSetup`（`Setup` を実装）。`pub fn new(create: impl Fn(&mut SerializerFactoryContext<'_>) -> Vec<SerializerDetails> + Send + Sync + 'static) -> Self`。`SerializerFactoryContext` は型の表の登録口と、系への `&mut ActorSystem` を貸す。`pub fn with_named_factory(self, factory_name: &str, create: impl Fn(&mut SerializerFactoryContext<'_>) -> Arc<dyn Serializer> + Send + Sync + 'static) -> Self` で、設定の `serializers` が名前で指す作り方を足す（原典の FQCN による生成、`Serialization.scala:376-432` の代わり） | `SerializationSetup.scala:22-45` | W1 |
| `serialization_settings.rs` | `pub struct SerializationSettings`（`Setup` を実装、`Default` は `reference.conf` の値）。`with_serializer(alias, factory_name)`、`with_binding(type_name, alias)`（`"none"` は無効化）、`with_serialize_messages(bool)`、`with_serialize_creators(bool)`、`with_no_verification_prefixes(Vec<String>)`、`with_warn_about_java_serializer_usage(bool)`、`with_warn_on_no_serialization_verification(bool)`、`with_max_nesting_depth(u32)`、`with_max_decompressed_size(MaxDecompressedSize)` | `Serialization.scala:50-61`、`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:428-431`、`actor/src/main/resources/reference.conf:131-140`、`:825-911` | W1（各段で欄を足す） |
| `serialization.rs`・`serialization_value.rs` | `pub struct Serialization`（`Extension` を実装）。`serialize(&self, &Message) -> Result<Vec<u8>, SerializationError>`、`deserialize(&self, &[u8], SerializerId, &str) -> Result<Message, SerializationError>`、`deserialize_buffer(&self, &mut ByteBuffer, SerializerId, &str)`、`find_serializer_for(&self, &Message) -> Result<Arc<dyn Serializer>, SerializationError>`、`serializer_for(&self, &SerializableType)`、`serializer_by_identity(&self, SerializerId) -> Option<Arc<dyn Serializer>>`、`bindings(&self) -> &[(SerializableType, Arc<dyn Serializer>)]` | `Serialization.scala:146-601` | W1・W2・W4 |
| `serialization_extension.rs` | `pub struct SerializationExtension`（`ExtensionId` を実装、`type Ext = Serialization`） | `SerializationExtension.scala:24-29` | W1 |
| `deserialize_context.rs` | `pub struct DeserializeContext<'a>`。`pub fn deserialize_nested(&mut self, bytes: &[u8], id: SerializerId, manifest: &str) -> Result<Message, SerializationError>`、`pub fn current_depth(&self) -> u32` | `NestedDeserialization.scala:39-65` | W1（深さは W4） |
| `serialization_error.rs`・`serialization_error_kind.rs` | `pub struct SerializationError { kind, message }`。種類は `NotSerializable`・`IllegalArgument`・`ClassCast`（原典の `ClassCastException`、W3 で足した）・`NullPointer`（原典の `NullPointerException`、W3 で足した）・`JavaSerializationDisabled`・`BufferOverflow`・`IllegalState`・`Other` | `NotSerializableException`、`DisabledJavaSerializer.scala` 相当（`Serializer.scala:425-432`）、`BufferOverflowException` | W1 |
| `byte_buffer.rs`（`kernel::bytes` の下） | `pub struct ByteBuffer`。`allocate(capacity)`、`with_order(ByteOrder)`、`put_*`・`get_*`、`flip`・`clear`・`rewind`・`position`・`remaining`。既存の `ByteOrder`（`crates/actor/kernel/src/kernel/bytes/byte_iterator/byte_order.rs:25`）を使う | `java.nio.ByteBuffer`（原典の試験は `LITTLE_ENDIAN` にして使う、`serialization/PrimitivesSerializationSpec.scala:36-40`） | W1 |
| `null_serializer.rs` | `NullSerializer`（ID 0）。`serializer_by_identity` の初期値に入れる | `Serializer.scala:316`、`:435-442`、`Serialization.scala:535` | W1 |
| `byte_array_serializer.rs` | `ByteArraySerializer`（ID 4、`Vec<u8>`、`ByteBufferSerializer` も実装） | `Serializer.scala:448-477` | W1 |
| `disabled_java_serializer.rs` | `DisabledJavaSerializer`（ID 1）。送りと受けのどちらでも SECURITY の印つきの警告を出し、`JavaSerializationDisabled` を返す | `Serializer.scala:379-432` | W2 |
| `primitive/long_serializer.rs` ほか 4 つ | `LongSerializer`（18、`i64`）、`IntSerializer`（19、`i32`）、`StringSerializer`（20、`String`）、`ByteStringSerializer`（21、`ByteString`）、`BooleanSerializer`（35、`bool`） | `PrimitiveSerializers.scala:27`、`:69`、`:107`、`:132`、`:166` | W3 |
| `async_serializer.rs`・`async_serializer_with_string_manifest.rs` | `pub trait AsyncSerializer`。`fn to_binary_async(&self, &Message) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SerializationError>> + Send>>`、`fn deserialize_binary_async(&self, Vec<u8>, String) -> Pin<Box<dyn Future<Output = Result<Message, SerializationError>> + Send>>` | `AsyncSerializer.scala:33-96` | W6 |
| `verification/serialization_check_failed.rs` | `SerializationCheckFailed`。文面は原典と同じ（`actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:34-38`） | 同左 | W5 |
| `decompression.rs` | `pub struct Decompression`。`pub fn gunzip(factory: &dyn GzipInflaterFactory, bytes: &[u8], max: MaxDecompressedSize) -> Result<Vec<u8>, SerializationError>` | `Decompression.scala:33-80` | W7 |
| `wire_config.rs` | 判断 J8 の結果による | `WireConfig.scala:51-81` | W8 |

`kernel::actor` に `no_serialization_verification_needed.rs`（`pub trait NoSerializationVerificationNeeded: Any {}`、原典 `actor/src/main/scala/org/apache/pekko/actor/Actor.scala:45`）を W5 で足す。`kernel::bytes::byte_string` には、legacy-1400 のための原典の `SerializationProxy` に当たる書き方と読み方（`ByteString.scala:2150-2162`）を W3b で足す。

### 1.5 `fraktor-actor-adaptor-std`

W7 で `GzipInflaterFactory` の std の実装を足す。実装の方式は外部の crate を増やすかどうかの判断で、オーナーに伺う（§8 の判断 J7）。adaptor は上限を判定しない。上限は kernel の `Decompression` が塊ごとに判定する。

### 1.6 バンドルと試験の置き場

- バンドル `fraktor-actor` は W7 で std の展開の実装を組み込む。ほかの段では変えない。
- 原典の Spec は `crates/actor/bundle/tests/<snake_case>_spec.rs` に移す（例：`serialize_spec.rs`、`primitives_serialization_spec.rs`）。既存の `crates/actor/bundle/tests/logger_spec.rs`・`byte_string_spec.rs` と、legacy-1387 が指す `dungeon_dispatch_spec` に、関連 3 issue のケースを足す。
- kernel の単体試験と MBT は、ほかの kernel の試験と同じく `tools/kernel-source-tests` から流す（kernel の `[lib] test = false`、`crates/actor/kernel/Cargo.toml` の `[lib]` の注記）。
- 原典の試験の `ConfigFactory.parseString(...)` は、`SerializationSettings` と `SerializationSetup` を組む式に置き換える。設定の文字列の値（別名・型の名前）は原典と同じ文字列を使う。

### 1.7 `no_std` にできる範囲

| 範囲 | `no_std` | 理由 |
|:---|:---|:---|
| domain の判定のすべて | できる（`alloc` も要らない） | スカラーと列挙だけを受ける |
| 型の表、割り当ての解決、同期の直列化と逆直列化、組み込みの直列化器、`serialize-messages` の検査、入れ子の深さ | できる（`alloc`） | 外と話さない |
| 非同期の直列化器を同期で呼ぶとき、終わるまで待つこと | `blocking-api` の feature があるときだけ。future を待つ関数は W6 で足す | `no_std` にはスレッドを止めて待つ手段が無い。前例は `docs/pekko-differences/730.yaml`・`1925.yaml`（§3.3） |
| gzip の展開 | adaptor（std） | 判断 J7 による。kernel は口と上限の判定だけを持つ |

---

## 2. 型の割り当て（バインディング）の解き方

### 2.1 原典の規則

| 規則 | 原典 |
|:---|:---|
| 割り当ては「設定の `serialization-bindings`」と「`SerializationSetup` の `useFor`」を合わせて作る。設定の別名が `none` の行は捨てる | `Serialization.scala:462-476`（`none` は `:465`） |
| 割り当ての列は、狭い型が広い型より前に来るように挿入で並べる（新しい型の親である最初の要素の前に挿し、親が無ければ末尾に足す。関係の無い型どうしの順は保証しない） | `Serialization.scala:510-523` |
| 型から直列化器を探すときは、その型に代入できる割り当てを列の順に集める。0 件なら `NotSerializableException("No configured serialization-bindings for class [...]")` | `Serialization.scala:306-321` |
| 候補が「1 件」「すべてが先頭の型の親」「すべてが同じ直列化器」のどれかなら先頭を選ぶ（`unique`） | `Serialization.scala:309-314` |
| そうでなければ Java の直列化器（`JavaSerializer`・`DisabledJavaSerializer`）を候補から外す。外した後に何も残らなければ `NotSerializableException`、残りが `unique` でなければ SECURITY の印つきで「Multiple serializers found」を警告して先頭を選ぶ | `Serialization.scala:322-345` |
| 選んだ結果は型ごとにキャッシュする。最初に入れたものだけが、Java の直列化器の警告と、Pekko の型に Pekko でない直列化器を当てた警告を出す | `Serialization.scala:348-366`、`:484-495` |
| 割り当ての列を作った時点でも、行ごとに「Pekko の型に Pekko でない直列化器を当てた」警告を出す（系の開始のときの警告） | `Serialization.scala:474` |
| 直列化器の識別子が重なり、しかも別の直列化器なら、系の生成を `IllegalArgumentException` で止める | `Serialization.scala:534-547` |
| `allow-java-serialization = off` なら、`SerializationSetup` で渡された Java の直列化器を `DisabledJavaSerializer` に置き換える | `Serialization.scala:434-445`、`:478-482` |

### 2.2 選択肢

| 案 | 中身 | 割り当ての解決を見る 12 件（`serialization/SerializeSpec.scala` の 186、206〜248 の 10 件、292）が写せるか | 判定 |
|:---|:---|:---|:---|
| B1 | `TypeId` から直列化器への平らな表 | 写せない。親を通した解決、狭い型を先にすること、Java の直列化器を後回しにすること、競合の警告が表せず、206〜248 の 10 件が除外の候補になる | 採らない |
| **B2** | **名前つきの型の表と、宣言した親子の関係** | **写せる。原典の型の名前（`SerializationTests$Marker` など）をそのまま登録し、親子を宣言すれば、規則を 1 対 1 で写せる** | **採る** |
| B3 | `linkme` の分散スライスで型と直列化器をリンク時に集める | B2 と同じだけ写せるが、新しい分散スライスと組み込みの linker script の行が増える（`docs/pekko-differences/277.yaml` の ③） | 採らない。外部のマクロへの依存を増やさない方針（#65 の進め方）に反する |
| B4 | `core::any::type_name` の文字列で名前と前置きを照合する | 照合はできるが、`type_name` の出力は版によって変わりうると標準ライブラリが明記している。設定と manifest の文字列が、コンパイラの版で通らなくなる | 採らない |

B2 の前例は fraktor の中にすでにある。`EventStream` は、Pekko の `isAssignableFrom` によるチャネルの分類を、`TypeId` と宣言した親子で写している（`crates/actor/kernel/src/kernel/event/event_class.rs:36-66`、`event_stream.rs:164-167`、`:286-288`）。直列化はこれに安定した名前を足す。名前は設定の文字列、manifest、`no-serialization-verification-needed-class-prefix`、Pekko の型かどうかの判定の 4 か所で使う。

### 2.3 名前つきの型の表（`SerializableTypes`）

- **登録。** `register::<T>(name)` は具象の型を、`register_abstract(name)` は原典の trait や基底クラスに当たる抽象の型を登録する。抽象の型は `dyn Trait` の `TypeId` を持ってもよい（`EventClass::of::<dyn LogEvent>()` と同じ）。1 つの `TypeId` に別名を何個付けてもよい（`"java.lang.Long"` と `"scala.Long"` を `i64` に付けるため）。
- **親子。** `declare_subclass(child, parent)` で宣言する。関係は推移的に閉じる。循環の宣言は登録の時点で拒否する。
- **fraktor が登録する型。** fraktor が提供する型は、原典の対応する型の完全修飾名で登録する。`Vec<u8>` は `"[B"`、`String` は `"java.lang.String"`、`i64` は `"java.lang.Long"` と `"scala.Long"`、`i32` は `"java.lang.Integer"` と `"scala.Int"`、`bool` は `"java.lang.Boolean"` と `"scala.Boolean"`、`ByteString` は `"org.apache.pekko.util.ByteString"` と、原典の 4 つの具象型の名前（`actor/src/main/resources/reference.conf:869-872`）である。kernel が提供するメッセージの型（`PoisonPill`・`Identify`・`LogEvent` の各種など）も、原典の名前で登録する。こうすると `reference.conf` の割り当てと原典の試験の設定の文字列を、書き換えずに使える。`"org.apache.pekko."` で始まるかどうかの判定（`Serialization.scala:36`、`:484-495`、`:587-600`）も、そのまま写せる。
- **`"java.io.Serializable"`。** 抽象の型として登録し、既定では子を持たない。Rust に暗黙の直列化は無いので、既定でこの型に入る値は無い。試験と利用者は `declare_subclass` で子を宣言でき、宣言した型は `java`（ID 1、`DisabledJavaSerializer`）に割り当たる。こうして「Java の直列化に頼る型には、既定で無効にした直列化器が当たり、SECURITY の警告が出る」という原典の守りを写す。
- **利用者の型。** 利用者は自分の型を好きな名前で登録する。推奨は crate のパスに沿った名前である。名前の無い型（登録していない型）は、割り当ても manifest も前置きの免除も受けない。
- **登録の時期。** `SerializationSetup` の生成の関数が `SerializerFactoryContext` を通して登録する。系の開始の後に表は変わらない。

### 2.4 設定（`reference.conf` に当たるもの）

`SerializationSettings` は `Setup` として `ActorSystemSetup` に載せる（`crates/actor/kernel/src/kernel/actor/setup.rs:46`、`actor_system_setup.rs:65`）。`Default` は `reference.conf` の値である。

| 原典の設定 | Rust の欄と既定値 |
|:---|:---|
| `serialize-messages = off`（`reference.conf:131`） | `serialize_messages: false` |
| `serialize-creators = off`（`:136`） | `serialize_creators: false`（判断 J4） |
| `no-serialization-verification-needed-class-prefix = ["org.apache.pekko."]`（`:140`） | `no_verification_prefixes: vec!["org.apache.pekko."]` |
| `allow-java-serialization = off`（`:825`） | 欄を持たない。fraktor に Java の直列化は無いので、常に off と同じ振る舞いになる（判断 J3） |
| `serialization-max-nesting-depth = 32`（`:832`） | `max_nesting_depth: 32` |
| `warn-about-java-serializer-usage = on`（`:838`） | `warn_about_java_serializer_usage: true` |
| `warn-on-no-serialization-verification = on`（`:844`） | `warn_on_no_serialization_verification: true` |
| `serializers { alias = FQCN }`（`:847-855`） | `serializers: Vec<(alias, factory_name)>`。既定は `java`・`bytes`・`primitive-*` の 7 行。`factory_name` は直列化器の「作り方」の名前で、組み込みの 7 つと `SerializationSetup::with_named_factory` で足したものから探す。同じ別名が設定と `SerializerDetails` の両方にあれば、`SerializerDetails` が勝つ（原典 `Serialization.scala:451-456` の `fromConfig ++ serializerDetails`）。見つからなければ系の生成を失敗させる（原典の `ClassNotFoundException`、`serialization/SerializationSetupSpec.scala:123-133`） |
| `serialization-bindings { "型名" = alias }`（`:864-879`） | `bindings: Vec<(type_name, alias)>`。既定は原典の 13 行。`alias == "none"` の行は捨てる。名前が型の表に無い行は、原典どおり系の生成を失敗させる（`Serialization.scala:466` の `getClassFor(...).get`）。原典が例外として黙って捨てる protobuf と scalapb の名前（`:497-507`）は、fraktor の既定の割り当てに無いので写さない |
| `serialization-identifiers`（`:887-895`） | `identifiers: Vec<(key, SerializerId)>`。`with_identifier(key, id)` で差し替える。既定は原典の行（`java` の行は W2）。組み込みの直列化器は原典と同じ鍵（バイト配列はクラスの名前、プリミティブは `primitive-long` など）で読み、直列化器のファクトリは `SerializerFactoryContext::identifier_from_config` で読む（W3 で足した） |
| `max-decompressed-size = unlimited`（`:911`） | `max_decompressed_size: MaxDecompressedSize::Unlimited`（W7） |

既定の行は、その直列化器を作る段で足す。`bytes` は W1、`java` と `"java.io.Serializable"` の行は W2、`primitive-*` と型の行は W3 で足す。

原典で設定から読む `BaseSerializer.identifierFromConfig`（`Serializer.scala:275-296`）は、識別子を設定で差し替えられることに意味がある。W3 で、組み込みの直列化器が同じ鍵で型つきの設定から識別子を読むようにして、この差し替えを写した。差し替えを確かめる原典のケースは 8 Spec に無いので、`serialization_identifiers_test.rs` で確かめる。

### 2.5 優先順位と競合

- **並べ替え。** 割り当ての列は kernel が作る。挿入の位置は「列の中で、新しい型の親である最初の要素の位置」で、無ければ末尾である（`Serialization.scala:516-519`）。親かどうかは `SerializableTypes::is_assignable_from` で答える。
- **選び方。** 候補の集め方と並べ方は kernel が受け持ち、集めた候補から何を選び、警告を出すかは domain の `BindingChoice` が決める（§4）。
- **キャッシュ。** 型ごとの結果を `LockCell` の中の表に入れる。入れるのは「まだ無ければ入れ、入れた側かどうかを返す」操作で、ロックの区間を出てから警告を出す。ロックを持ったまま直列化器やログを呼ばない（`tools/syn-check` の `lock-callback`）。原典は「Multiple serializers found」をキャッシュに入れる前に出す（`Serialization.scala:339-343`）。そのため同じ型を同時に解いた数だけ出ることがありうる。これも原典どおりにし、Quint の仕様で数の上限を不変条件にする（§5 の Q2）。

### 2.6 識別子

- 識別子の重複は、別の直列化器どうしなら系の生成を止める（`Serialization.scala:534-547`）。同じ直列化器を 2 つの別名で登録するのは許す。「同じ」は `Arc::ptr_eq` で見る（原典は `!=`、既定の参照の等しさ）。
- ID 0（`NullSerializer`）は表の初期値に入れる（`Serialization.scala:535`）。
- 0〜40 の予約は検査しない（§0 の 1）。原典の「Values from 0 to 40 are reserved」は、組み込みの定数の rustdoc に書く。
- 原典の 0〜1023 の配列（`Serialization.scala:553-572`）は速さのための仕組みで、振る舞いは変えない。fraktor では同じ形にしなくてよい。

### 2.7 Java の直列化の代わり

- fraktor は Java の直列化（`ObjectOutputStream`・`ObjectInputStream`）を作らない。#65 の「やらないこと」と legacy-1400 のとおりである。
- ID 1・別名 `java` には常に `DisabledJavaSerializer` を置く。原典の `allow-java-serialization = off` の振る舞い（送りも受けも SECURITY の警告と `JavaSerializationException`、`Serializer.scala:391-420`）を写す。受けた側で ID 1 のバイト列を渡されたときに、黙って捨てずに警告して失敗する、という守りが残る。
- `SerializationSetup` で Java の直列化器を足す手段は無い（その型が無い）。原典の「足しても置き換える」（`Serialization.scala:434-445`）は、型が無いので構造で満たされる。
- 原典の `shouldWarnAboutJavaSerializer`（`Serialization.scala:587-600`）は、`JavaSerializer` にも `DisabledJavaSerializer` にも当たる。だから「Java の直列化器を使った警告」のケースは、無効にした直列化器で写せる（§6.3）。

### 2.8 `NoSerializationVerificationNeeded` と前置き

- Rust では、型を消した `Message` から「この型が trait を実装しているか」を後から問えない。そこで `NoSerializationVerificationNeeded` を型の表の抽象の型にし、印を付けたい型は `declare_subclass(name, "org.apache.pekko.actor.NoSerializationVerificationNeeded")` で宣言する。trait `NoSerializationVerificationNeeded` も置き、`SerializableTypes::register_no_verification::<T: NoSerializationVerificationNeeded>(name)` で、印の付いた型だけがこの宣言を受けられるようにする。
- kernel が提供し、原典が印を付けている型（`LogEvent` の各種、`InitializeLogger`、タイマーの内部のメッセージ、FSM の `Event` など。`actor/src/main/scala/org/apache/pekko/event/Logging.scala:736`、`:978`、`actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:36-39`、`actor/src/main/scala/org/apache/pekko/actor/FSM.scala:136`、`:342`、`:349`）は、kernel が `Serialization` の生成のときに宣言する。
- 前置きの免除（`no-serialization-verification-needed-class-prefix`）は、登録した名前と Rust のパスの前置きで見る。既定の値は `org.apache.pekko.` と `fraktor_` である。fraktor の型は原典の名前を登録していないことが多く、`fraktor_` が原典の `org.apache.pekko.` に当たる（W5、#67）。前置きに当たらず、印も無い型は、名前が無くても検査する。
- 漏れの危険：kernel のメッセージの型を登録し忘れると、`serialize-messages = on` で原典は免除する型が検査で落ちる。W5 で「`serialize-messages = on` と既定の前置きの系で、watch・identify・`PoisonPill`・ask・タイマー・ログの流れを回し、`SerializationCheckFailed` が 1 件も出ない」試験を足して見張る。

### 2.9 manifest の解き方

- `SerializerWithStringManifest` には manifest の文字列をそのまま渡す（`Serialization.scala:213`）。
- 普通の直列化器で、manifest が空か `include_manifest() == false` なら、型の表を引かずに `None` を渡す（`Serialization.scala:214-221`）。
- それ以外は、manifest の文字列を型の表の名前として引く。無ければ `NotSerializable("Cannot find manifest class [<manifest>] for serializer with id [<id>].")`（`Serialization.scala:232-235`）。原典のキャッシュ（`:154`、`:206-209`）は、型の表が起動後に変わらないので要らない。
- 送る側の manifest（`Serializers.manifestFor`、`Serializer.scala:98-101`）は、`SerializerWithStringManifest`（`as_string_manifest()` が `Some`）なら型の表を引かずに `manifest(message)` の結果をそのまま返す。それ以外の直列化器では、`include_manifest()` が真なら型の表に登録した名前を返し（未登録型なら `NotSerializable` を返す）、偽なら空文字列を返す。

---

## 3. そのほかの中心の設計

### 3.1 直列化器の trait の形

原典の `Serializer` と `SerializerWithStringManifest` はクラスの継承で、`ByteBufferSerializer` と `AsyncSerializer` は混ぜ込む trait である。Rust では、直列化器を `Arc<dyn Serializer>` で持ち、能力は `as_string_manifest`・`as_byte_buffer`・`as_async` の問い合わせで返す（`Message` の中の値の振る舞いを問い合わせる既存の形、`crates/actor/kernel/src/kernel/message.rs:55-59` と同じ考え方）。`SerializerWithStringManifest` を実装した型の `include_manifest()` は常に真を返す（原典 `Serializer.scala:148`）。この決まりは、manifest の扱いの判定が `SerializerManifestKind` を見る形にして型で守る（§4）。

`class_name()` は原典の `getClass.getName` に当たる。警告の文面（`Serialization.scala:342`、`:364`、`:489-492`）と、`ByteArraySerializer` の失敗の文面（`Serializer.scala:452-454`、`serialization/SerializeSpec.scala:268-270`）に使う。組み込みの直列化器は原典の完全修飾名を返す。

### 3.2 入れ子の深さと送り手の情報を引数で運ぶ

原典は 2 つのスレッドローカルを持つ。入れ子の深さ（`NestedDeserialization.scala:43-60`）と、送り手の情報（`Serialization.scala:48`、`:113-140`、`:167-175`）である。

| 案 | 中身 | 判定 |
|:---|:---|:---|
| C1 | port にスレッドローカルに当たる口を置き、std はスレッドローカル、`no_std` は単一コアの静的変数で実装する | 採らない。`no_std` の静的変数は割り込みと複数の系で壊れる。パニックで減算が抜けると、深さが戻らない（Rust 固有の異常の 2 つ目、未実行の `Drop`） |
| **C2** | **`deserialize_binary` に `&mut DeserializeContext` を渡し、入れ子の逆直列化は `cx.deserialize_nested` を通す** | **採る。深さは値として呼び出しの中にだけあり、戻れば元に戻る。パニックで抜けても文脈ごと捨てられるので、次の呼び出しに漏れない。`no_std` でもそのまま動く** |

- 深さの規則は原典と同じ結果にする。入る前に「今の深さ + 1 > 上限」なら深さを進めず `NotSerializable("Message exceeds the maximum deserialization nesting depth of [<max>]. Configure with 'pekko.actor.serialization-max-nesting-depth'.")` を返す。上限以下なら深さを 1 進めて本体を実行し、本体が成功しても失敗しても抜けるときに 1 引いて元に戻す（原典 `NestedDeserialization.scala:51-61` は可変カウンタを先に 1 足してから `finally` で戻すが、結果の深さと上限 32 で 33 段目が落ちる挙動は一致する）。
- 深さを足す場所は原典と同じにする。原典が `atNextLevel` を通すのはバイト列の逆直列化（`Serialization.scala:204-243`）だけで、`ByteBufferSerializer` に直接渡す経路（`deserializeByteBuffer`、`:249-276`）は深さを足さない。fraktor も `deserialize_buffer` は深さを足さずに `deserialize_binary_buffer` を呼ぶ。ただし `deserialize_binary_buffer` にも文脈を渡し、その中からの入れ子は外側の深さから数える。原典でも、その中からの入れ子はスレッドの深さから数えるので、振る舞いは同じになる。
- 非同期の `deserialize_binary_async` には文脈を渡さない。原典の `fromBinaryAsync` も深さを足さず、future の本体は別のスレッドで動きうるので、そこでの深さは 0 から始まる。fraktor も同じく 0 から数える。
- 原典との違い：原典の深さはスレッドごとで、直列化器が `SerializationExtension` を自分で引いて入れ子を解いても数える。C2 では、文脈を通さずに `Serialization::deserialize` を呼び直すと、深さ 0 から数え直す。これは直列化器の trait の引数が増えることと合わせて、移す段（W4）で `docs/pekko-differences/` に足す候補にする（オーナーの承認が要る。判断 J2）。
- 送り手の情報（`Information`）は、`ActorRef` の直列化器（remote の範囲）だけが使う。actor の範囲の 8 Spec と 3 issue は使わない。だから今は `DeserializeContext` に欄を予約するだけにし、`serializedActorPath`（`Serialization.scala:69-97`）と合わせて remote を移すときに足す。

### 3.3 非同期の直列化器を同期で呼ぶとき

原典の `AsyncSerializerWithStringManifest` の `toBinary`・`fromBinary` は、警告を 1 回出してから `Await.result(..., Duration.Inf)` で待つ（`AsyncSerializer.scala:57-70`）。

- `blocking-api` の feature があるときは、future が終わるまで待つ。原典と同じである。kernel には今、任意の future を待つ汎用の仕組みが無い（`block_on` に当たるものは `grep` で 0 件。`blocking-api` が今まとめているのは `TerminationFuture::await_result` などの決まった待ちだけ、`crates/actor/kernel/src/kernel/actor/actor_system/termination/termination_future.rs:155`）。だから W6 で、`blocking-api` の下に future を待つ関数を足す。待ち方は既存の待ちと同じく port の待ちの口に任せる。
- `blocking-api` が無いときは、何もしない waker で 1 回だけ poll し、終わっていればその値を返す。終わっていなければ `IllegalState` の失敗を返す。これは原典との違いで、`docs/pekko-differences/730.yaml`（`no_std` にブロックする待ちが無い）と同じ型の違いである。移す段（W6）で記録の候補にする（判断 J2）。
- 原典の `AsyncSerializerWithStringManifestCS`（`AsyncSerializer.scala:77-96`）は Java の `CompletionStage` の API で、Rust では future の型が 1 つなので別の型を作らない（§6.4 の候補）。

### 3.4 `serialize-messages`：送るときの検査

原典の検査は `ActorCell.sendMessage` の中にある（`actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179`）。

1. `DeadLetter` に包まれていれば中身を取り出す（`:183-187`）。
2. `NoSerializationVerificationNeeded` なら、そのまま送る（`:190`）。
3. 型の名前が免除の前置きで始まれば、そのまま送る（`:192-193`）。
4. 直列化器が `DisabledJavaSerializer` で、Java の直列化器の警告を出さない型なら、検査を飛ばす（`:211-212`）。
5. そうでなければ直列化して逆直列化し、戻した値を送る（`:213-221`）。途中で失敗したら `SerializationCheckFailedException` を投げ、`handleException` が Error のログにする（`:194-200`、`:179`）。

fraktor での置き場：

- 原典の `ActorCell` に当たるのは、メールボックスに送る経路である。`ActorRef::send_message` の `Endpoint::Mailbox` の枝（`crates/actor/kernel/src/kernel/actor/actor_ref/actor_ref_impl.rs:510-517`）が対象で、`Boundary`・`DeadLetters` の枝は対象外である（原典でも `ActorCell` の外の参照は検査しない）。
- router の頭（`Endpoint::Routed`）は、原典の `RoutedActorCell.sendMessage`（`actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150`）に合わせる。管理のメッセージだけを頭で検査し、それ以外は検査せずに routee へ回す。回したメッセージは、routee のメールボックスへ送るときにそこで検査される。だから 1 通のメッセージを 2 回検査しない。
- 検査の口は、メールボックスを作るときに入れる。メールボックスはすでに、作るときに入れた「断られたときの経路」を持っている（`crates/actor/kernel/src/kernel/dispatch/mailbox.rs:152`、`:184`、`:286-288`）。同じ形で `Option<Arc<SendVerifier>>` を持たせ、`serialize_messages` が偽なら `None` にする。偽のときに足す仕事は、枝 1 つの `None` の判定だけである。
- 検査はメールボックスのロックの外で、`Mailbox::send`（`mailbox.rs:305`）の前に行う。直列化器は利用者のコードなので、ロックを持ったまま呼ばない（`lock-callback`）。
- 失敗したら、メッセージを積まず、`SerializationCheckFailed` を Error のログとしてイベントストリームに出す。
- 判定の 2〜4 は domain の `VerificationVerdict` が決める（§4）。`of_message` が 2 と 3 を、直列化器を引いた後の `of_serializer` が 4 を決める。名前の無い fraktor の型は、原典の `org.apache.pekko.` の型と同じに 4 で飛ばす（W5、#67）。
- **Ticket 3165 の再入。** 検査の中の直列化がログを出すと（「Using serializer」の debug、`Serialization.scala:364`）、そのログのイベントがロガーの actor に送られ、また検査に入る。原典は `LogEvent` が `NoSerializationVerificationNeeded` であることで止める（`actor/src/main/scala/org/apache/pekko/event/Logging.scala:736`）。fraktor も §2.8 の宣言で同じ止め方をする。止まることは Quint の Q4 と、`LoggerSpec` の移植（#65）で確かめる。

### 3.5 `serialize-creators`

原典は `Props` の引数（`props.args`）を 1 つずつ直列化して確かめる（`actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:286-306`）。fraktor の `Props` は引数を持たず、引数をとらえた生成の関数を持つ（`crates/actor/kernel/src/kernel/actor/props.rs:41-59`）。確かめる値が無い。

| 案 | 中身 | 判定 |
|:---|:---|:---|
| P1 | `Props` に検査のための引数の列を足す | 原典に無い API を足すことになる。拡張の扱いでオーナーの承認が要る |
| **P2** | **設定の欄だけを持ち、検査はしない。原典の `Props(classOf[...], args)` に当たる形が Rust に無いことを、環境の違いとして記録する候補にする** | **推す。`serialization/SerializeSpec.scala:341`・`:354` の 2 件は §6.4 の候補** |

W5 (#67) follows option P2: it adds only the setting `SerializationSettings::with_serialize_creators`, and nothing checks creators. The ledger records the two cases `SerializeSpec.scala:341` and `:354` as excluded, with the approval of the owner (2026-12-29).

### 3.6 拡張の生成と、直列化器の生成の中からの再入

- 原典の `SerializationExtension` はライブラリ拡張で、系の開始のときに作られる（`actor/src/main/resources/reference.conf:78`）。fraktor では、既存の `library_extension!` の列（`crates/actor/kernel/src/kernel/actor/extension/library_extension.rs:42`、`:215`）に kernel が 1 行足し、`EXPECTED_FROM_FRAKTOR`（`:56`）を 2 にする案を推す。新しい分散スライスは作らない。代わりの案は、系の開始の手順の中で直接作ることである（判断 J5）。
- 直列化器の生成の関数が `SerializationExtension` を引くと、今の拡張の表は「作っている途中」の失敗を返す（`crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs:79-102`、`crates/actor/kernel/src/kernel/actor/extension/extension_error.rs:45-57`）。`Serialization` の生成はこの失敗を受けたら、原典の文面「A serializer must not access the SerializationExtension from its constructor. Use lazy init.」（`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1213-1217`）を持つ `IllegalState` の失敗で系の生成を止める。原典は `creation-timeout` の間待ってから失敗し、fraktor はすぐ失敗する。この違いは `extension_error.rs:45-57` に書いてある既存の違いと同じものである。

### 3.7 展開（`Decompression`）

- 上限の設定の読み方（`Decompression.scala:42-58`）：`unlimited` と負の数は上限なし、それ以外はバイト数。fraktor では `MaxDecompressedSize` の値で受ける（domain、§4）。原典の `16 KiB` のような単位つきの文字列は、型つきの設定では `MaxDecompressedSize::bytes(16 * 1024)` になる。
- 展開の繰り返し（`Decompression.scala:60-77`）：kernel の `Decompression::gunzip` が port の `GzipInflater::read` を 4 KiB ずつ呼び、読むたびに domain の `DecompressionBudget::step` で「足した合計が上限を超えたか」を判定する。超えたら読むのをやめ、`NotSerializable("Compressed message expands to more than the maximum decompressed size of [<max>] bytes. Configure with 'pekko.serialization.max-decompressed-size'.")` を返す。上限ちょうどは通す（`total > max` で落とす）。
- gzip の展開の実装（判断 J7）：

| 案 | 中身 | 外部の crate |
|:---|:---|:---|
| G1 | adaptor-std で `flate2` を使う | 1 つ増える |
| G2 | adaptor-std で `miniz_oxide`（`no_std` で書かれた純 Rust の実装）を使う | 1 つ増える |
| G3 | adaptor-std に RFC 1951・1952 の展開を自前で書く | 増えない。数百行と、その試験の手間 |

  原典の試験は圧縮も使う（`serialization/DecompressionSpec.scala:30-36`、64 MiB のゼロを圧縮した爆弾 `:64-72`）。どの案でも、試験の側に gzip の圧縮が要る。G3 なら試験は固定ハフマンの圧縮を自前で書くか、dev の依存に限って圧縮の crate を使う。設計者案は G3 だが、外部の crate の扱いはオーナーが決める。

### 3.8 `WireConfig`

原典の `WireConfig.parseString` は、HOCON を読み、どの形の `include`（ファイル・URL・クラスパス・`required(...)`）も空のオブジェクトに解く（`WireConfig.scala:61-81`）。fraktor に HOCON の読み手が無いので、写すには読み手が先に要る（判断 J8）。

| 案 | 中身 | 写せるケース（7 件） |
|:---|:---|:---|
| H1 | kernel に HOCON の一部（`=`・`:`、入れ子のオブジェクト、配列、文字列・数、`include` の構文）を読む `no_std` の読み手を足し、`include` は構文として読んで空に解く | 5 件を写し、1 件を代替（`:50` は入力を `ConfigRenderOptions.concise` で作るが、読み手だけの移植には書き手が無いので、書き手が出す文字列をそのまま渡す）。「default の読み手との違い」（`:79-86`）は、比べる default の読み手が無いので候補 |
| **H2** | **HOCON の読み手を入れるかどうかを別の issue で決め、それまで `WireConfigSpec` を待ちにする** | **0 件（待ち）。呼び手が cluster と remote だけ（§0 の 4）なので、actor の範囲で困る経路は無い** |
| H3 | 読み手を持たない fraktor では、ワイヤからファイルを読む経路が構造上無いことを理由に、7 件を `not_built` の候補にする | 0 件（候補） |

設計者案は H2 である。HOCON の読み手は、cluster と remote を移すときに設定の受け渡しの形と一緒に決めるのがよい。

### 3.9 ロックと呼び出し

- `Serialization` の可変の状態は、割り当てのキャッシュ 1 つである。`LockCell::with` の閉区間で入れ、区間の外で警告を出す。
- 直列化器・ログ・`SendVerifier` は、どのロックも持たずに呼ぶ。
- 循環参照を作らない。`SendVerifier` は `Serialization` を `Weak` で持つ（メールボックスと系の拡張の表の間で輪にならないように）。この点は W5 で `Weak::upgrade().is_none()` の漏れの試験を足す（CLAUDE.md の Arc の行）。

---

## 4. ドメインモデルと Lean 4 の対象

### 4.1 形の決まり

- `fraktor-actor-domain` は今 `alloc` を使っていない。抽出に通っている関数は、スカラーと列挙と `Copy` の構造体だけを受ける（例：`DispatcherLookupVerdict::resolve_inherited_ref`、`crates/actor/domain/src/dispatch/dispatcher_lookup_verdict.rs`）。スライスを受ける関数の抽出の実績は、この crate にはまだ無い（`grep -rn '&\[' crates/actor/domain/src` で試験の外は 0 件）。だから直列化の判定も、列を受けずにスカラーで受ける形にする。列の処理（並べ替え、候補の集め方）は kernel に残し、Quint と MBT で見る。
- crate 全体が 1 本で抽出される（`tools/lean/targets/RestartHistory.json`、`start_from: null`、生成物は `tools/lean/product/RestartHistory/Types.lean`・`Funs.lean`）。domain を触る PR は、生成物をすべて作り直す。だから domain を触る段は並べられない（§7）。新しい証明は `DispatcherResolution`（`tools/lean/targets/DispatcherResolution.json`、`depends_on: ["RestartHistory"]`）と同じく、生成物に依存する別のターゲット `SerializationVerdicts` として置く。
- Lean の定理の文は、Quint Verify が通った `.qnt` の不変条件と action から翻訳する（`docs/guides/lean-aeneas.md` §2）。だから各判定の段では、`.qnt` を先に書き、Verify を通してから定理を書く。

### 4.2 判定と定理

| 型（段） | 受けるもの | 返すもの | 定理（翻訳元の `.qnt`） | 原典 |
|:---|:---|:---|:---|:---|
| `SerializerIdVerdict`（W1） | 同じ識別子の既存の直列化器があるか、それが同じ値か | `Insert`・`AlreadySame`・`Conflict` | 既存が無ければ `Insert`。既存が別の値なら必ず `Conflict`。`Conflict` の後に表は変わらない（Q1） | `Serialization.scala:534-547` |
| `BindingChoice`（W2） | 候補の数、候補がすべて先頭の型の親か、すべて同じ直列化器か、Java でない候補の数、Java でない候補が `unique` か、先頭の Java でない候補の位置 | `NoBinding`・`Choose(index)`・`ChooseWithWarning(index)`・`OnlyJava` | 候補 0 なら `NoBinding`。`unique` なら先頭（先頭が Java でも）を警告なしで選ぶ。`unique` でなく Java でない候補があれば Java の直列化器を選ばない。警告は「`unique` でなく、Java を外しても `unique` でない」ときだけ（Q2） | `Serialization.scala:309-345` |
| `JavaSerializerWarning`（W2） | 警告の設定、直列化器が Java のものか、名前が `org.apache.pekko.` か `java.lang.` で始まるか、`warn-on-no-serialization-verification`、型が印を持つか | `bool` | 真になる条件が原典の 5 つの連言と等しい（Q2） | `Serialization.scala:587-600` |
| `ManifestHandling`（W4） | 直列化器の種類（文字列の manifest か、`include_manifest` の真偽）、manifest が空か | `PassString`・`NoHint`・`ResolveType` | `include_manifest` が偽なら決して `ResolveType` にならない（`serialization/WireManifestClassLoadingSpec.scala:66-71` の目的）。文字列の manifest の直列化器には必ず `PassString`（Q3） | `Serialization.scala:213-236` |
| `NestingDepth`（W4） | 今の深さ、上限 | `enter` は `Ok(次の深さ)` か `Err(NestingDepthExceeded)`（失敗時は深さを進めない）。`exit` は 1 引いた値 | `enter` が失敗するのは「深さ+1 > 上限」のときだけで、失敗時は元の深さが保たれる。成功した `enter` と `exit` の組は深さを元に戻す。上限 32 の既定で 33 段目だけが落ちる（Q3） | `NestedDeserialization.scala:51-61` |
| `VerificationVerdict`（W5） | 印を持つか、免除の前置きに当たるか、直列化器が `DisabledJavaSerializer` か、Java の警告を出す型か | `Deliver`（検査しない）・`Verify`・`SkipLocal`（`DisabledJavaSerializer` で警告なしの型） | 印か前置きがあれば必ず `Deliver`。`Verify` になるのは印も前置きも無いときだけ（Q4） | `actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:181-222` |
| `MarkerVerdict` (#3709) | Whether the name is the one of the marker, whether it belongs to the type, whether the marker is abstract, and whether the marker inherits from the type | `Register`, `MarkerName`, `TakenName`, `ConcreteMarker`, or `Cycle` | `Register` exactly when a registry can keep every name and no cycle closes; otherwise the first conflict in the order of the variants. No `.qnt`: the rules are those of a table of names | None. Pekko tests the marker with a type pattern (`Dispatch.scala:190`) |
| `MaxDecompressedSize`（W7） | 設定の値（`Unlimited` か符号つきの数） | 上限なしか、0 以上のバイト数 | 負の数は上限なしと同じ。0 以上はその値（Q5） | `Decompression.scala:42-58` |
| `DecompressionBudget`（W7） | 今の合計、今回読んだ数、上限 | `Continue(新しい合計)`・`Exceeded` | 上限ちょうどは通る。上限+1 で落ちる。上限なしは落ちない。合計は減らない。`Exceeded` の後に読み続けない（Q5） | `Decompression.scala:60-77` |

定理は `sorry` を 0 にする。`omega` を使わない、`agrind`・`scalar_tac` を使う、などの書き方は `docs/guides/lean-aeneas.md` §4 に従う。Lean は `tools/lean/scripts/build.sh` を通し、`heavy-queue run --kind lean` の札の中で流す。

### 4.3 Lean にかけないもの

| もの | 理由 | 受け持つもの |
|:---|:---|:---|
| 割り当ての列の並べ替え（`Serialization.scala:510-523`） | 列を受ける。今の抽出の実績はスカラーだけ | Q2 の不変条件（「狭い型が常に親より先」「親が列に無ければ末尾に足される」）と MBT、kernel の単体試験。W2 で、スライスを受ける関数の抽出を試作し、通れば Lean に足す |
| 割り当てのキャッシュと警告の回数 | ロックの中の状態 | Q2 |
| 拡張の生成と再入 | 系の寿命 | Q1 |
| 送るときの検査の流れとログの再入 | actor の寿命と並行 | Q4 |
| 非同期の直列化器の待ち | 並行 | Q6 |
| 各直列化器の書き方（プリミティブの書式） | 値の変換。状態が無い | 原典の Spec の移植（92 件）と単体試験 |
| 識別子 0〜40 の予約の検査 | 原典に無い（§0 の 1）。作らないので証明する判定も無い | 判断 J6 で足すと決まったら、`SerializerIdVerdict` に予約の範囲の入力を足し、Q1 と定理を広げる |
| `WireConfig` の include の規則（どの形の include も空に解く） | 読み手が無い（§3.8）。読み手の構文の解析は kernel の手続きで、判定として切り出す形が決まっていない | 判断 J8 で H1 を選んだら、include の構文を「空に解く」と決める判定を domain に置けるかを W8 で調べ、置けるなら `.qnt` と定理を足す |

---

## 5. Quint と MBT

### 5.1 仕様の割り当て

`.qnt` は `crates/actor/bundle/specs/` に置き、原典 Pekko v2.0.0 のコードと試験だけを読んで書く（`docs/guides/testing-and-verification.md` §3 の執筆原則）。Rust 固有の経路を足すときは、そのことを `.qnt` のコメントと PR 本文に書く。

| 仕様（段） | 状態 | action | 不変条件の候補 | Rust 固有の異常遷移 3 観点 |
|:---|:---|:---|:---|:---|
| Q1 `serialization_extension_creation.qnt`（W1） | 拡張の表（無い・作っている途中・できた・失敗）、識別子の表 | `startCreation`、`registerSerializer(id, value)`、`factoryAccessesExtension`、`finishCreation`、`failCreation` | 識別子の表に同じ ID の別の値が 2 つ入らない。生成の中から引いたら必ず失敗で終わる。失敗は保たれ、後の問い合わせに同じ失敗を返す | ①作っている途中の問い合わせ ②生成の関数がパニックして「作っている途中」が残ること（`actor_system_extensions.rs:88-89` の注記） ③生成の中からの再入 |
| Q2 `serialization_bindings.qnt`（W2） | 割り当ての列、型の親子、キャッシュ、警告の数 | `addBinding(type, serializer)`、`resolveStart(thread, type)`、`resolveCommit(thread, type)` | 選んだ直列化器は代入できる割り当てのもの。もっとも狭い型のものが先に来る。候補が `unique` でなく Java でない候補があれば Java を選ばない。キャッシュの値は最初に入れたもので変わらない。Java の警告は型ごとに 1 回まで。「Multiple serializers found」は同時に解いた数を超えない | ①解いている途中（`resolveStart` と `resolveCommit` の間）に別のスレッドが入る ②該当なし（積んだ仕事が無い） ③該当なし（解く中で利用者のコードを呼ばない） |
| Q3 `deserialization_context.qnt`（W4） | 深さ、呼び出しの積み重ね、型の表を引いた回数 | `resolveManifest(kind, manifest)`、`enterNested`、`exitNested`、`failNested`、`panicNested` | `include_manifest` が偽の直列化器では型の表を引かない（引いた回数が増えない）。深さは上限を超えて本体に入らない。呼び出しが全部戻れば深さは 0。パニックの後の次の呼び出しは 0 から始まる（文脈を引数で運ぶ設計の性質。原典に無い Rust 固有の経路と明記する） | ①入れ子の途中 ②パニックで減算が走らないこと（C2 で構造上起きないことを確かめる） ③直列化器の中からの入れ子の呼び出し |
| Q4 `serialize_messages_verification.qnt`（W5） | 送る列、ロガーの受け箱、ログの列、検査の積み重ね | `send(msg)`、`verify`、`logFromSerializer`、`deliverToLogger`、`failVerification` | 失敗した送りは積まれず、Error がちょうど 1 件出る。ログのイベントの配達は検査に入らない（Ticket 3165）。検査の積み重ねの深さは有限 | ①検査の途中で同じ actor に送る ②検査に失敗したメッセージを捨てる（積まない） ③直列化器がログを出してロガーへの送りから検査に戻る |
| Q5 `decompression_limit.qnt`（W7） | 合計、残りの入力、上限 | `readChunk(n)`、`finish`、`exceed` | 上限を超えたら読むのをやめる。読んだ量は上限＋塊 1 つを超えない（爆弾の守り）。上限ちょうどは成功 | ①読みの途中 ②展開の口を途中で捨てる ③該当なし |
| Q6 `async_serializer_sync_call.qnt`（W6） | future の状態、警告の数、待ちの手段の有無 | `callSync`、`pollOnce`、`complete`、`block` | 同期の呼び出し 1 回で警告は 1 回。`blocking-api` があり future が完了する場合は必ず値か失敗で終わる（原典の `Await.result(..., Duration.Inf)` と同じく、完了しない future に対する待機期限は設けない）。`blocking-api` が無ければ終わっていない future に失敗を返し、値をでっち上げない（原典に無い Rust 固有の経路と明記する） | ①poll と完了の間 ②終わっていない future を捨てる ③該当なし |

### 5.2 MBT の再生

- 1 本の `.qnt` に 1 本の再生の試験（`*_mbt_test.rs`）を対応させる（`docs/guides/testing-and-verification.md` §3 の 1 対 1）。再生は製品の公開の API と実際の配線を通す（同 §4.1 の③）。Q1 は `ActorSystem` の生成、Q2 は `SerializationExtension` の `serializer_for`、Q4 は `ActorRef::tell` とイベントストリーム、Q5 は `Decompression::gunzip` と std の展開の実装を通す。
- 登録は 1 件 1 ファイル：`ledger/mbt-targets/<ID>.json`、`mbt-replays/<再生 ID>.json`、`quint-verify/<.qnt 名>.json`。
- 各 `.qnt` は、Quint の合格条件の 4 点（壊した版で不変条件が `[violation]` を返す、どの action も 1 回以上起きる、状態・action と製品の関数の対応表、検査の規模）を、その段の PR 本文か設計文書に書く。
- 負の対照は、壊した版ごとに最初に食い違う action とその差を名指す。例：Q2 で「Java の直列化器を外さずに先頭を選ぶ」版は、`BothTestSerializableAndJavaSerializable` を解いた `resolveCommit` で、選んだ直列化器が `DisabledJavaSerializer` になって食い違う。

---

## 6. ケースの棚卸し

### 6.1 数

区分の意味：**写す**は原典のとおりに移す。**代替**は目的を保ち、Rust で観測できる形に置き換えて移す（何を置き換えたかを §6.3 に書く）。**候補**はオーナーの承認が要る除外か `not_built` の提案（§6.4）。

| Spec・issue | 書かれた `in` | 展開した数 | 写す | 代替 | 候補 | 段 |
|:---|---:|---:|---:|---:|---:|:---|
| `serialization/AsyncSerializeSpec.scala` | 3 | 3 | 1 | 1 | 1 | W6 |
| `serialization/DecompressionSpec.scala` | 9 | 9 | 7 | 2 | 0 | W7 |
| `serialization/DisabledJavaSerializerWarningSpec.scala` | 3 | 3 | 1 | 2 | 0 | W2・W5 |
| `serialization/PrimitivesSerializationSpec.scala` | 23 | 92 | 92 | 0 | 0 | W3 |
| `serialization/SerializationSetupSpec.scala` | 6 | 6 | 2 | 2 | 2 | W1・W2 |
| `serialization/SerializeSpec.scala`（7 クラス） | 46 | 46 | 24 | 11 | 11 | W1・W2・W3・W5 |
| `serialization/WireConfigSpec.scala` | 7 | 7 | 0 | 0 | 0 | W8（判断 J8 まで待ち。H1 の案なら 5 件を写し、1 件を代替、1 件が候補） |
| `serialization/WireManifestClassLoadingSpec.scala` | 3 | 3 | 3 | 0 | 0 | W4 |
| #65 `event/LoggerSpec.scala` Ticket 3165 | 1 | 1 | 1 | 0 | 0 | W5 |
| legacy-1387 `actor/dungeon/DispatchSpec.scala` | 1 | 1 | 1 | 0 | 0 | W5 |
| legacy-1400 `util/ByteStringSpec.scala` の「serialize correctly」 | 7 | 7 | 0 | 7 | 0 | W3b |
| 計 | 109 | 178 | 132 | 25 | 14 | |

`WireConfigSpec` の 7 件は、判断 J8 が出るまで写すとも候補とも決めない。上の表の計は、この 7 件を除いた 171 件を 3 つの区分に分けたものである（132＋25＋14）。

### 6.2 ケースごとの割り当て

**`SerializeSpec.scala` の `SerializeSpec`（18 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 186 | have correct bindings | 代替（`Address` に当たる型を `java.io.Serializable` の子に宣言し、`DisabledJavaSerializer` を期待する。原典もこのクラスでは `DisabledJavaSerializer`） | W2 |
| 193 | not serialize ActorCell | 代替（actor の値は型の表に無いので `serializer_for` が `NotSerializable` を返すことを見る） | W1 |
| 206 | resolve serializer by direct interface | 写す（親子の宣言） | W2 |
| 210 | resolve serializer by interface implemented by super class | 写す | W2 |
| 214 | resolve serializer by indirect interface | 写す | W2 |
| 218 | resolve serializer by indirect interface implemented by super class | 写す | W2 |
| 222 | resolve serializer for message with binding | 写す | W2 |
| 226 | resolve serializer for message extending class with binding | 写す | W2 |
| 230 | give JavaSerializer lower priority for message with several bindings | 写す（Java の直列化器は `DisabledJavaSerializer`） | W2 |
| 234 | give warning for message with several bindings | 写す | W2 |
| 241 | resolve serializer in the order of the bindings | 写す | W2 |
| 248 | resolve serializer in the order of most specific binding first | 写す | W2 |
| 254 | throw java.io.NotSerializableException when no binding | 写す | W1 |
| 260 | use ByteArraySerializer for byte arrays | 代替（`null` の配列を除く。同じ実体かは値の等しさで見る） | W1 |
| 273 | support ByteBuffer serialization for byte arrays | 写す（`ByteBuffer` を `LittleEndian` で使う） | W1 |
| 292 | log warning if non-Pekko serializer is configured for Pekko message | 写す（名前の前置きで判定） | W2 |
| 298 | detect duplicate serializer ids | 写す | W1 |
| 321 | look for various constructors | 候補 | — |

**`VerifySerializabilitySpec`（5 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 336 | verify config | 写す | W5 |
| 341 | verify creators | 候補（判断 J4） | — |
| 354 | not verify pekko creators | 候補（判断 J4） | — |
| 364 | verify messages | 写す | W5 |
| 376 | not verify akka messages | 代替（`ActorSystem` の代わりに、`org.apache.pekko.` の名前で登録した、直列化できない fraktor の型を送る） | W5 |

**`ReferenceSerializationSpec`（5 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 397 | declare Serializable classes to be use DisabledJavaSerializer | 代替（`java.io.Serializable` の子に宣言した型で見る） | W2 |
| 401 | declare Array[Byte] to use ByteArraySerializer | 写す | W1 |
| 405 | declare Long, Int, String, ByteString to use primitive serializers | 写す（ByteString の 4 つの名前は同じ Rust の型の別名） | W3 |
| 416 | not support serialization for other classes | 写す | W1 |
| 420 | not allow serialize function | 候補（閉包の型は名前が付かず登録できない。原典は `DisabledJavaSerializer` を選び、fraktor は割り当て無しで失敗するので、観測が違う） | — |

**`AllowJavaSerializationSpec`（13 件、`allow-java-serialization = on`）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 444 | declare Serializable classes to be use JavaSerializer | 候補 | — |
| 448 | declare Array[Byte] to use ByteArraySerializer | 写す（Java の設定に関わらない） | W1 |
| 452 | declare Long, Int, String, ByteString to use primitive serializers | 写す | W3 |
| 462 | not support serialization for other classes | 写す | W1 |
| 466 | serialize function with JavaSerializer | 候補 | — |
| 475 | log a warning when serializing classes outside of java.lang package | 代替（警告は `DisabledJavaSerializer` にも当たる。`java.io.Serializable` の子に宣言した型で見る） | W2 |
| 481 | not log warning when serializing classes from java.lang package | 写す（`java.lang.String` の割り当てが要るので W3） | W3 |
| 487 | have correct bindings | 候補（`JavaSerializer` が無い） | — |
| 494 | serialize Address | 候補 | — |
| 498 | serialize Person | 候補 | — |
| 502 | serialize record with Java serializer | 候補 | — |
| 507 | not serialize ActorCell | 代替（193 と同じ） | W1 |
| 520 | serialize DeadLetterActorRef | 候補（`ActorRef` の直列化は remote の範囲で、ここでは作らない） | — |

**`NoVerificationWarningSpec`・`NoVerificationWarningOffSpec`（4 件）と `SerializerDeadlockSpec`（1 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 554 | log a warning on classes without extending NoSerializationVerificationNeeded | 代替（`DisabledJavaSerializer` で見る） | W2 |
| 560 | still log warning on classes extending NoSerializationVerificationNeeded | 代替 | W2 |
| 580 | log a warning on classes without extending NoSerializationVerificationNeeded（off） | 代替 | W2 |
| 586 | not log warning on classes extending NoSerializationVerificationNeeded（off） | 代替 | W2 |
| 598 | not be accessed from constructor of serializer | 写す（§3.6） | W1 |

`SerializeSpec.scala` の 46 件の内訳は、写す 24 件、代替 11 件、候補 11 件である。

**`SerializationSetupSpec`（6 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 113 | allow for programmatic configuration of serializers | 写す | W1 |
| 118 | allow a configured binding to hook up to a programmatic serializer | 写す | W1 |
| 123 | fail during ActorSystem creation when misconfigured | 代替（作り方の名前が見つからない別名で系の生成が失敗する。原典は `ClassNotFoundException`） | W1 |
| 172 | throw if passed system to JavaSerializer has allow-java-serialization = off | 候補（`JavaSerializer` が無い） | — |
| 184 | have replaced java serializer | 候補（同上。後半の `ProgrammaticDummy` の往復は 113 で見る） | — |
| 199 | disable java serialization also for incoming messages if serializer id usually would have found the serializer | 代替（ID 1 のバイト列を作って渡し、`JavaSerializationDisabled` と SECURITY の警告を見る） | W2 |

**`DisabledJavaSerializerWarningSpec`（3 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 42 | be logged for suspicious messages | 代替（`List("a")` に当たる型を `java.io.Serializable` の子に宣言し、`serialize-messages = on` で送る） | W5 |
| 51 | be skipped for well known local messages | 代替（`Msg` を `org.apache.pekko.` の名前で登録する） | W5 |
| 59 | log and throw exception for erroneous incoming messages when Java Serialization is off | 写す | W2 |

**`PrimitivesSerializationSpec`（92 件）**：すべて写す（W3）。Boolean の `false`・`true`・`java.lang.Boolean.FALSE`・`TRUE` の 4 つは Rust では 2 つの値だが、原典どおり 4 回まわす。String の `Random.nextString(256)` は、種を固定した乱数で作る（台帳の `premise_flags: ['random']`）。「have right serializer id」4 件は §0 のとおり検索の成功だけを見る。

**`AsyncSerializeSpec`（3 件）**

| 行 | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| 114 | find async serializers | 写す | W6 |
| 124 | logs warning if sync methods called | 代替（バンドルの std の系、`blocking-api` ありで回す。`no_std` の版の違いは §3.3） | W6 |
| 130 | have Java API for async serializers that delegate to the CS methods | 候補 | — |

**`DecompressionSpec`（9 件）**：41〜80 行の 7 件は写す。「read a configured maximum as a size」（84）と「read a configured -1 as unlimited」（94）は、設定の文字列の代わりに `MaxDecompressedSize` の値を渡す代替である（W7）。

**`WireConfigSpec`（7 件、W8、判断 J8 待ち）**

| 行 | ケース | H1 の案 | H2 の案（設計者案） | H3 の案 |
|:---|:---|:---|:---|:---|
| 44 | parse ordinary HOCON | 写す | 待ち | 候補 |
| 50 | parse what a serializer writes | 代替（`ConfigRenderOptions.concise` の書き手が無いので、書き手が出す文字列をそのまま渡す） | 待ち | 候補 |
| 57 | not read a file named by an include | 写す | 待ち | 候補 |
| 63 | not read a file named by a required include | 写す | 待ち | 候補 |
| 67 | not fetch a URL named by an include | 写す | 待ち | 候補 |
| 74 | not read a resource named by a classpath include | 写す | 待ち | 候補 |
| 79 | differ from the default parser, which does resolve all three | 候補（E15） | 待ち | 候補 |

**`WireManifestClassLoadingSpec`（3 件）**：すべて写す（W4）。直列化器の ID 9911・9912 と manifest の文字列は原典のまま使い、`"java.lang.String"` は型の表の名前で解く。

**関連 3 issue（9 件）**

| issue | ケース | 区分 | 段 |
|:---|:---|:---|:---|
| #65 | `event/LoggerSpec.scala:348-357`「not cause StackOverflowError」。設定 `:74-88` の `"org.apache.pekko.event.Logging$LogEvent" = bytes` と `"java.io.Serializable" = java` を `with_binding` で写す | 写す | W5 |
| legacy-1387 | `actor/dungeon/DispatchSpec.scala:36-41`。設定 `:29-32` | 写す | W5 |
| legacy-1400 | `util/ByteStringSpec.scala:2462`、`:2468`、`:2475`、`:2486`、`:2497`、`:2506`、`:2515` | 代替（原典の `serialize`・`deserialize`（`:91-102`）を、`SerializationProxy`（`actor/src/main/scala/org/apache/pekko/util/ByteString.scala:2150-2162`）に当たる fraktor の書き方と読み方に置き換える。オーナーの判断 2026-12-06、`issue-190-bytestring-cases.md:86`、`:90`） | W3b |

### 6.3 JVM 固有のケースの代わり

| まとまり | 原典の目的 | Rust で目的が満たされる根拠 | 代わりの試験 |
|:---|:---|:---|:---|
| Java の直列化器を「後回し」「警告」の対象にするケース（`SerializeSpec:186`・`:230`・`:241`・`:248`、`AllowJava:475`、`NoVerificationWarning*` の 4 件、`SetupSpec:199`） | Java の直列化に頼る型には既定で無効にした直列化器を当て、使われたら SECURITY の警告を出す | fraktor は ID 1・別名 `java` に常に `DisabledJavaSerializer` を置き、`java.io.Serializable` を抽象の型として登録する（§2.3、§2.7）。原典の警告の条件（`Serialization.scala:587-600`）は `DisabledJavaSerializer` にも当たる | 試験の型を `declare_subclass(name, "java.io.Serializable")` で宣言し、原典と同じ警告の文面と回数を見る |
| `ActorCell` を直列化しないケース（`SerializeSpec:193`、`AllowJava:507`） | actor の実体がメッセージとして外に出ないこと | actor の型は型の表に無く、割り当ても無い | `serializer_for` が `NotSerializable` を返すことを見る |
| `null` を含むケース（`SerializeSpec:260`） | `null` の配列も往復すること | Rust に `null` は無い。`Vec<u8>` の空の配列で空の往復を見る | `null` の要素だけを除いて、残りの 2 つを写す。同じ実体であること（`theSameInstanceAs`）は値の等しさで見る |
| 設定の文字列の読み（`SetupSpec:123`、`DecompressionSpec:84`・`:94`） | 設定の誤りで系の生成が失敗する。上限を設定から読む | 設定は型つきの値。誤りは「作り方の名前が無い」「型の名前が無い」の 2 つで、どちらも系の生成で失敗する | 型つきの値を組んで同じ結果を見る |
| `ByteString` の Java の直列化（legacy-1400 の 7 件） | 表現によらず中身が往復し、`ByteString2` は断片の形も保つ | 原典の `SerializationProxy` の書き方（表現の印 1 バイトと断片）を fraktor の `ByteString` に写す | 原典の 7 件を、写した書き方と読み方で回す |

### 6.4 オーナーの承認が要る候補

ここに並べたものは提案である。`ledger/nodes.yaml` の `cases.excluded`・`not_built` と `docs/pekko-differences/` には、承認が出るまで書かない。

| # | ケース | 種類の案 | 理由 | 代わりの例 |
|:---|:---|:---|:---|:---|
| E1 | `SerializeSpec:321` look for various constructors | `not_built` | 原典は反射で 7 通りの構築子を試す（`Serialization.scala:376-432`）。Rust の直列化器は `SerializationSetup` の閉包が作り、構築子を探す仕組みが無い | 系を受ける作り方と受けない作り方の 2 通りを `SerializationSetup` で登録して解く試験 |
| E2 | `VerifySerializabilitySpec:341` verify creators | `not_built` | `Props(classOf[...], args)` の引数の形が Rust に無い（§3.5） | 判断 J4 で P1 を選べば写す |
| E3 | `VerifySerializabilitySpec:354` not verify pekko creators | `not_built` | 同上 | 同上 |
| E4 | `ReferenceSerializationSpec:420` not allow serialize function | 除外 | 閉包の型は名前が無く登録できない。原典は `DisabledJavaSerializer` を選び、fraktor は割り当て無しで失敗する | 閉包を `Message` にして `serialize` が `NotSerializable` を返すことを見る |
| E5 | `AllowJavaSerializationSpec:444` | 除外（環境の違い） | Java の直列化を作らない（#65 のやらないこと） | — |
| E6 | `AllowJavaSerializationSpec:466` | 除外（環境の違い） | 同上 | — |
| E7 | `AllowJavaSerializationSpec:487` | 除外（環境の違い） | 同上 | — |
| E8 | `AllowJavaSerializationSpec:494` | 除外（環境の違い） | 同上 | — |
| E9 | `AllowJavaSerializationSpec:498` | 除外（環境の違い） | 同上 | — |
| E10 | `AllowJavaSerializationSpec:502` | 除外（環境の違い） | 同上 | — |
| E11 | `AllowJavaSerializationSpec:520` | 除外（範囲の外） | `ActorRef` の直列化は remote の範囲 | remote の移植のときに `ActorRef` の直列化器で写す |
| E12 | `SerializationSetupSpec:172` | 除外（環境の違い） | `JavaSerializer` の型が無い | — |
| E13 | `SerializationSetupSpec:184` | 除外（環境の違い） | 同上 | 後半の往復は 113 で見る |
| E14 | `AsyncSerializeSpec:130` Java API | `not_built` | Java の `CompletionStage` の API。Rust の future は 1 種類 | 114 と 124 で同じ振る舞いを見る |
| E15 | `WireConfigSpec:79` differ from the default parser | 除外 | H1 の案を選んだときだけ。比べる default の読み手が無い | — |

§6.1 の候補の 14 件は E1〜E14 である。内訳は `SerializeSpec.scala` の 11 件（E1〜E11）、`SerializationSetupSpec` の 2 件（E12・E13）、`AsyncSerializeSpec` の 1 件（E14）。E15 は判断 J8 で H1 を選んだときだけの候補なので、14 件に入れていない。

---

## 7. 段（Wave）

### 7.1 段の表

各段の PR は、その段の原典のケースを先に RED で移し、実装で通す。domain の判定、`.qnt`、MBT の再生、Lean の定理、台帳のその段のノードの `cases` を同じ PR に入れる（除外の候補は入れない）。

| 段 | 中身 | 原典のケース | Quint・Lean | 触る crate | 依存 |
|:---|:---|:---|:---|:---|:---|
| W0 | この設計書 | — | — | `docs/design` だけ | — |
| W1 | 直列化の骨格。`SerializerId`、3 つの trait、`SerializableTypes`（具象の型だけ）、`SerializationSettings`・`SerializationSetup`・`SerializerDetails`、`Serialization` と拡張の生成（別名、`none`、識別子の重複、生成の中からの再入）、`NullSerializer`・`ByteArraySerializer`、`ByteBuffer`、`DeserializeContext`（深さはまだ数えない） | `SerializeSpec` の 193・254・260・273・298・401・416・448・462・507・598、`SerializationSetupSpec` の 113・118・123（14 件） | Q1、`SerializerIdVerdict` | kernel-domain、kernel | W0 |
| W2 | 割り当ての解決。親子の宣言、並べ替え、`BindingChoice`、キャッシュ、`DisabledJavaSerializer`、Java の警告、Pekko の型の警告、`java.io.Serializable` の抽象の型 | `SerializeSpec` の 186・206〜248（10 件）・292、`ReferenceSerializationSpec` の 397、`AllowJava` の 475、`NoVerificationWarning*` の 4 件、`SerializationSetupSpec` の 199、`DisabledJavaSerializerWarningSpec` の 59（20 件） | Q2、`BindingChoice`・`JavaSerializerWarning`。スライスの抽出の試作 | kernel-domain、kernel | W1 |
| W3 | プリミティブの 5 つの直列化器と既定の割り当て | `PrimitivesSerializationSpec` の 92 件、`ReferenceSerializationSpec` の 405、`AllowJava` の 452・481（95 件） | `primitive_serializer_bounds_and_null.qnt`（長さ境界・Boolean フラグ・欠損値の純粋判定、MBT なし） | kernel | W1。W2 と並べてよい |
| W3b | `ByteString` の `SerializationProxy` に当たる書き方と読み方 | legacy-1400 の 7 件 | なし | kernel | W1 |
| W4 | manifest の解き方と入れ子の深さ | `WireManifestClassLoadingSpec` の 3 件 | Q3、`ManifestHandling`・`NestingDepth` | kernel-domain、kernel | W2・W3（`java.lang.String` の名前を引くため） |
| W5 | `serialize-messages`。`NoSerializationVerificationNeeded`、kernel の型の登録、メールボックスの検査の口、`SerializationCheckFailed`、Error のログ | `VerifySerializabilitySpec` の 336・364・376、`DisabledJavaSerializerWarningSpec` の 42・51、#65 の 1 件、legacy-1387 の 1 件（7 件） | Q4、`VerificationVerdict` | kernel-domain、kernel | W2・W3・W4 |
| W6 | 非同期の直列化器 | `AsyncSerializeSpec` の 114・124（2 件） | Q6 | kernel | W1。W2〜W5 と並べてよい |
| W7 | 展開。port の口、adaptor-std の実装、kernel の繰り返し | `DecompressionSpec` の 9 件 | Q5、`MaxDecompressedSize`・`DecompressionBudget` | kernel-domain、kernel、port、adaptor-std、バンドル | W5 と判断 J7 |
| W8 | `WireConfig` | `WireConfigSpec` の 7 件（判断 J8 による） | 判断 J8 による | 判断 J8 による | 判断 J8 |

段に割り当てたケースの計は 157 件である（W1 14、W2 20、W3 95、W3b 7、W4 3、W5 7、W6 2、W7 9）。§6.1 の「写す」と「代替」の計（132＋25）と一致する。各段の PR は台帳を書くときに原典を数え直し、この表との差があればその PR に書く。

### 7.2 並べ方の決まり

- **domain を触る段は1本ずつ。** W1 → W2 → W4 → W5 → W7 の順に進める。どれも `fraktor-actor-domain` を触り、生成物（`tools/lean/product/RestartHistory/Types.lean`・`Funs.lean`）を作り直すので、並べるとぶつかる。
- **domain を触らない段は並べてよい。** W3・W3b・W6 は kernel だけを触る。ぶつかるのは `src/kernel/serialization.rs` の `mod` の行の足し合わせだけである。
- **各段は単独で通る。** どの段も、その段で移す原典のケースが全部通り、`bash scripts/check_pr.sh` と `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` が通った状態で終わる。
- **始める前の判断。** W1 の前に判断 J5（拡張の登録の仕方）と J6（識別子の予約）、W5 の前に判断 J4、W7 の前に判断 J7、W8 の前に判断 J8 が要る。判断 J2 と J3 は、その違いを記録する段（W4・W6・W2）の前に要る。

---

## 8. 判断点

### 8.1 この文書で決めた設計（設計者案、オーナー未承認）

| # | 決め | 出どころ |
|:---|:---|:---|
| D1 | 新しい crate を作らず、kernel の `serialization` と domain の `serialization` に置く | 設計者案（アドバイザー確認済み） |
| D2 | 型の割り当ては案 B2（名前つきの型の表と宣言した親子）。`type_name` に頼らない。新しい分散スライスを作らない | 設計者案（アドバイザー確認済み） |
| D3 | fraktor が提供する型は原典の完全修飾名で登録する | 設計者案 |
| D4 | 入れ子の深さは案 C2（引数で運ぶ） | 設計者案（アドバイザー確認済み） |
| D5 | Lean にかけるのはスカラーで受ける 8 つの判定。並べ替えは Quint と MBT | 設計者案（アドバイザー確認済み） |
| D6 | adaptor-tokio には何も足さない | 設計者案 |

### 8.2 オーナーに伺うこと

| # | 問い | 設計者案 |
|:---|:---|:---|
| J1 | §6.4 の候補 E1〜E14（と、J8 で H1 を選んだときの E15）を除外か `not_built` にするか | 表のとおり |
| J2 | 原典との違い 2 つを `docs/pekko-differences/` に記録してよいか。①直列化器の trait が文脈の引数を受け、文脈を通さない入れ子は深さを数え直す（§3.2）②`blocking-api` の無い構成で、非同期の直列化器の同期の呼び出しが待たない（§3.3） | 記録する |
| J3 | `allow-java-serialization` の欄を持たず、常に off と同じにしてよいか | 欄を持たない |
| J4 | `serialize-creators` の検査（§3.5） | P2 |
| J5 | `SerializationExtension` を既存の `library_extension!` の列に kernel が登録してよいか（§3.6） | 登録する |
| J6 | 識別子 0〜40 の予約の検査を、原典に無い拡張として足すか（§0 の 1） | 足さない |
| J7 | gzip の展開の実装と、外部の crate（§3.7） | G3 |
| J8 | HOCON の読み手と `WireConfig`（§3.8） | H2（別の issue で決めるまで待つ） |

---

## 9. 守ること

- kernel の `no_std`：各段で `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を通す。
- 依存の向き：`scripts/check_crate_dependencies.py` を通す。domain は依存なしのまま、W7 で adaptor-std に外部の crate を足すなら判断 J7 の承認を PR に書く。
- 構造の規約：`tools/syn-check`（1型1ファイル、`mod-file`、`module-wiring`、`use-placement`、`tests-location`、`port-adaptor-boundary`、`cfg-std-forbid`、`lock-callback`）の例外を 0 にする。
- Lean：`sorry` 0。証明を足す段で、その対象を `tools/lean/targets/<Name>.json` に登録する。`tools/lean/lakefile.lean` はこのファイルから対象を宣言し、`scripts/check_lean_targets.py` は lakefile への直書きを落とすので、ほかに登録する場所は無い（`docs/guides/lean-aeneas.md` §1）。
- Quint と MBT：1 対 1、登録は 1 件 1 ファイル、合格条件の 4 点（§5.2）。
- 台帳：各段の PR で、そのノードの `cases` を実数で書く。除外の候補は承認が出るまで書かない。
