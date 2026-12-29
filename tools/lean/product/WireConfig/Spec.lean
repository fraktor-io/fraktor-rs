/-
Apache Pekko v2.0.0, under remote/src/{test,main}/scala/org/apache/pekko/remote/serialization/:
* MiscMessageSerializerSpec.scala:127-128,158-160,195-205 compares the system and empty Config
  with their round trips using Config.equals.
* MiscMessageSerializer.scala:177-179,553-556 writes concise UTF-8 JSON and reads it back.
  The numeric setting 2.0 in testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala:52
  can thus return as 2. Both spellings have one wire value, distinct from the string "2".

This is a stateless value comparison. The encoder supplies the canonical bytes.
-/
namespace WireConfig.Spec

/-- Each wire value identifies one equivalence class. An unencodable root has its own
singleton class, even when another root gives the same error. -/
def key {Root Bytes Err : Type} (encode : Root → Except Err Bytes) (root : Root) : Root ⊕ Bytes :=
  match encode root with
  | .ok bytes => .inr bytes
  | .error _ => .inl root

end WireConfig.Spec
