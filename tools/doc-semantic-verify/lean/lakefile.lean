import Lake
open Lake DSL

package «doc_semantic_verify»

@[default_target]
lean_lib «DocSemanticVerify» where
  roots := #[`DocSemanticVerify]

@[default_target]
lean_exe «doc-semantic-verify» where
  root := `DocSemanticVerify.Main
