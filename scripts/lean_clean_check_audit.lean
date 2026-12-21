/-
SPDX-License-Identifier: Apache-2.0
-/
import Lean

open Lean

def allowedAxioms : Array Name := #[`propext, `Classical.choice, `Quot.sound]

-- Built-in kernel constants referenced implicitly by Nat/String literals and reductions
-- (matches Lake.Check.primitiveTargets / builtinTargets in Lean 4).
def kernelPrimitives : Array Name := #[
  `Nat, `Nat.add, `Nat.sub, `Nat.mul, `Nat.pow, `Nat.gcd, `Nat.div, `Nat.mod,
  `Nat.beq, `Nat.ble, `Nat.land, `Nat.lor, `Nat.xor, `Nat.shiftLeft, `Nat.shiftRight,
  `String, `String.mk, `String.ofList, `Char, `Char.ofNat, `List,
  `eagerReduce, `optParam, `autoParam, `semiOutParam, `outParam,
  `Quot, `Quot.mk, `Quot.lift, `Quot.ind
]

def main (args : List String) : IO UInt32 := do
  initSearchPath (← findSysroot)
  let [configPath, declsPath] := args
    | do
        IO.eprintln "error: expected <config.json> <decls.txt>"
        return 2
  let json ← IO.ofExcept <| Json.parse (← IO.FS.readFile configPath)
  let targetName ← IO.ofExcept <| json.getObjValAs? String "target"
  let rootStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "roots"
  let projectStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "project_modules"
  let roots := rootStrs.map String.toName
  if roots.isEmpty then
    IO.eprintln s!"error: no root modules provided for {targetName}"
    return 2
  let mut projectMods : Std.HashSet Name := {}
  for modStr in projectStrs do
    projectMods := projectMods.insert modStr.toName
  let env ← importModules (roots.map fun m => { module := m }) {}
  let mut targetIdxs : Std.HashSet Nat := {}
  for h : idx in [:env.header.moduleNames.size] do
    let modName := env.header.moduleNames[idx]
    if projectMods.contains modName || roots.any (fun r => r.isPrefixOf modName || r == modName) then
      targetIdxs := targetIdxs.insert idx
  if targetIdxs.isEmpty then
    IO.eprintln s!"error: no matching project modules loaded for {targetName}"
    return 1
  let mut thmCount : Nat := 0
  let mut errors : Array String := #[]
  let mut decls : Array String := #[]
  for (name, info) in env.constants.map₁.toList do
    if let some modIdx := env.getModuleIdxFor? name then
      if targetIdxs.contains modIdx.toNat then
        match info with
        | .axiomInfo _ =>
          errors := errors.push s!"{targetName}: custom axiom declared in project module: {name}"
        | .thmInfo _ =>
          thmCount := thmCount + 1
          let ctx : Core.Context := { fileName := "<audit>", fileMap := default }
          let (axs, _) ← Core.CoreM.toIO (Lean.collectAxioms name) ctx { env := env }
          for ax in axs do
            if !allowedAxioms.contains ax then
              errors := errors.push s!"{targetName}: {name}: unexpected axiom {ax}"
          let s := name.toString
          if Syntax.decodeNameLit ("`" ++ s) == some name then
            decls := decls.push s
          else
            errors := errors.push s!"{targetName}: theorem name cannot be exported: {name}"
        | .defnInfo _ | .inductInfo _ | .opaqueInfo _ =>
          if !info.isUnsafe && !info.isPartial && !name.isInternal then
            let s := name.toString
            if Syntax.decodeNameLit ("`" ++ s) == some name then
              decls := decls.push s
        | _ => pure ()
  if !errors.isEmpty then
    for err in errors do
      IO.eprintln s!"::error::{err}"
    return 1
  if decls.isEmpty then
    IO.eprintln s!"error: no exportable project declarations found for {targetName}"
    return 1
  let mut ordered : Array String := #[]
  let mut seen : Std.HashSet String := {}
  for prim in kernelPrimitives do
    if env.contains prim then
      let s := prim.toString
      if !seen.contains s then
        seen := seen.insert s
        ordered := ordered.push s
  for d in decls.qsort (· < ·) do
    if !seen.contains d then
      seen := seen.insert d
      ordered := ordered.push d
  IO.FS.writeFile declsPath ("\n".intercalate ordered.toList ++ "\n")
  IO.println <|
    s!"axiom-audit({targetName}): verified {thmCount} theorems across {targetIdxs.size} modules " ++
    s!"({decls.size} project decls, 0 unexpected axioms)"
  return 0
