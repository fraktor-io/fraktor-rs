-- SPDX-License-Identifier: Apache-2.0
namespace ModuleFile

/-- Whether a `mod leaf;` item reads its file relative to the directory of the file it is in. A
    `#[path]` always does; without one, only a file loaded by its name reads from the directory
    named after it. -/
def readsOwnDir (loadedByName hasPath : Bool) : Bool :=
  hasPath || !loadedByName

end ModuleFile
