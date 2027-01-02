namespace KStreams.Protobuf

-- Wire is a relation: different byte sequences can denote the same logical value.
-- The codecs below are observed after projection from their generated Rust types.
abbrev Bytes := List UInt8
variable {V : Type} {wire : Bytes → V → Prop}

structure Codec (wire : Bytes → V → Prop) where
  write : V → Bytes
  read : Bytes → Option V
  emits : ∀ v, wire (write v) v
  accepts : ∀ b v, wire b v → read b = some v

theorem crossRead (writer reader : Codec wire) (v : V) :
    reader.read (writer.write v) = some v :=
  reader.accepts _ v (writer.emits v)

-- None is a tombstone. A failed decode is an outer None, never a delete.
structure Change (wire : Bytes → V → Prop) where
  key : Bytes
  value : Option V
  writer : Codec wire
  reader : Codec wire

def restore (c : Change wire) : Option (Option V) :=
  match c.value.map c.writer.write with
  | none => some none
  | some b => (c.reader.read b).map some

theorem restoreChange (c : Change wire) : restore c = some c.value := by
  unfold restore
  cases c.value <;> simp [crossRead]

abbrev Store (V : Type) := Bytes → Option V

def put (s : Store V) (key : Bytes) (v : Option V) : Store V :=
  fun k => if k = key then v else s k

def replay : List (Change wire) → Store V → Option (Store V)
  | [], s => some s
  | c :: cs, s => (restore c).bind fun v => replay cs (put s c.key v)

-- Any sequence of runtime choices, including switching at a checkpoint boundary.
theorem replayPreserves (cs : List (Change wire)) (s : Store V) :
    replay cs s = some (cs.foldl (fun acc c => put acc c.key c.value) s) := by
  induction cs generalizing s with
  | nil => rfl
  | cons c cs ih => simp [replay, restoreChange, ih]

end KStreams.Protobuf
