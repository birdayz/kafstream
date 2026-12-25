/-!
# What a task computes

Tables, changes to them, and what a processor makes of its input when nothing ever goes wrong. That is
the specification: `Protocol` shows that crashes and competing owners do not change it.
-/

namespace KStreams

/-- Contents of the stores of a task. `none` stands for a key that does not exist. -/
abbrev Table (K V : Type) := K → Option V

/-- New values: `none` for a key that did not change, `some none` for a deleted one. -/
abbrev Changes (K V : Type) := K → Option (Option V)

variable {K V R O : Type}

def Table.apply (t : Table K V) (c : Changes K V) : Table K V := fun k => (c k).getD (t k)

def Changes.none : Changes K V := fun _ => Option.none

/-- Both changes in one, where the second one wins. -/
def Changes.andThen (a b : Changes K V) : Changes K V := fun k => (b k).or (a k)

@[simp] theorem Table.apply_none (t : Table K V) : t.apply Changes.none = t := rfl

@[simp] theorem Changes.none_andThen (c : Changes K V) : Changes.none.andThen c = c := by
  funext k; simp [Changes.andThen, Changes.none]

@[simp] theorem Changes.andThen_none (c : Changes K V) : c.andThen Changes.none = c := by
  funext k; simp [Changes.andThen, Changes.none]

theorem Table.apply_andThen (t : Table K V) (a b : Changes K V) :
    t.apply (a.andThen b) = (t.apply a).apply b := by
  funext k
  simp only [Table.apply, Changes.andThen]
  cases b k <;> simp

/-- The `Processor` trait of the library. -/
structure Processor (K V R O : Type) where
  /-- `process`: what a record changes, and the output it causes. -/
  step : Table K V → R → Changes K V × List O
  /-- `before_checkpoint`: more output, from the state and what changed since the last checkpoint. -/
  flush : Table K V → Changes K V → List O

section
variable (p : Processor K V R O) (input : Nat → R)

/-- State after the first `n` records. -/
def state : Nat → Table K V
  | 0 => fun _ => Option.none
  | n + 1 => (state n).apply (p.step (state n) (input n)).1

/-- Changes by the `d` records from offset `a` on. -/
def changesFrom (a : Nat) : Nat → Changes K V
  | 0 => Changes.none
  | d + 1 => (changesFrom a d).andThen (p.step (state p input (a + d)) (input (a + d))).1

/-- Output for the `d` records from offset `a` on. -/
def outputFrom (a : Nat) : Nat → List O
  | 0 => []
  | d + 1 => outputFrom a d ++ (p.step (state p input (a + d)) (input (a + d))).2

/-- Output of a checkpoint that covers the `d` records from offset `a` on. -/
def segment (a d : Nat) : List O :=
  outputFrom p input a d ++ p.flush (state p input (a + d)) (changesFrom p input a d)

/-- Output of several checkpoints. The list has the number of records in each one, newest first. -/
def outputOf : List Nat → List O
  | [] => []
  | d :: ds => outputOf ds ++ segment p input ds.sum d

theorem state_add (a d : Nat) :
    state p input (a + d) = (state p input a).apply (changesFrom p input a d) := by
  induction d with
  | zero => rfl
  | succ d ih =>
    show (state p input (a + d)).apply _ = _
    rw [changesFrom, Table.apply_andThen, ← ih]
    rfl

theorem outputFrom_add (a d e : Nat) :
    outputFrom p input a (d + e) = outputFrom p input a d ++ outputFrom p input (a + d) e := by
  induction e with
  | zero => simp [outputFrom]
  | succ e ih =>
    show outputFrom p input a (d + e) ++ _ = _
    rw [ih, outputFrom, List.append_assoc, Nat.add_assoc]
    rfl

/-- Without `flush`, it does not matter where the checkpoints are. -/
theorem outputOf_eq (h : ∀ t c, p.flush t c = []) (sizes : List Nat) :
    outputOf p input sizes = outputFrom p input 0 sizes.sum := by
  induction sizes with
  | nil => rfl
  | cons d ds ih =>
    rw [outputOf, ih, segment, h, List.append_nil, List.sum_cons, Nat.add_comm d, outputFrom_add,
      Nat.zero_add]
end

end KStreams
