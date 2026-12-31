/-!
Functions of several records at the same time (F-6).

While a function waits, those for other keys go on. Functions for the same key never overlap: the next one begins when
the one before it is done. The result is the same as if all records were processed one after the other.

`K` is the partitioning key. In particular all windows of that key are in the same lane, even when a step removes
the window. `S` is all that belongs to a key: its state, and what its records have sent. What a record has sent is held back until
those before it are done, so it is part of this too, and not of anything that others could see.
-/

namespace KStreams.Overlap

variable {K S : Type} [DecidableEq K]

/-- A record: its key, and what its function does between one wait and the next. -/
structure Rec (K S : Type) where
  key : K
  parts : List (S → S)

def set (f : K → S) (k : K) (x : S) : K → S := fun j => if j = k then x else f j

def runAll (parts : List (S → S)) (s : S) : S := parts.foldl (fun s f => f s) s

/-- One record after the other. -/
def inOrder (recs : List (Rec K S)) (f : K → S) : K → S :=
  recs.foldl (fun f r => set f r.key (runAll r.parts (f r.key))) f

/-- What there is to do for a key, in the order of its records. -/
def work : List (Rec K S) → K → List (S → S)
  | [], _ => []
  | r :: rest, k => (if r.key = k then r.parts else []) ++ work rest k

structure State (K S : Type) where
  mem : K → S
  todo : K → List (S → S)

/-- Any key goes on, with the next part of what is to do for it. -/
inductive Step : State K S → State K S → Prop where
  | go (s : State K S) (k : K) (f : S → S) (rest : List (S → S)) : s.todo k = f :: rest →
    Step s ⟨set s.mem k (f (s.mem k)), fun j => if j = k then rest else s.todo j⟩

inductive Steps : State K S → State K S → Prop where
  | refl (s : State K S) : Steps s s
  | step {s t u : State K S} : Steps s t → Step t u → Steps s u

theorem runAll_append (a b : List (S → S)) (s : S) : runAll (a ++ b) s = runAll b (runAll a s) := by
  simp [runAll, List.foldl_append]

/-- Where each key gets to is already decided. -/
theorem same_end {s t : State K S} (h : Steps s t) (k : K) :
    runAll (t.todo k) (t.mem k) = runAll (s.todo k) (s.mem k) := by
  induction h with
  | refl => rfl
  | step _ last ih =>
    rw [← ih]
    cases last with
    | go k' f rest hk =>
      by_cases h : k = k'
      · subst h
        simp [set, hk, runAll]
      · simp [set, h]

theorem inOrder_of_key (recs : List (Rec K S)) (k : K) : ∀ f : K → S,
    inOrder recs f k = runAll (work recs k) (f k) := by
  induction recs with
  | nil => intro f; rfl
  | cons r rest ih =>
    intro f
    have h := ih (set f r.key (runAll r.parts (f r.key)))
    show inOrder rest (set f r.key (runAll r.parts (f r.key))) k = _
    rw [h, show work (r :: rest) k = (if r.key = k then r.parts else []) ++ work rest k from rfl, runAll_append]
    by_cases hk : r.key = k
    · subst hk; simp [set]
    · have : ¬ k = r.key := fun e => hk e.symm
      simp [set, hk, this, runAll]

/-- **When all functions are done, everything is as if they had run one after the other**, however they took turns. -/
theorem overlap_correct (recs : List (Rec K S)) (f : K → S) {t : State K S}
    (h : Steps ⟨f, work recs⟩ t) (done : ∀ k, t.todo k = []) : t.mem = inOrder recs f := by
  funext k
  have e := same_end h k
  rw [done k] at e
  rw [inOrder_of_key]
  exact e

/-- As long as something is left to do, somebody can go on. -/
theorem never_stuck (s : State K S) (k : K) (h : s.todo k ≠ []) : ∃ t, Step s t := by
  cases hk : s.todo k with
  | nil => exact absurd hk h
  | cons f rest => exact ⟨_, .go s k f rest hk⟩

end KStreams.Overlap
