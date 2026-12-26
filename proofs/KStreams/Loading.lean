/-!
Reading state that may not be in memory (A-37).

A function reads and writes state as if everything were in memory. If something is missing, all that the call has
done is dropped, the missing entries are loaded, and the function is called again. The result is the same as with
everything in memory, and each call ends.
-/

namespace KStreams.Loading

open Classical

variable {K V O : Type}

/-- What a user's function does with state. A read asks for all keys in a set, which is a single one for `get`.
It gets `none` if some of them are not in memory, and may do anything then, also ignore it. -/
inductive Prog (K V O : Type) where
  | done
  | send (o : O) (next : Prog K V O)
  | write (k : K) (v : Option V) (next : Prog K V O)
  | read (keys : K → Prop) (next : Option (K → Option V) → Prog K V O)

/-- All state of a key. -/
abbrev Full (K V : Type) := K → Option V

/-- What is in memory: `none` if it is not known, `some none` if the entry does not exist. -/
abbrev Mem (K V : Type) := K → Option (Option V)

noncomputable def set {α : Type} (f : K → α) (k : K) (x : α) : K → α := fun j => if j = k then x else f j

def Loaded (keys : K → Prop) (m : Mem K V) : Prop := ∀ k, keys k → m k ≠ none

noncomputable def view (keys : K → Prop) (f : Full K V) : K → Option V := fun k => if keys k then f k else none

noncomputable def viewMem (keys : K → Prop) (m : Mem K V) : K → Option V :=
  fun k => if keys k then (m k).getD none else none

/-- With everything in memory. -/
noncomputable def run : Prog K V O → Full K V → List O × Full K V
  | .done, f => ([], f)
  | .send o next, f => (o :: (run next f).1, (run next f).2)
  | .write k v next, f => run next (set f k v)
  | .read keys next, f => run (next (some (view keys f))) f

structure Result (K V O : Type) where
  missing : List (K → Prop)
  out : List O
  mem : Mem K V

/-- With what is there. -/
noncomputable def attempt : Prog K V O → Mem K V → Result K V O
  | .done, m => ⟨[], [], m⟩
  | .send o next, m => let r := attempt next m; ⟨r.missing, o :: r.out, r.mem⟩
  | .write k v next, m => attempt next (set m k (some v))
  | .read keys next, m =>
    if Loaded keys m then attempt (next (some (viewMem keys m))) m
    else let r := attempt (next none) m; ⟨keys :: r.missing, r.out, r.mem⟩

def Agrees (m : Mem K V) (f : Full K V) : Prop := ∀ k v, m k = some v → f k = v

theorem view_eq {m : Mem K V} {f : Full K V} (h : Agrees m f) {keys : K → Prop} (hl : Loaded keys m) :
    viewMem keys m = view keys f := by
  funext k
  unfold viewMem view
  by_cases hk : keys k
  · simp only [hk, ite_true]
    cases hm : m k with
    | none => exact absurd hm (hl k hk)
    | some v => simp [h k v hm]
  · simp [hk]

theorem agrees_set {m : Mem K V} {f : Full K V} (h : Agrees m f) (k : K) (v : Option V) :
    Agrees (set m k (some v)) (set f k v) := by
  intro j w hj
  unfold set at *
  by_cases hk : j = k
  · simp only [hk, ite_true, Option.some.injEq] at hj ⊢; exact hj
  · simp only [hk, ite_false] at hj ⊢; exact h j w hj

/-- **A call in which nothing was missing has done the right thing.** Whatever else is in memory or not. -/
theorem right (p : Prog K V O) : ∀ {m : Mem K V} {f : Full K V}, Agrees m f → (attempt p m).missing = [] →
    (attempt p m).out = (run p f).1 ∧ Agrees (attempt p m).mem (run p f).2 := by
  induction p with
  | done => intro m f h _; exact ⟨rfl, h⟩
  | send o next ih =>
    intro m f h hm
    obtain ⟨a, b⟩ := ih h hm
    exact ⟨congrArg (o :: ·) a, b⟩
  | write k v next ih => intro m f h hm; exact ih (agrees_set h k v) hm
  | read keys next ih =>
    intro m f h hm
    unfold attempt at hm ⊢
    by_cases hl : Loaded keys m
    · simp only [hl, ite_true] at hm ⊢
      rw [view_eq h hl] at hm ⊢
      exact ih _ h hm
    · simp only [hl, ite_false] at hm
      cases hm

/-- Reads what was missing. What is in memory already may be newer than the database, so it stays. -/
noncomputable def load (m : Mem K V) (f : Full K V) (missing : List (K → Prop)) : Mem K V :=
  fun k => if m k = none ∧ ∃ keys ∈ missing, keys k then some (f k) else m k

theorem agrees_load {m : Mem K V} {f : Full K V} (h : Agrees m f) (missing : List (K → Prop)) :
    Agrees (load m f missing) f := by
  intro k v hk
  unfold load at hk
  split at hk
  · exact Option.some.inj hk
  · exact h k v hk

/-- The memory before each attempt. Nothing stays of an attempt but what was loaded for it. The function may do
something else each time. -/
noncomputable def before (p : Nat → Prog K V O) (m : Mem K V) (f : Full K V) : Nat → Mem K V
  | 0 => m
  | n + 1 => load (before p m f n) f (attempt (p n) (before p m f n)).missing

theorem agrees_before (p : Nat → Prog K V O) {m : Mem K V} {f : Full K V} (h : Agrees m f) (n : Nat) :
    Agrees (before p m f n) f := by
  induction n with
  | zero => exact h
  | succ n ih => exact agrees_load ih _

/-- **The attempt that counts does what the function does if everything is in memory.** -/
theorem call_correct (p : Nat → Prog K V O) {m : Mem K V} {f : Full K V} (h : Agrees m f) (n : Nat)
    (hn : (attempt (p n) (before p m f n)).missing = []) :
    (attempt (p n) (before p m f n)).out = (run (p n) f).1 ∧
      Agrees (attempt (p n) (before p m f n)).mem (run (p n) f).2 :=
  right (p n) (agrees_before p h n) hn

/-- How often it reads if everything is in memory. -/
noncomputable def reads : Prog K V O → Full K V → Nat
  | .done, _ => 0
  | .send _ next, f => reads next f
  | .write k v next, f => reads next (set f k v)
  | .read keys next, f => reads (next (some (view keys f))) f + 1

/-- The first `n` of these reads find what they need. -/
def Ready : Prog K V O → Nat → Mem K V → Full K V → Prop
  | .done, _, _, _ => True
  | .send _ next, n, m, f => Ready next n m f
  | .write k v next, n, m, f => Ready next n (set m k (some v)) (set f k v)
  | .read _ _, 0, _, _ => True
  | .read keys next, n + 1, m, f => Loaded keys m ∧ Ready (next (some (view keys f))) n m f

theorem ready_zero (p : Prog K V O) : ∀ (m : Mem K V) (f : Full K V), Ready p 0 m f := by
  induction p with
  | done => intros; trivial
  | send o next ih => intro m f; exact ih m f
  | write k v next ih => intro m f; exact ih _ _
  | read keys next ih => intros; trivial

theorem ready_all (p : Prog K V O) : ∀ {m : Mem K V} {f : Full K V}, Agrees m f → Ready p (reads p f) m f →
    (attempt p m).missing = [] := by
  induction p with
  | done => intros; rfl
  | send o next ih => intro m f h hr; exact ih h hr
  | write k v next ih => intro m f h hr; exact ih (agrees_set h k v) hr
  | read keys next ih =>
    intro m f h hr
    obtain ⟨hl, hr⟩ := hr
    unfold attempt
    simp only [hl, ite_true]
    rw [view_eq h hl]
    exact ih _ h hr

theorem loaded_load {keys : K → Prop} {m : Mem K V} (f : Full K V) (missing : List (K → Prop))
    (hl : Loaded keys m) : Loaded keys (load m f missing) := by
  intro k hk
  unfold load
  split
  · simp
  · exact hl k hk

theorem set_load (m : Mem K V) (f : Full K V) (missing : List (K → Prop)) (k : K) (v : Option V) :
    set (load m f missing) k (some v) = load (set m k (some v)) (set f k v) missing := by
  funext j
  unfold set load
  by_cases hj : j = k <;> simp [hj]

/-- After loading, one more read finds what it needs. -/
theorem ready_more (p : Prog K V O) : ∀ {n : Nat} {m : Mem K V} {f : Full K V}, Agrees m f → Ready p n m f →
    (attempt p m).missing ≠ [] → Ready p (n + 1) (load m f (attempt p m).missing) f := by
  induction p with
  | done => intros; trivial
  | send o next ih => intro n m f h hr hm; exact ih h hr hm
  | write k v next ih =>
    intro n m f h hr hm
    have := ih (agrees_set h k v) hr hm
    show Ready next (n + 1) (set (load m f _) k (some v)) (set f k v)
    rw [set_load]
    exact this
  | read keys next ih =>
    intro n m f h hr hm
    by_cases hl : Loaded keys m
    · have he : attempt (.read keys next) m = attempt (next (some (view keys f))) m := by
        rw [attempt, ite_eq_left hl, view_eq h hl]
      rw [he] at hm ⊢
      refine ⟨loaded_load f _ hl, ?_⟩
      cases n with
      | zero => exact ready_zero _ _ _
      | succ n => exact ih _ h hr.2 hm
    · cases n with
      | succ n => exact absurd hr.1 hl
      | zero =>
        refine ⟨?_, ready_zero _ _ _⟩
        intro k hk
        rw [attempt, ite_eq_right hl]
        unfold load
        by_cases hn : m k = none
        · rw [ite_eq_left ⟨hn, keys, List.mem_cons_self, hk⟩]; simp
        · rw [ite_eq_right (fun c => hn c.1)]; exact hn

/-- **Each call ends**, after at most as many repetitions as it reads. -/
theorem call_ends (p : Prog K V O) {m : Mem K V} {f : Full K V} (h : Agrees m f) :
    ∃ n ≤ reads p f, (attempt p (before (fun _ => p) m f n)).missing = [] := by
  have key : ∀ n, (∃ i ≤ n, (attempt p (before (fun _ => p) m f i)).missing = []) ∨
      Ready p n (before (fun _ => p) m f n) f := by
    intro n
    induction n with
    | zero => exact .inr (ready_zero _ _ _)
    | succ n ih =>
      rcases ih with ⟨i, hi, hm⟩ | hr
      · exact .inl ⟨i, Nat.le_succ_of_le hi, hm⟩
      · by_cases hm : (attempt p (before (fun _ => p) m f n)).missing = []
        · exact .inl ⟨n, Nat.le_succ n, hm⟩
        · exact .inr (ready_more p (agrees_before _ h n) hr hm)
  rcases key (reads p f) with hd | hr
  · exact hd
  · exact ⟨_, Nat.le_refl _, ready_all p (agrees_before _ h _) hr⟩

/-- Why the engine looks at what was missing, and not at what the function returns: one that ignores the error can
send something wrong. -/
theorem ignored_errors_are_wrong : ∃ (p : Prog Unit Unit Bool) (m : Mem Unit Unit) (f : Full Unit Unit),
    Agrees m f ∧ (attempt p m).out ≠ (run p f).1 := by
  refine ⟨.read (fun _ => True) (fun a => .send a.isSome .done), fun _ => none, fun _ => none, ?_, ?_⟩
  · intro k v h; cases h
  · have hl : ¬ Loaded (fun _ : Unit => True) (fun _ => none : Mem Unit Unit) := fun h => h () trivial rfl
    simp [attempt, run, hl]

end KStreams.Loading
