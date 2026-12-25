import KStreams.Aggregate

/-!
# Results that are sent on

`aggregate(..).to(topic, emit)` writes the current value of a key after each change, or once per checkpoint.
How many records that are depends on where the checkpoints were. But who reads the topic as a table, like a
sink with one row per key, always ends up with the same table: the state of the aggregation.
-/

namespace KStreams

variable {K V M C : Type} [DecidableEq K]

/-- Reads records as a table: the last one of each key counts. `kv` is key and value of a record. -/
def follow {O : Type} (kv : O → K × Option V) (t : Table K V) (l : List O) : Table K V :=
  l.foldl (fun t o k => if (kv o).1 = k then (kv o).2 else t k) t

section
variable {R O : Type} {kv : O → K × Option V}

/-- Only finitely many keys changed. -/
def Changes.Finite (d : Changes K V) : Prop := ∃ l : List K, ∀ k, d k ≠ Option.none → k ∈ l

omit [DecidableEq K] in
theorem changesFrom_finite {p : Processor K V R O} (h : ∀ t r, Changes.Finite (p.step t r).1) (input : Nat → R)
    (a d : Nat) : Changes.Finite (changesFrom p input a d) := by
  induction d with
  | zero => exact ⟨[], fun _ h => absurd rfl h⟩
  | succ d ih =>
    obtain ⟨l, hl⟩ := ih
    obtain ⟨l', hl'⟩ := h (state p input (a + d)) (input (a + d))
    refine ⟨l ++ l', fun k hk => List.mem_append.mpr ?_⟩
    by_cases h0 : (p.step (state p input (a + d)) (input (a + d))).1 k = none
    · refine .inl (hl k ?_)
      rwa [changesFrom, Changes.andThen, h0, Option.none_or] at hk
    · exact .inr (hl' k h0)

/-- `Emit::EveryChange`: each record writes what it changes. -/
def Processor.EmitsEveryChange (p : Processor K V R O) (kv : O → K × Option V) : Prop :=
  (∀ t r, follow kv t (p.step t r).2 = t.apply (p.step t r).1) ∧ ∀ t d, p.flush t d = []

/-- `Emit::OnCheckpoint`: a checkpoint writes the current value of each key that changed, in any order. -/
def Processor.EmitsOnCheckpoint (p : Processor K V R O) (kv : O → K × Option V) : Prop :=
  (∀ t r, (p.step t r).2 = [] ∧ Changes.Finite (p.step t r).1) ∧
  (∀ t d, ∀ o ∈ p.flush t d, (kv o).2 = t (kv o).1) ∧
  ∀ t d, Changes.Finite d → ∀ k, d k ≠ none → ∃ o ∈ p.flush t d, (kv o).1 = k

def Processor.Emits (p : Processor K V R O) (kv : O → K × Option V) : Prop :=
  p.EmitsEveryChange kv ∨ p.EmitsOnCheckpoint kv

theorem follow_append (t : Table K V) (a b : List O) :
    follow kv t (a ++ b) = follow kv (follow kv t a) b := List.foldl_append ..

/-- Records with the values of `t` lead to `t` for all keys that are among them. -/
theorem follow_values {t : Table K V} {l : List O} (h : ∀ o ∈ l, (kv o).2 = t (kv o).1) (k : K) :
    ∀ t0 : Table K V, (t0 k = t k ∨ ∃ o ∈ l, (kv o).1 = k) → follow kv t0 l k = t k := by
  induction l with
  | nil => intro t0 h0; rcases h0 with h0 | ⟨o, ho, -⟩
           · exact h0
           · cases ho
  | cons x l ih =>
    intro t0 h0
    refine ih (fun o ho => h o (List.mem_cons_of_mem _ ho)) _ ?_
    by_cases hx : (kv x).1 = k
    · left
      show (if _ then _ else _) = _
      rw [ite_eq_left hx, h x (List.mem_cons_self ..), hx]
    · rcases h0 with h0 | ⟨o, ho, hk⟩
      · left
        show (if _ then _ else _) = _
        rw [ite_eq_right hx, h0]
      · rcases List.mem_cons.mp ho with rfl | ho
        · exact absurd hk hx
        · exact .inr ⟨o, ho, hk⟩

theorem follow_segment {p : Processor K V R O} (h : p.Emits kv) (input : Nat → R) (a d : Nat) :
    follow kv (state p input a) (segment p input a d) = state p input (a + d) := by
  rcases h with ⟨h1, h2⟩ | ⟨h1, h2, h3⟩
  · rw [segment, h2, List.append_nil]
    induction d with
    | zero => rfl
    | succ d ih => rw [outputFrom, follow_append, ih, h1]; rfl
  · have : outputFrom p input a d = [] := by
      induction d with
      | zero => rfl
      | succ d ih => rw [outputFrom, ih, (h1 _ _).1]; rfl
    rw [segment, this, List.nil_append]
    funext k
    refine follow_values (h2 _ _) k _ ?_
    cases hk : changesFrom p input a d k with
    | none => left; rw [state_add, Table.apply, hk]; rfl
    | some v => exact .inr (h3 _ _ (changesFrom_finite (fun t r => (h1 t r).2) ..) k (by rw [hk]; exact Option.some_ne_none v))

/-- **The committed output, read as a table, is the state** at the committed offset. Wherever the
checkpoints were, and whatever crashed. -/
theorem output_is_changelog {p : Processor K V R O} {input : Nat → R} {n : Nat} {s : Sys K V O}
    (h : Reachable p input n s) (he : p.Emits kv) :
    follow kv (fun _ => none) s.output = state p input s.offset := by
  obtain ⟨h1, h2⟩ := output_correct h
  rw [h1, h2]
  generalize s.history = sizes
  induction sizes with
  | nil => rfl
  | cons d ds ih =>
    rw [outputOf, follow_append, ih, follow_segment he, List.sum_cons, Nat.add_comm]

/-- For a key, only its own records matter. -/
theorem follow_filter (k : K) (l : List O) : ∀ t t0 : Table K V, t k = t0 k →
    follow kv t l k = follow kv t0 (l.filter fun o => decide ((kv o).1 = k)) k := by
  induction l with
  | nil => exact fun _ _ h => h
  | cons x l ih =>
    intro t t0 h
    by_cases hx : (kv x).1 = k
    · rw [List.filter_cons_of_pos (by simpa using hx)]
      refine ih _ _ ?_
      show (if _ then _ else _) = (if _ then _ else _)
      rw [ite_eq_left hx, ite_eq_left hx]
    · rw [List.filter_cons_of_neg (by simpa using hx)]
      refine ih _ _ ?_
      show (if _ then _ else _) = _
      rw [ite_eq_right hx, h]
end

/-! ## In the topology -/

section
variable [DecidableEq C] [Inhabited M] {N : Network K V M C} {w : World K V M C}

omit [DecidableEq K] in
/-- If only one task writes certain records to a channel, they are in there in the order in which that
task wrote them. -/
theorem records_of_one_writer (h : WorldReachable N w) {c : C} {j : Nat} {q : M → Bool}
    (hext : ∀ m ∈ w.external c, q m = false)
    (hone : ∀ i, i < N.tasks → i ≠ j → ∀ x ∈ (w.task i).output, x.1 = c → q x.2 = false) :
    (w.log c).filter q = (sent c (w.task j).output).filter q := by
  have empty : ∀ l : List M, (∀ m ∈ l, q m = false) → l.filter q = [] := by
    intro l hl
    rw [List.filter_eq_nil_iff]
    intro m hm he
    rw [hl m hm] at he; cases he
  induction h with
  | initial => rfl
  | @step w w' hr hs ih =>
    cases hs with
    | produce d m =>
      have hext' : ∀ m' ∈ (if c = d then w.external c ++ [m] else w.external c), q m' = false := hext
      show List.filter q (if c = d then w.log c ++ [m] else w.log c) = _
      by_cases hd : c = d
      · rw [ite_eq_left hd] at hext' ⊢
        rw [List.filter_append, empty [m] fun x hx => hext' x (List.mem_append_right _ hx),
          List.append_nil]
        exact ih (fun x hx => hext' x (List.mem_append_left _ hx)) hone
      · rw [ite_eq_right hd] at hext' ⊢
        exact ih hext' hone
    | task i s hi hs' =>
      obtain ⟨more, hmore⟩ := output_grows hs'
      have hone' : ∀ i', i' < N.tasks → i' ≠ j → ∀ x ∈ (update w.task i s i').output,
          x.1 = c → q x.2 = false := hone
      have before := ih hext fun i' h1 h2 x hx => by
        refine hone' i' h1 h2 x ?_
        by_cases he : i' = i
        · subst he; rw [update_same, hmore]; exact List.mem_append_left _ hx
        · rw [update_other _ _ he]; exact hx
      show (w.log c ++ sent c (s.output.drop _)).filter q =
        (sent c (update w.task i s j).output).filter q
      rw [hmore, List.drop_left, List.filter_append, before]
      by_cases hij : i = j
      · subst hij
        rw [update_same, hmore, sent_append, List.filter_append]
      · rw [update_other _ _ (Ne.symm hij), empty (sent c more), List.append_nil]
        intro m hm
        refine hone' i hi hij (c, m) ?_ rfl
        rw [update_same, hmore]
        exact List.mem_append_right _ (mem_sent hm)

/-- **The results are right.** An aggregation sends its results to a topic, in either way. When everything
is processed, the topic read as a table has the total of all records of each key.

`c` is the partition of the key `k`: the task sends all results for the key there, and nobody else sends
any. `up` and `g` are as in `drained_content`. `Example` shows that all of these assumptions hold for an
actual topology. -/
theorem results_correct (h : WorldReachable N w) (hd : Drained N w) {j : Nat} (hj : j < N.tasks)
    {up : Nat → Prop}
    (hup : ∀ i j, i < N.tasks → j < N.tasks → up j → (N.processor i).Writes (N.source j) → up i)
    (hc : ∀ i, i < N.tasks → (N.processor i).Writes (N.source j) → up i) {g : Nat → M → List (C × M)}
    (hg : ∀ i, i < N.tasks → up i → ∀ t m, ((N.processor i).step t m).2 = g i m)
    (hf : ∀ i, i < N.tasks → up i → ∀ t d, (N.processor i).flush t d = [])
    (hno : ∀ i, ¬ up i → ∀ m, g i m = []) {key : M → Option K} {add : Option V → M → V}
    (ha : (N.processor j).Aggregates key add) (hadd : Commutes key add)
    {kv : M → K × Option V} (he : (N.processor j).Emits fun x => kv x.2) {c : C} {k : K}
    (hpart : ∀ x ∈ (w.task j).output, (kv x.2).1 = k → x.1 = c)
    (hext : ∀ m ∈ w.external c, (kv m).1 ≠ k)
    (hone : ∀ i, i < N.tasks → i ≠ j → ∀ x ∈ (w.task i).output, x.1 = c → (kv x.2).1 ≠ k) :
    follow kv (fun _ => none) (w.log c) k =
      total key add (expected N g w.external N.tasks (N.source j)) k := by
  rw [← drained_state h hd hj hup hc hg hf hno ha hadd, ← output_is_changelog (task_reachable_now h j) he,
    follow_filter k _ _ _ rfl, records_of_one_writer h (j := j) (q := fun m => decide ((kv m).1 = k))
      (fun m hm => decide_eq_false (hext m hm))
      (fun i h1 h2 x hx hc => decide_eq_false (hone i h1 h2 x hx hc))]
  have : ∀ (l : List (C × M)) (t : Table K V), (∀ x ∈ l, (kv x.2).1 = k → x.1 = c) →
      follow kv t ((sent c l).filter fun m => decide ((kv m).1 = k)) k =
        follow (fun x : C × M => kv x.2) t l k := by
    intro l
    induction l with
    | nil => exact fun _ _ => rfl
    | cons x l ih =>
      intro t hl
      have ih := fun t => ih t fun y hy => hl y (List.mem_cons_of_mem _ hy)
      by_cases hx : (kv x.2).1 = k
      · have hc := hl x (List.mem_cons_self ..) hx
        have : sent c (x :: l) = x.2 :: sent c l := by simp [sent, hc]
        rw [this, List.filter_cons_of_pos (by simpa using hx)]
        exact ih _
      · have : (sent c (x :: l)).filter (fun m => decide ((kv m).1 = k)) =
            (sent c l).filter fun m => decide ((kv m).1 = k) := by
          by_cases hc : x.1 = c
          · have : sent c (x :: l) = x.2 :: sent c l := by simp [sent, hc]
            rw [this, List.filter_cons_of_neg (by simpa using hx)]
          · have : sent c (x :: l) = sent c l := by simp [sent, hc]
            rw [this]
        rw [this, ih t]
        rw [follow_filter k l t _ rfl, follow_filter k (x :: l) t t rfl,
          List.filter_cons_of_neg (by simpa using hx)]
  exact this _ _ hpart
end

end KStreams
