import KStreams.Network

/-!
# At least once, through any number of steps (L-1 to L-4)

Tasks write their results as soon as they have them, and the next step reads them at once. Only the input positions and the
state are committed together, as always. After a crash, the next owner goes on from there, and writes some results again.

Only one owner of a task sends at a time (`Lease.lean`). What is committed when, and that a new owner finds the right state, is proven in
`Task.lean` and `Wal.lean`, and nothing of it changes.
-/

namespace KStreams.AtLeastOnce

open KStreams

variable {K V M C : Type}

structure Task where
  /-- So many records of its input count as processed. -/
  committed : Nat
  /-- The owner has processed so many. -/
  pos : Nat
  /-- The number of the next result that it writes. The first one of all is 0, and each try gives them the same numbers. -/
  next : Nat

structure World (M C : Type) where
  /-- Each record with its task and number, unless it comes from outside. The numbers are only for the proof. -/
  log : C → List (Option (Nat × Nat) × M)
  task : Nat → Task
  external : C → List M

def World.initial : World M C := ⟨fun _ => [], fun _ => ⟨0, 0, 0⟩, fun _ => []⟩

def World.records (w : World M C) (c : C) : List M := (w.log c).map Prod.snd

section
variable [DecidableEq C] [Inhabited M] (N : Network K V M C)

/-- The results of a task for the first `n` records that are in its input. -/
def results (w : World M C) (i n : Nat) : List (C × M) :=
  outputFrom (N.processor i) (recordAt (w.records (N.source i))) 0 n

def World.put (w : World M C) (c : C) (e : Option (Nat × Nat) × M) : C → List (Option (Nat × Nat) × M) :=
  fun d => if d = c then w.log d ++ [e] else w.log d

def World.set (w : World M C) (i : Nat) (t : Task) : World M C := { w with task := update w.task i t }

/-- `careful` is false for the counterexample. -/
inductive Step (careful : Bool) : World M C → World M C → Prop
  | produce (w : World M C) (c : C) (m : M) :
    Step careful w
      { w with log := w.put c (none, m), external := fun d => if d = c then w.external d ++ [m] else w.external d }
  | process (w : World M C) (i : Nat) : i < N.tasks → (w.task i).pos < (w.records (N.source i)).length →
    Step careful w (w.set i { w.task i with pos := (w.task i).pos + 1 })
  /-- At any time. The next step can read it right away. -/
  | write (w : World M C) (i : Nat) (x : C × M) : i < N.tasks →
    (results N w i (w.task i).pos)[(w.task i).next]? = some x →
    Step careful w
      { w.set i { w.task i with next := (w.task i).next + 1 } with log := w.put x.1 (some (i, (w.task i).next), x.2) }
  /-- Only when all results have arrived. -/
  | commit (w : World M C) (i : Nat) : i < N.tasks →
    (careful = true → (w.task i).next = (results N w i (w.task i).pos).length) →
    Step careful w (w.set i { w.task i with committed := (w.task i).pos })
  /-- After a crash, or because the group has decided so. -/
  | takeover (w : World M C) (i : Nat) : i < N.tasks →
    Step careful w
      (w.set i { w.task i with pos := (w.task i).committed, next := (results N w i (w.task i).committed).length })

inductive Reachable (careful : Bool) : World M C → Prop
  | initial : Reachable careful World.initial
  | step {w w' : World M C} : Reachable careful w → Step N careful w w' → Reachable careful w'

end

/-! ## More input does not change earlier results -/

section
variable {R O : Type} {p : Processor K V R O} {f g : Nat → R}

theorem state_congr {n : Nat} (h : ∀ i, i < n → f i = g i) : state p f n = state p g n := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [state, ih fun i hi => h i (by omega), h n (by omega)]

theorem outputFrom_congr {n : Nat} (h : ∀ i, i < n → f i = g i) : outputFrom p f 0 n = outputFrom p g 0 n := by
  induction n with
  | zero => rfl
  | succ n ih =>
    simp only [outputFrom, ih fun i hi => h i (by omega), Nat.zero_add, h n (by omega),
      state_congr (p := p) fun i hi => h i (Nat.lt_succ_of_lt hi)]

theorem outputFrom_prefix {n k : Nat} (h : n ≤ k) : outputFrom p f 0 n <+: outputFrom p f 0 k := by
  induction k with
  | zero => have : n = 0 := by omega
            subst this; exact List.prefix_refl _
  | succ k ih =>
    by_cases e : n = k + 1
    · subst e; exact List.prefix_refl _
    · exact (ih (by omega)).trans (List.prefix_append _ _)
end

theorem prefix_get {α : Type} {a b : List α} (h : a <+: b) {n : Nat} {x : α} (hx : a[n]? = some x) : b[n]? = some x := by
  obtain ⟨t, rfl⟩ := h
  rw [List.getElem?_append_left (List.getElem?_eq_some_iff.mp hx).1, hx]

section
variable [DecidableEq C] [Inhabited M] {N : Network K V M C} {w w' : World M C}

omit [DecidableEq C] in
theorem results_prefix (i : Nat) {n k : Nat} (h : n ≤ k) : results N w i n <+: results N w i k := outputFrom_prefix h

omit [DecidableEq C] in
theorem results_grow (i : Nat) (h : w.records (N.source i) <+: w'.records (N.source i)) {n : Nat}
    (hn : n ≤ (w.records (N.source i)).length) : results N w' i n = results N w i n :=
  outputFrom_congr fun _ hk => (recordAt_prefix h (by omega)).symm

omit [Inhabited M] in
theorem records_put (w : World M C) (c d : C) (e : Option (Nat × Nat) × M) :
    w.records d <+: (w.put c e d).map Prod.snd := by
  unfold World.put World.records
  split
  · rw [List.map_append]; exact List.prefix_append _ _
  · exact List.prefix_refl _

theorem records_grow {careful : Bool} (h : Step N careful w w') (c : C) : w.records c <+: w'.records c := by
  cases h with
  | produce d m => exact records_put w d c _
  | write i x _ _ => exact records_put w x.1 c _
  | process | commit | takeover => exact List.prefix_refl _

/-- It is there, and behind it, only later results of this task follow. -/
def Settled (log : List (Option (Nat × Nat) × M)) (i n : Nat) (m : M) : Prop :=
  ∃ a b, log = a ++ (some (i, n), m) :: b ∧ ∀ e ∈ b, ∀ k, e.1 = some (i, k) → n < k

omit [Inhabited M] in
theorem Settled.put {i n : Nat} {m : M} {c d : C} {e : Option (Nat × Nat) × M} (h : Settled (w.log d) i n m)
    (he : ∀ k, e.1 = some (i, k) → n < k) : Settled (w.put c e d) i n m := by
  unfold World.put
  split
  · obtain ⟨a, b, hl, hb⟩ := h
    refine ⟨a, b ++ [e], by rw [hl]; simp, fun x hx => ?_⟩
    rcases List.mem_append.mp hx with hx | hx
    · exact hb x hx
    · rw [List.mem_singleton.mp hx]; exact he
  · exact h

structure Good (N : Network K V M C) (w : World M C) : Prop where
  order : ∀ i, (w.task i).committed ≤ (w.task i).pos ∧ (w.task i).pos ≤ (w.records (N.source i)).length ∧
    (results N w i (w.task i).committed).length ≤ (w.task i).next ∧
    (w.task i).next ≤ (results N w i (w.task i).pos).length
  /-- Nobody writes anything that is not a result. -/
  origin : ∀ c i n m, (some (i, n), m) ∈ w.log c → i < N.tasks ∧
    (results N w i (w.records (N.source i)).length)[n]? = some (c, m)
  outside : ∀ c m, (none, m) ∈ w.log c ↔ m ∈ w.external c
  settled : ∀ i n c m, n < (w.task i).next → (results N w i (w.task i).pos)[n]? = some (c, m) → Settled (w.log c) i n m

omit [DecidableEq C] in
/-- What stays the same when only the channels grow. -/
theorem Good.keep (g : Good N w) (h : ∀ c, w.records c <+: w'.records c) (i : Nat) :
    results N w' i (w.task i).pos = results N w i (w.task i).pos ∧
    results N w' i (w.task i).committed = results N w i (w.task i).committed ∧
    ∀ (n : Nat) (x : C × M), (results N w i (w.records (N.source i)).length)[n]? = some x →
      (results N w' i (w'.records (N.source i)).length)[n]? = some x := by
  have o := g.order i
  refine ⟨results_grow i (h _) o.2.1, results_grow i (h _) (by omega), fun n x hx => ?_⟩
  rw [← results_grow i (h _) (Nat.le_refl _)] at hx
  exact prefix_get (results_prefix i (h _).length_le) hx

omit [DecidableEq C] in
/-- A step that only changes one task, and nothing in the channels. -/
theorem Good.set (g : Good N w) (j : Nat) (t : Task)
    (order : t.committed ≤ t.pos ∧ t.pos ≤ (w.records (N.source j)).length ∧
      (results N w j t.committed).length ≤ t.next ∧ t.next ≤ (results N w j t.pos).length)
    (settled : ∀ n c m, n < t.next → (results N w j t.pos)[n]? = some (c, m) → Settled (w.log c) j n m) :
    Good N (w.set j t) := by
  refine ⟨fun i => ?_, g.origin, g.outside, fun i n c m => ?_⟩
  · show (update w.task j t i).committed ≤ (update w.task j t i).pos ∧
      (update w.task j t i).pos ≤ (w.records (N.source i)).length ∧
      (results N w i (update w.task j t i).committed).length ≤ (update w.task j t i).next ∧
      (update w.task j t i).next ≤ (results N w i (update w.task j t i).pos).length
    by_cases h : i = j
    · subst h; simp only [update_same]; exact order
    · simp only [update_other _ _ h]; exact g.order i
  · show n < (update w.task j t i).next → (results N w i (update w.task j t i).pos)[n]? = _ → _
    by_cases h : i = j
    · subst h; simp only [update_same]; exact settled n c m
    · simp only [update_other _ _ h]; exact g.settled i n c m

theorem good_step (g : Good N w) (h : Step N true w w') : Good N w' := by
  have grow := records_grow h
  cases h with
  | produce c m =>
    refine ⟨fun i => ?_, fun d i n x hx => ?_, fun d x => ?_, fun i n d x hn hx => ?_⟩
    · have k := g.keep grow i
      have o := g.order i
      have := (grow (N.source i)).length_le
      show _ ≤ _ ∧ _ ≤ _ ∧ (results N _ i (w.task i).committed).length ≤ _ ∧ _ ≤ (results N _ i (w.task i).pos).length
      rw [k.1, k.2.1]; exact ⟨o.1, Nat.le_trans o.2.1 this, o.2.2⟩
    · have old : (some (i, n), x) ∈ w.log d := by
        simp only [World.put] at hx; split at hx <;> simpa using hx
      have o := g.origin d i n x old
      exact ⟨o.1, (g.keep grow i).2.2 n _ o.2⟩
    · simp only [World.put]
      split
      · simp [g.outside d x]
      · exact g.outside d x
    · rw [show results N _ i (w.task i).pos = _ from (g.keep grow i).1] at hx
      exact (g.settled i n d x hn hx).put fun k hk => by cases hk
  | process i hi hl =>
    have o := g.order i
    refine g.set i _ ⟨by simp only; omega, by simp only; omega, o.2.2.1, ?_⟩ fun n c m hn hx => ?_
    · exact Nat.le_trans o.2.2.2 (results_prefix i (Nat.le_succ _)).length_le
    · refine g.settled i n c m hn ?_
      obtain ⟨t, ht⟩ := results_prefix (N := N) (w := w) i (Nat.le_succ (w.task i).pos)
      simp only at hx hn
      rw [← ht, List.getElem?_append_left (by omega)] at hx
      exact hx
  | commit i hi all =>
    have o := g.order i
    refine g.set i _ ⟨Nat.le_refl _, o.2.1, ?_, o.2.2.2⟩ (g.settled i)
    simp only [all rfl]; exact Nat.le_refl _
  | takeover i hi =>
    have o := g.order i
    refine g.set i _ ⟨Nat.le_refl _, by simp only; omega, Nat.le_refl _, Nat.le_refl _⟩ fun n c m hn hx => ?_
    exact g.settled i n c m (Nat.lt_of_lt_of_le hn o.2.2.1) (prefix_get (results_prefix i o.1) hx)
  | write i x hi hx =>
    have ho := g.order i
    have hlt := (List.getElem?_eq_some_iff.mp hx).1
    refine ⟨fun j => ?_, fun d j n m hm => ?_, fun d m => ?_, fun j n d m hn hm => ?_⟩
    · have k := g.keep grow j
      have o := g.order j
      have := (grow (N.source j)).length_le
      show (update w.task i _ j).committed ≤ (update w.task i _ j).pos ∧ _ ∧
        (results N _ j (update w.task i _ j).committed).length ≤ _ ∧ _ ≤ (results N _ j (update w.task i _ j).pos).length
      have same : (update w.task i { w.task i with next := (w.task i).next + 1 } j).committed = (w.task j).committed ∧
          (update w.task i { w.task i with next := (w.task i).next + 1 } j).pos = (w.task j).pos := by
        by_cases h : j = i
        · subst h; simp
        · simp [update_other _ _ h]
      rw [same.1, same.2, k.1, k.2.1]
      refine ⟨o.1, Nat.le_trans (Nat.le_of_eq same.2) (Nat.le_trans o.2.1 this), ?_⟩
      show _ ≤ (update w.task i _ j).next ∧ (update w.task i _ j).next ≤ _
      by_cases h : j = i
      · subst h; simp only [update_same]; omega
      · simp only [update_other _ _ h]; exact o.2.2
    · have old : (some (j, n), m) ∈ w.log d ∨ (d = x.1 ∧ j = i ∧ n = (w.task i).next ∧ m = x.2) := by
        simp only [World.put] at hm
        split at hm
        · rename_i hd
          rcases List.mem_append.mp hm with hm | hm
          · exact .inl hm
          · have := List.mem_singleton.mp hm
            simp only [Prod.mk.injEq, Option.some.injEq] at this
            exact .inr ⟨hd, this.1.1, this.1.2, this.2⟩
        · exact .inl hm
      rcases old with old | ⟨rfl, rfl, rfl, rfl⟩
      · have o := g.origin d j n m old
        exact ⟨o.1, (g.keep grow j).2.2 n _ o.2⟩
      · exact ⟨hi, (g.keep grow j).2.2 _ _ (prefix_get (results_prefix j ho.2.1) hx)⟩
    · show (none, m) ∈ w.put x.1 _ d ↔ m ∈ w.external d
      simp only [World.put]
      split
      · simp [g.outside d m]
      · exact g.outside d m
    · have pos : (update w.task i { w.task i with next := (w.task i).next + 1 } j).pos = (w.task j).pos := by
        by_cases h : j = i
        · subst h; simp
        · simp [update_other _ _ h]
      have old : (results N w j (w.task j).pos)[n]? = some (d, m) := by
        rw [← (g.keep grow j).1, ← pos]; exact hm
      show Settled (w.put x.1 _ d) j n m
      have hn : n < (update w.task i { w.task i with next := (w.task i).next + 1 } j).next := hn
      by_cases h : j = i
      · subst h
        simp only [update_same] at hn
        by_cases last : n = (w.task j).next
        · subst last
          rw [hx] at old; cases old
          exact ⟨w.log d, [], by simp [World.put], by simp⟩
        · exact (g.settled j n d m (by omega) old).put fun k hk => by
            simp only [Option.some.injEq, Prod.mk.injEq] at hk; omega
      · rw [update_other _ _ h] at hn
        exact (g.settled j n d m hn old).put fun k hk => by
          simp only [Option.some.injEq, Prod.mk.injEq] at hk; exact absurd hk.1.symm h

theorem good (h : Reachable N true w) : Good N w := by
  induction h with
  | initial =>
    refine ⟨fun i => ⟨Nat.le_refl _, Nat.zero_le _, Nat.le_refl _, Nat.le_refl _⟩, fun c i n m h => by simp [World.initial] at h,
      fun c m => by simp [World.initial], fun i n c m h => by simp [World.initial] at h⟩
  | step _ s ih => exact good_step ih s

/-! ## What readers get -/

omit [Inhabited M] in
/-- What is settled is there in the right order. -/
theorem settled_sublist {i : Nat} {c : C} {out : List (C × M)} (k : Nat) :
    ∀ log : List (Option (Nat × Nat) × M), (∀ n m, n < k → out[n]? = some (c, m) → Settled log i n m) →
      (sent c (out.take k)).Sublist (log.map Prod.snd) := by
  induction k with
  | zero => intro log _; simp
  | succ k ih =>
    intro log h
    rw [List.take_add_one, sent_append]
    cases e : out[k]? with
    | none => simpa using ih log fun n m hn => h n m (by omega)
    | some x =>
      obtain ⟨d, m⟩ := x
      by_cases hd : d = c
      · subst hd
        obtain ⟨a, b, hl, hb⟩ := h k m (by omega) e
        have before : (sent d (out.take k)).Sublist (a.map Prod.snd) := by
          refine ih a fun n m' hn hm => ?_
          obtain ⟨a', b', hl', hb'⟩ := h n m' (by omega) hm
          rw [hl] at hl'
          rcases List.append_eq_append_iff.mp hl' with ⟨t, h1, h2⟩ | ⟨t, h1, h2⟩
          · -- It would be behind the later one.
            cases t with
            | nil => simp only [List.nil_append, List.cons.injEq, Prod.mk.injEq, Option.some.injEq] at h2; omega
            | cons y t =>
              simp only [List.cons_append, List.cons.injEq] at h2
              have := hb (some (i, n), m') (by rw [h2.2]; simp) n rfl
              omega
          · cases t with
            | nil => simp only [List.nil_append, List.cons.injEq, Prod.mk.injEq, Option.some.injEq] at h2; omega
            | cons y t =>
              simp only [List.cons_append, List.cons.injEq] at h2
              exact ⟨a', t, by rw [h1, h2.1], fun e he => hb' e (by rw [h2.2]; simp [he])⟩
        have one : sent d [(d, m)] = [m] := by simp [sent]
        rw [hl, Option.toList_some, one, List.map_append, List.map_cons]
        exact before.append (List.Sublist.cons_cons _ (List.nil_sublist _))
      · have none : sent c [(d, m)] = [] := by simp [sent, hd]
        simpa [none] using ih log fun n m hn => h n m (by omega)

/-- **Nothing gets lost.** Every committed result is in its topic, and they are in the right order there. -/
theorem nothing_lost (h : Reachable N true w) (i : Nat) (c : C) :
    (sent c (results N w i (w.task i).committed)).Sublist (w.records c) := by
  have g := good h
  have o := g.order i
  have s := settled_sublist (c := c) (i := i) (out := results N w i (w.task i).committed)
    (results N w i (w.task i).committed).length (w.log c) fun n m hn hm =>
      g.settled i n c m (by omega) (prefix_get (results_prefix i o.1) hm)
  rw [List.take_length] at s; exact s

/-- **The last value of a key is never an old one.** Whatever has crashed: if the task has written a result, the last record with
the same key in the topic is this one or a later one. -/
theorem last_value_is_right {Key : Type} (key : M → Key) (h : Reachable N true w) {i : Nat} {c : C}
    {a b : List (Option (Nat × Nat) × M)} {k : Nat} {last : M} (hl : w.log c = a ++ (some (i, k), last) :: b)
    (hb : ∀ e ∈ b, key e.2 ≠ key last) {n : Nat} {m : M} (hn : n < (w.task i).next)
    (hm : (results N w i (w.task i).pos)[n]? = some (c, m)) (same : key m = key last) : n ≤ k := by
  obtain ⟨a', b', hl', hb'⟩ := (good h).settled i n c m hn hm
  rw [hl] at hl'
  rcases List.append_eq_append_iff.mp hl' with ⟨t, h1, h2⟩ | ⟨t, h1, h2⟩
  · cases t with
    | nil => simp only [List.nil_append, List.cons.injEq, Prod.mk.injEq, Option.some.injEq] at h2; omega
    | cons y t =>
      simp only [List.cons_append, List.cons.injEq] at h2
      exact absurd same (hb (some (i, n), m) (by rw [h2.2]; simp))
  · cases t with
    | nil => simp only [List.nil_append, List.cons.injEq, Prod.mk.injEq, Option.some.injEq] at h2; omega
    | cons y t =>
      simp only [List.cons_append, List.cons.injEq] at h2
      exact Nat.le_of_lt (hb' (some (i, k), last) (by rw [h2.2]; simp) k rfl)

/-! ## The whole topology -/

/-- Everything is processed, and every result is written. -/
def Drained (N : Network K V M C) (w : World M C) : Prop :=
  ∀ i, i < N.tasks → (w.task i).pos = (w.records (N.source i)).length ∧
    (w.task i).next = (results N w i (w.task i).pos).length

omit [Inhabited M] in
theorem mem_sent_iff {c : C} {l : List (C × M)} {m : M} : m ∈ sent c l ↔ (c, m) ∈ l := by
  refine ⟨mem_sent, fun h => ?_⟩
  simp only [sent, List.mem_filterMap]
  exact ⟨(c, m), h, by simp⟩

omit [DecidableEq C] in
theorem results_flatMap {g : M → List (C × M)} {i : Nat} (hg : ∀ t m, ((N.processor i).step t m).2 = g m) :
    results N w i (w.records (N.source i)).length = (w.records (N.source i)).flatMap g :=
  outputFrom_flatMap hg _

/-- **In the end, each topic has the records that it has to have, and no others**, however many steps there are and whatever has
crashed. Only how often a record is there is not known: at least once.

This is for steps whose results depend on the record only, as in `drained_content`. What sums do with it, see
`totals_can_be_too_high`. -/
theorem same_records (h : Reachable N true w) (hd : Drained N w) {up : Nat → Prop} {c : C}
    (hup : ∀ i j, i < N.tasks → j < N.tasks → up j → (N.processor i).Writes (N.source j) → up i)
    (hc : ∀ i, i < N.tasks → (N.processor i).Writes c → up i) {g : Nat → M → List (C × M)}
    (hg : ∀ i, i < N.tasks → up i → ∀ t m, ((N.processor i).step t m).2 = g i m)
    (hno : ∀ i, ¬ up i → ∀ m, g i m = []) (m : M) :
    m ∈ w.records c ↔ m ∈ expected N g w.external N.tasks c := by
  have good := good h
  have writes : ∀ {i n : Nat} {d : C} {x : M}, i < N.tasks → (results N w i (w.records (N.source i)).length)[n]? = some (d, x) →
      (N.processor i).Writes d := by
    intro i n d x _ hx
    exact ⟨(d, x), .inl (outputFrom_writes (List.mem_of_getElem? hx)), rfl⟩
  -- What the first `n` tasks have written, or somebody outside.
  let early := fun (n : Nat) (d : C) (x : M) => (none, x) ∈ w.log d ∨ ∃ i k, i < n ∧ (some (i, k), x) ∈ w.log d
  have key : ∀ n, n ≤ N.tasks → ∀ d, (∀ i, i < N.tasks → (N.processor i).Writes d → up i) → ∀ x,
      early n d x ↔ x ∈ expected N g w.external n d := by
    intro n
    induction n with
    | zero => intro _ d _ x; simp [early, expected, good.outside d x]
    | succ n ih =>
      intro hn d hd' x
      have ih := ih (Nat.le_of_succ_le hn)
      have split : early (n + 1) d x ↔ early n d x ∨ ∃ k, (some (n, k), x) ∈ w.log d := by
        constructor
        · rintro (h | ⟨i, k, hi, h⟩)
          · exact .inl (.inl h)
          · by_cases e : i = n
            · subst e; exact .inr ⟨k, h⟩
            · exact .inl (.inr ⟨i, k, by omega, h⟩)
        · rintro ((h | ⟨i, k, hi, h⟩) | ⟨k, h⟩)
          · exact .inl h
          · exact .inr ⟨i, k, by omega, h⟩
          · exact .inr ⟨n, k, by omega, h⟩
      rw [split, expected, List.mem_append, ih d hd' x, mem_sent_iff]
      refine or_congr Iff.rfl ?_
      by_cases hu : up n
      · have source := ih (N.source n) fun i hi hw => hup i n hi hn hu hw
        have all : ∀ y, y ∈ w.records (N.source n) ↔ y ∈ expected N g w.external n (N.source n) := by
          intro y
          rw [← source y]
          simp only [World.records, List.mem_map, Prod.exists, exists_eq_right, early]
          constructor
          · rintro ⟨o, ho⟩
            cases o with
            | none => exact .inl ho
            | some o =>
              have r := good.origin _ o.1 o.2 y ho
              exact .inr ⟨o.1, o.2, N.acyclic o.1 n r.1 hn (writes r.1 r.2), ho⟩
          · rintro (h | ⟨i, k, _, h⟩)
            · exact ⟨_, h⟩
            · exact ⟨_, h⟩
        have mem : (d, x) ∈ (expected N g w.external n (N.source n)).flatMap (g n) ↔
            (d, x) ∈ results N w n (w.records (N.source n)).length := by
          rw [results_flatMap (hg n hn hu)]
          simp only [List.mem_flatMap, all]
        rw [mem]
        constructor
        · rintro ⟨k, hk⟩
          exact List.mem_of_getElem? (good.origin d n k x hk).2
        · intro hx
          obtain ⟨k, hk⟩ := List.getElem?_of_mem hx
          have done := hd n hn
          rw [← done.1] at hk
          obtain ⟨a, b, hl, -⟩ := good.settled n k d x (by rw [done.2]; exact (List.getElem?_eq_some_iff.mp hk).1) hk
          exact ⟨k, by rw [hl]; simp⟩
      · constructor
        · rintro ⟨k, hk⟩
          have r := good.origin d n k x hk
          exact absurd (hd' n hn (writes r.1 r.2)) hu
        · intro hx
          obtain ⟨y, -, hy⟩ := List.mem_flatMap.mp hx
          rw [hno n hu y] at hy; cases hy
  rw [← key N.tasks (Nat.le_refl _) c hc m]
  simp only [World.records, List.mem_map, Prod.exists, exists_eq_right, early]
  constructor
  · rintro ⟨o, ho⟩
    cases o with
    | none => exact .inl ho
    | some o => exact .inr ⟨o.1, o.2, (good.origin _ o.1 o.2 m ho).1, ho⟩
  · rintro (h | ⟨i, k, _, h⟩)
    · exact ⟨_, h⟩
    · exact ⟨_, h⟩

/-! ## No dead ends -/

/-- Any number of steps, with nothing new from outside. -/
inductive Steps (N : Network K V M C) : World M C → World M C → Prop
  | refl (w : World M C) : Steps N w w
  | head {w w' w'' : World M C} : Step N true w w' → w'.external = w.external → Steps N w' w'' → Steps N w w''

theorem Steps.trans {w w' w'' : World M C} (h : Steps N w w') (h' : Steps N w' w'') : Steps N w w'' := by
  induction h with
  | refl => exact h'
  | head s e _ ih => exact .head s e (ih h')

theorem Steps.reachable {w w' : World M C} (h : Steps N w w') (r : Reachable N true w) : Reachable N true w' := by
  induction h with
  | refl => exact r
  | head s _ _ ih => exact ih (r.step s)

theorem Steps.external {w w' : World M C} (h : Steps N w w') : w'.external = w.external := by
  induction h with
  | refl => rfl
  | head _ e _ ih => rw [ih, e]

/-- Task `i` processes what is there. -/
theorem process_all {i : Nat} (hi : i < N.tasks) (d : Nat) : ∀ w : World M C,
    (w.task i).pos + d = (w.records (N.source i)).length →
    ∃ w', Steps N w w' ∧ w'.log = w.log ∧ (∀ j, j ≠ i → w'.task j = w.task j) ∧
      (w'.task i).pos = (w.records (N.source i)).length := by
  induction d with
  | zero => exact fun w h => ⟨w, .refl w, rfl, fun _ _ => rfl, h⟩
  | succ d ih =>
    intro w h
    obtain ⟨w', s, l, o, p⟩ := ih (w.set i { w.task i with pos := (w.task i).pos + 1 }) (by
      show (update w.task i _ i).pos + d = (w.records (N.source i)).length
      rw [update_same]; simp only; omega)
    refine ⟨w', .head (.process w i hi (by omega)) rfl s, l, fun j hj => ?_, p⟩
    rw [o j hj]; exact update_other _ _ hj

/-- Task `i` writes all its results. -/
theorem write_all {i : Nat} (hi : i < N.tasks) (d : Nat) : ∀ w : World M C, Reachable N true w →
    (w.task i).next + d = (results N w i (w.task i).pos).length →
    ∃ w', Steps N w w' ∧ (∀ c, ¬(N.processor i).Writes c → w'.log c = w.log c) ∧ (∀ j, j ≠ i → w'.task j = w.task j) ∧
      (w'.task i).pos = (w.task i).pos ∧ (w'.task i).next = (results N w' i (w'.task i).pos).length := by
  have own : ¬(N.processor i).Writes (N.source i) := fun h => Nat.lt_irrefl _ (N.acyclic i i hi hi h)
  induction d with
  | zero => exact fun w _ h => ⟨w, .refl w, fun _ _ => rfl, fun _ _ => rfl, rfl, h⟩
  | succ d ih =>
    intro w r h
    have hx := List.getElem?_eq_getElem (l := results N w i (w.task i).pos) (i := (w.task i).next) (by omega)
    generalize (results N w i (w.task i).pos)[(w.task i).next]'(by omega) = x at hx
    have to : (N.processor i).Writes x.1 := ⟨x, .inl (outputFrom_writes (List.mem_of_getElem? hx)), rfl⟩
    have s := Step.write (N := N) (careful := true) w i x hi hx
    have same : ∀ c, ¬(N.processor i).Writes c → w.put x.1 (some (i, (w.task i).next), x.2) c = w.log c := by
      intro c hc
      unfold World.put
      rw [ite_eq_right fun e => hc (by rw [e]; exact to)]
    obtain ⟨w', s', l, o, p, n⟩ := ih _ (r.step s) (by
      show (update w.task i _ i).next + d = (outputFrom (N.processor i)
        (recordAt ((w.put x.1 (some (i, (w.task i).next), x.2) (N.source i)).map Prod.snd)) 0 (update w.task i _ i).pos).length
      rw [update_same, same _ own]
      show (w.task i).next + 1 + d = (results N w i (w.task i).pos).length
      omega)
    refine ⟨w', .head s rfl s', fun c hc => (l c hc).trans (same c hc), fun j hj => ?_, p.trans ?_, n⟩
    · rw [o j hj]; exact update_other _ _ hj
    · show (update w.task i _ i).pos = _
      rw [update_same]

/-- **There are no dead ends.** Whatever has happened, everything can be processed, and committed. -/
theorem can_finish (h : Reachable N true w) :
    ∃ w', Steps N w w' ∧ Drained N w' ∧ ∀ i, i < N.tasks → (w'.task i).committed = (w'.task i).pos := by
  -- One task after the other, in the order of the topology.
  have : ∀ k, k ≤ N.tasks → ∃ w', Steps N w w' ∧ ∀ i, i < k → (w'.task i).pos = (w'.records (N.source i)).length ∧
      (w'.task i).next = (results N w' i (w'.task i).pos).length ∧ (w'.task i).committed = (w'.task i).pos := by
    intro k
    induction k with
    | zero => exact fun _ => ⟨w, .refl w, fun i hi => absurd hi (Nat.not_lt_zero i)⟩
    | succ k ih =>
      intro hk
      obtain ⟨w1, s1, d1⟩ := ih (Nat.le_of_succ_le hk)
      have r1 := s1.reachable h
      have o1 := (good r1).order k
      obtain ⟨w2, s2, l2, t2, p2⟩ := process_all hk ((w1.records (N.source k)).length - (w1.task k).pos) w1 (by omega)
      have r2 := s2.reachable r1
      have o2 := (good r2).order k
      obtain ⟨w3, s3, l3, t3, p3, n3⟩ := write_all hk ((results N w2 k (w2.task k).pos).length - (w2.task k).next) w2 r2
        (by omega)
      have quiet : ∀ i, i ≤ k → w3.records (N.source i) = w1.records (N.source i) := by
        intro i hi
        unfold World.records
        rw [l3 _ fun hw => by have := N.acyclic k i hk (by omega) hw; omega, l2]
      refine ⟨_, s1.trans (s2.trans (s3.trans (.head (.commit w3 k hk fun _ => n3) rfl (.refl _)))), fun i hi => ?_⟩
      show (update w3.task k _ i).pos = (w3.records (N.source i)).length ∧
        (update w3.task k _ i).next = (results N w3 i (update w3.task k _ i).pos).length ∧
        (update w3.task k _ i).committed = (update w3.task k _ i).pos
      by_cases e : i = k
      · subst e
        rw [update_same]
        exact ⟨by rw [quiet i (Nat.le_refl _)]; exact p3.trans p2, n3, rfl⟩
      · rw [update_other _ _ e, t3 i e, t2 i e, quiet i (by omega)]
        have d := d1 i (by omega)
        refine ⟨d.1, ?_, d.2.2⟩
        rw [d.2.1]; unfold results; rw [quiet i (by omega)]
  obtain ⟨w', s, d⟩ := this N.tasks (Nat.le_refl _)
  exact ⟨w', s, fun i hi => ⟨(d i hi).1, (d i hi).2.1⟩, fun i hi => (d i hi).2.2⟩

end

/-! ## What is lost without exactly once -/

/-- Task 0 passes everything on, from channel 0 to 1. Task 1 adds it up, and writes the total to channel 2. -/
def adding : Network Unit Nat Nat Nat where
  tasks := 2
  source i := i
  processor i :=
    { step := fun t m =>
        if i = 0 then (Changes.none, [(1, m)]) else (fun _ => some (some ((t ()).getD 0 + m)), [(2, (t ()).getD 0 + m)])
      flush := fun _ _ => [] }
  acyclic := by
    rintro i j hi hj ⟨x, h | ⟨_, _, h⟩, e⟩
    · obtain ⟨t, m, h⟩ := h
      have h : x ∈ (if i = 0 then ((Changes.none : Changes Unit Nat), [(1, m)])
        else (fun _ => some (some ((t ()).getD 0 + m)), [(2, (t ()).getD 0 + m)])).2 := h
      by_cases zero : i = 0
      · rw [ite_eq_left zero] at h
        have h := List.mem_singleton.mp h
        subst h; have e : 1 = j := e; omega
      · rw [ite_eq_right zero] at h
        have h := List.mem_singleton.mp h
        subst h; have e : 2 = j := e; omega
    · cases h

/-- **Totals can be too high, and stay so.** One record with a 5. The first task crashes after it has written its result, and
before its commit. All is well with the tasks, everything is processed and committed, and the total is 10. -/
theorem totals_can_be_too_high : ∃ w, Reachable adding true w ∧ Drained adding w ∧
    w.external 0 = [5] ∧ (∀ i, i < 2 → (w.task i).committed = (w.task i).pos) ∧ w.records 2 = [5, 10] := by
  have h := Reachable.initial (N := adding) (careful := true)
  have h := h.step (.produce _ 0 5)
  have h := h.step (.process _ 0 (by decide) (by decide))
  have h := h.step (.write _ 0 (1, 5) (by decide) rfl)
  have h := h.step (.takeover _ 0 (by decide))
  have h := h.step (.process _ 0 (by decide) (by decide))
  have h := h.step (.write _ 0 (1, 5) (by decide) rfl)
  have h := h.step (.commit _ 0 (by decide) fun _ => rfl)
  have h := h.step (.process _ 1 (by decide) (by decide))
  have h := h.step (.process _ 1 (by decide) (by decide))
  have h := h.step (.write _ 1 (2, 5) (by decide) rfl)
  have h := h.step (.write _ 1 (2, 10) (by decide) rfl)
  have h := h.step (.commit _ 1 (by decide) fun _ => rfl)
  refine ⟨_, h, fun i hi => ?_, rfl, fun i hi => ?_, rfl⟩ <;>
    (have : i = 0 ∨ i = 1 := by have hi : i < 2 := hi; omega
     rcases this with rfl | rfl) <;> first | rfl | exact ⟨rfl, rfl⟩

/-- **Whoever commits before the results have arrived loses them.** -/
theorem too_early_commit_loses : ∃ w, Reachable adding false w ∧ (w.task 0).committed = 1 ∧
    (w.task 0).next = (results adding w 0 (w.task 0).pos).length ∧ w.external 0 = [5] ∧ w.records 1 = [] := by
  have h := Reachable.initial (N := adding) (careful := false)
  have h := h.step (.produce _ 0 5)
  have h := h.step (.process _ 0 (by decide) (by decide))
  have h := h.step (.commit _ 0 (by decide) fun e => by cases e)
  have h := h.step (.takeover _ 0 (by decide))
  exact ⟨_, h, rfl, rfl, rfl, rfl⟩

end KStreams.AtLeastOnce
