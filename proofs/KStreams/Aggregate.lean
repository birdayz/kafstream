import KStreams.Network

/-!
# Totals per key

Filters and rekeying, then an aggregation, spread over partitions. In the end each key has the total of all
its records.
-/

namespace KStreams

variable {K V M C : Type}

section
variable [DecidableEq K] {R O : Type}

/-- The table of `Stream::aggregate`: `key` is the key of a record, or `none` if the filter drops it, and
`add` updates the value. -/
def total (key : R → Option K) (add : Option V → R → V) (l : List R) (k : K) : Option V :=
  (l.filter fun m => key m = some k).foldl (fun a m => some (add a m)) none

/-- The processor of `Stream::aggregate`, whatever it writes. -/
def Processor.Aggregates (p : Processor K V R O) (key : R → Option K) (add : Option V → R → V) : Prop :=
  ∀ t m, (p.step t m).1 = fun k => if key m = some k then some (some (add (t k) m)) else none

theorem state_eq_total [Inhabited R] {p : Processor K V R O} {key : R → Option K}
    {add : Option V → R → V} (h : p.Aggregates key add) (l : List R) :
    state p (recordAt l) l.length = total key add l := by
  have : ∀ n, n ≤ l.length → state p (recordAt l) n = total key add (l.take n) := by
    intro n
    induction n with
    | zero => intro _; funext k; simp [state, total]
    | succ n ih =>
      intro hn
      funext k
      have hr : recordAt l n = l[n] := by simp [recordAt, List.getD, List.getElem?_eq_getElem hn]
      rw [state, h, ih (Nat.le_of_succ_le hn), hr, List.take_succ_eq_append_getElem hn, Table.apply]
      generalize l[n] = m
      generalize l.take n = before
      by_cases hk : key m = some k <;> simp [total, List.filter_append, hk]
  simpa using this l.length (Nat.le_refl _)

/-- `add` does not care about the order of the records of a key, like sums, counts and maxima. -/
def Commutes (key : R → Option K) (add : Option V → R → V) : Prop :=
  ∀ a x y k, key x = some k → key y = some k →
    add (some (add a x)) y = add (some (add a y)) x

theorem total_perm {key : R → Option K} {add : Option V → R → V} (hadd : Commutes key add)
    {l l' : List R} (h : l.Perm l') : total key add l = total key add l' := by
  funext k
  have h := h.filter fun m => decide (key m = some k)
  have hk : ∀ m ∈ l.filter (fun m => decide (key m = some k)), key m = some k :=
    fun m hm => of_decide_eq_true (List.mem_filter.mp hm).2
  unfold total
  generalize (none : Option V) = a
  revert h hk
  generalize (l.filter fun m => decide (key m = some k)) = x
  generalize (l'.filter fun m => decide (key m = some k)) = y
  intro h hk
  induction h generalizing a with
  | nil => rfl
  | cons m _ ih => exact ih _ fun x hx => hk x (List.mem_cons_of_mem _ hx)
  | swap m n l => simp only [List.foldl_cons, hadd a n m k (hk n (by simp)) (hk m (by simp))]
  | trans h1 _ ih ih' => exact (ih a hk).trans (ih' a fun x hx => hk x (h1.mem_iff.mpr hx))
end

section
variable [DecidableEq C] [Inhabited M] [DecidableEq K] {N : Network K V M C} {w : World K V M C}

/-- The state of an aggregation task when everything is processed. `up` and `g` are as in
`drained_content`. -/
theorem drained_state (h : WorldReachable N w) (hd : Drained N w) {j : Nat} (hj : j < N.tasks)
    {up : Nat → Prop}
    (hup : ∀ i j, i < N.tasks → j < N.tasks → up j → (N.processor i).Writes (N.source j) → up i)
    (hc : ∀ i, i < N.tasks → (N.processor i).Writes (N.source j) → up i) {g : Nat → M → List (C × M)}
    (hg : ∀ i, i < N.tasks → up i → ∀ t m, ((N.processor i).step t m).2 = g i m)
    (hf : ∀ i, i < N.tasks → up i → ∀ t d, (N.processor i).flush t d = [])
    (hno : ∀ i, ¬ up i → ∀ m, g i m = []) {key : M → Option K} {add : Option V → M → V}
    (ha : (N.processor j).Aggregates key add) (hadd : Commutes key add) :
    state (N.processor j) (recordAt (w.log (N.source j))) (w.task j).offset =
      total key add (expected N g w.external N.tasks (N.source j)) := by
  rw [hd j hj, state_eq_total ha]
  exact total_perm hadd (drained_content h hd hup hc hg hf hno)

/-- **The totals are right.** When everything is processed, a new owner of an aggregation task finds the
totals of exactly the records that belong into its channel, no matter in which order the tasks ran and how
often they crashed. -/
theorem totals_correct (h : WorldReachable N w) (hd : Drained N w) {j : Nat} (hj : j < N.tasks)
    {up : Nat → Prop}
    (hup : ∀ i j, i < N.tasks → j < N.tasks → up j → (N.processor i).Writes (N.source j) → up i)
    (hc : ∀ i, i < N.tasks → (N.processor i).Writes (N.source j) → up i) {g : Nat → M → List (C × M)}
    (hg : ∀ i, i < N.tasks → up i → ∀ t m, ((N.processor i).step t m).2 = g i m)
    (hf : ∀ i, i < N.tasks → up i → ∀ t d, (N.processor i).flush t d = [])
    (hno : ∀ i, ¬ up i → ∀ m, g i m = []) {key : M → Option K} {add : Option V → M → V}
    (ha : (N.processor j).Aggregates key add) (hadd : Commutes key add) :
    ∃ db, (w.task j).disk.recover (w.task j).epoch = some db ∧
      db.base = total key add (expected N g w.external N.tasks (N.source j)) := by
  obtain ⟨db, h1, h2⟩ := takeover (task_reachable_now h j)
  exact ⟨db, h1, h2.trans (drained_state h hd hj hup hc hg hf hno ha hadd)⟩
end

/-! ## Partitions

A channel is a partition of a topic. Records go to the partition of their key. -/

section
variable {T : Type} [DecidableEq T] [Inhabited M]
  {N : Network K V M (T × Nat)} {w : World K V M (T × Nat)}

/-- **Co-partitioning.** If everybody who writes to a topic uses the same partitioner, all records of a
key are in one partition. So one task sees all of them, and no other task has the key in its state. -/
theorem key_has_one_partition (h : WorldReachable N w) {topic : T} {key : M → Option K} {part : K → Nat}
    (hext : ∀ q m k, m ∈ w.external (topic, q) → key m = some k → part k = q)
    (hw : ∀ i, i < N.tasks → ∀ x, (N.processor i).Sends x → x.1.1 = topic →
      ∀ k, key x.2 = some k → part k = x.1.2)
    {q : Nat} {m : M} (hm : m ∈ w.log (topic, q)) {k : K} (hk : key m = some k) : part k = q := by
  have hm := (channel_content h (topic, q)).mem_iff.mp hm
  rcases List.mem_append.mp hm with hm | hm
  · exact hext q m k hm hk
  · obtain ⟨i, hi, hm⟩ := List.mem_flatMap.mp hm
    exact hw i (List.mem_range.mp hi) _ (output_sends (task_reachable_now h i) (mem_sent hm)) rfl k hk

omit [DecidableEq T] [Inhabited M] in
/-- So a key that belongs to another partition is not in the totals of this one. -/
theorem total_of_other_partition [DecidableEq K] {key : M → Option K} {add : Option V → M → V}
    {part : K → Nat} {l : List M} {q : Nat} (h : ∀ m ∈ l, ∀ k, key m = some k → part k = q) {k : K}
    (hk : part k ≠ q) : total key add l k = none := by
  have : (l.filter fun m => decide (key m = some k)) = [] := by
    rw [List.filter_eq_nil_iff]
    exact fun m hm he => hk (h m hm k (of_decide_eq_true he))
  rw [total, this]; rfl
end

end KStreams
