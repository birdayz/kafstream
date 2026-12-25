import KStreams.Changelog

/-!
# A whole application

```
stream(input).filter(accept).rekey(key).aggregate(add).to(results, emit)
```

with any number of partitions, any key function and any partitioner. This puts all the other theorems
together, and shows that their assumptions can be met.
-/

namespace KStreams

/-- Changed keys, in some order. The library gets them from a hash table. -/
noncomputable def Changes.keys {K V : Type} (d : Changes K V) : List K :=
  open Classical in
  if h : Changes.Finite d then h.choose.filter fun k => decide (d k ≠ Option.none) else []

theorem Changes.mem_keys {K V : Type} {d : Changes K V} {k : K} (h : k ∈ d.keys) : d k ≠ Option.none := by
  unfold Changes.keys at h
  split at h
  · exact of_decide_eq_true (List.mem_filter.mp h).2
  · cases h

theorem Changes.keys_complete {K V : Type} {d : Changes K V} (hd : Changes.Finite d) {k : K}
    (h : d k ≠ Option.none) : k ∈ d.keys := by
  unfold Changes.keys
  rw [dite_eq_left hd]
  exact List.mem_filter.mpr ⟨hd.choose_spec k h, decide_eq_true h⟩

namespace Example

inductive Topic
  | input
  | repartition
  | results
  deriving DecidableEq

/-- What is in the topics. -/
inductive Message (R K V : Type)
  | record (r : R)
  | result (k : K) (v : Option V)

instance {R K V : Type} [Inhabited R] : Inhabited (Message R K V) := ⟨.record default⟩

structure App (R K V : Type) where
  partitions : Nat
  accept : R → Bool
  key : R → K
  part : K → Nat
  part_lt : ∀ k, part k < partitions
  add : Option V → R → V
  /-- `Emit::EveryChange`, otherwise `Emit::OnCheckpoint`. -/
  everyChange : Bool

section
variable {R K V : Type} [DecidableEq K] [Inhabited R] [Inhabited V] (a : App R K V)

abbrev Msg (_ : App R K V) := Message R K V
abbrev Chan := Topic × Nat

def App.msgKey : Message R K V → Option K
  | .record r => some (a.key r)
  | .result .. => none

def App.msgAdd (v : Option V) : Message R K V → V
  | .record r => a.add v r
  | .result .. => default

def App.kv : Message R K V → K × Option V
  | .record r => (a.key r, none)
  | .result k v => (k, v)

/-- What the first step writes for a message. -/
def App.route : Message R K V → List (Chan × Message R K V)
  | .record r => if a.accept r then [((.repartition, a.part (a.key r)), .record r)] else []
  | .result .. => []

def App.rekey : Processor K V (Message R K V) (Chan × Message R K V) where
  step _ m := (Changes.none, a.route m)
  flush _ _ := []

def App.send (k : K) (v : Option V) : Chan × Message R K V := ((.results, a.part k), .result k v)

noncomputable def App.aggregate : Processor K V (Message R K V) (Chan × Message R K V) where
  step t m :=
    (fun k => if a.msgKey m = some k then some (some (a.msgAdd (t k) m)) else none,
      match a.everyChange, a.msgKey m with
      | true, some k => [a.send k (some (a.msgAdd (t k) m))]
      | _, _ => [])
  flush t d := if a.everyChange then [] else d.keys.map fun k => a.send k (t k)

/-- Tasks 0 to `partitions - 1` read the input, the others read the topic in between. -/
noncomputable def App.processor (i : Nat) : Processor K V (Message R K V) (Chan × Message R K V) :=
  if i < a.partitions then a.rekey else a.aggregate

def App.source (i : Nat) : Chan :=
  if i < a.partitions then (.input, i) else (.repartition, i - a.partitions)

omit [Inhabited R] [DecidableEq K] [Inhabited V] in
theorem route_topic {m : Message R K V} {x : Chan × Message R K V} (h : x ∈ a.route m) :
    x.1.1 = .repartition ∧ ∀ k, a.msgKey x.2 = some k → a.part k = x.1.2 := by
  cases m with
  | record r =>
    have h : x ∈ (if a.accept r then [((.repartition, a.part (a.key r)), .record r)] else [] :
      List (Chan × Message R K V)) := h
    split at h
    · rw [List.mem_singleton] at h; subst h
      exact ⟨rfl, fun k hk => by cases hk; rfl⟩
    · cases h
  | result => cases h

omit [Inhabited R] [DecidableEq K] [Inhabited V] in
theorem rekey_sends {x : Chan × Message R K V} (h : a.rekey.Sends x) :
    x.1.1 = .repartition ∧ ∀ k, a.msgKey x.2 = some k → a.part k = x.1.2 := by
  rcases h with ⟨t, m, h⟩ | ⟨t, d, h⟩
  · exact route_topic a h
  · cases h

omit [Inhabited R] in
theorem aggregate_sends {x : Chan × Message R K V} (h : a.aggregate.Sends x) :
    x.1 = (.results, a.part (a.kv x.2).1) := by
  rcases h with ⟨t, m, h⟩ | ⟨t, d, h⟩
  · simp only [App.aggregate] at h
    split at h
    · rw [List.mem_singleton] at h; subst h; rfl
    · cases h
  · simp only [App.aggregate] at h
    split at h
    · cases h
    · obtain ⟨k, -, rfl⟩ := List.mem_map.mp h; rfl

noncomputable def App.network : Network K V (Message R K V) Chan where
  tasks := a.partitions + a.partitions
  source := a.source
  processor := a.processor
  acyclic := by
    rintro i j - - ⟨x, hx, hc⟩
    unfold App.processor at hx
    unfold App.source at hc
    split at hx
    · have := (rekey_sends a hx).1
      split at hc
      · rw [hc] at this; cases this
      · omega
    · have := aggregate_sends a hx
      split at hc <;> (rw [hc] at this; cases this)

omit [Inhabited R] in
theorem aggregate_aggregates : a.aggregate.Aggregates a.msgKey a.msgAdd := fun _ _ => rfl

omit [Inhabited R] in
theorem aggregate_emits : a.aggregate.Emits fun x => a.kv x.2 := by
  cases he : a.everyChange with
  | true =>
    refine .inl ⟨fun t m => ?_, fun t d => by simp [App.aggregate, he]⟩
    funext k
    cases m with
    | record r =>
      by_cases hk : a.key r = k <;>
        simp [App.aggregate, he, App.msgKey, App.send, App.kv, follow, Table.apply, hk]
    | result => simp [App.aggregate, he, App.msgKey, follow, Table.apply]
  | false =>
    refine .inr ⟨fun t m => ⟨by simp [App.aggregate, he], ?_⟩, fun t d o ho => ?_, fun t d hd k hk => ?_⟩
    · refine ⟨(a.msgKey m).toList, fun k hk => ?_⟩
      by_cases h : a.msgKey m = some k
      · simp [h]
      · exact absurd (by simp [App.aggregate, h]) hk
    · simp only [App.aggregate, he] at ho
      obtain ⟨k, -, rfl⟩ := List.mem_map.mp ho; rfl
    · exact ⟨a.send k (t k), by
        simp only [App.aggregate, he]
        exact List.mem_map.mpr ⟨k, Changes.keys_complete hd hk, rfl⟩, rfl⟩

omit [Inhabited R] in
/-- A changed key is the key of one of the records. -/
theorem changed_key {input : Nat → Message R K V} {s d : Nat} {k : K}
    (h : changesFrom a.aggregate input s d k ≠ none) :
    ∃ i, i < s + d ∧ a.msgKey (input i) = some k := by
  induction d with
  | zero => exact absurd rfl h
  | succ d ih =>
    by_cases hk : a.msgKey (input (s + d)) = some k
    · exact ⟨s + d, by omega, hk⟩
    · have : (a.aggregate.step (state a.aggregate input (s + d)) (input (s + d))).1 k = none := by
        simp [App.aggregate, hk]
      rw [changesFrom, Changes.andThen, this, Option.none_or] at h
      obtain ⟨i, hi, hk⟩ := ih h
      exact ⟨i, by omega, hk⟩

omit [Inhabited R] in
/-- An aggregation only writes results for keys that it has seen. -/
theorem output_key {input : Nat → Message R K V} {n : Nat} {s : Sys K V (Chan × Message R K V)}
    (h : Reachable a.aggregate input n s) {x : Chan × Message R K V} (hx : x ∈ s.output) :
    ∃ i, i < s.offset ∧ a.msgKey (input i) = some (a.kv x.2).1 := by
  obtain ⟨h1, h2⟩ := output_correct h
  rw [h1] at hx
  rw [h2]
  generalize s.history = sizes at hx
  induction sizes with
  | nil => cases hx
  | cons d ds ih =>
    rw [List.sum_cons]
    rcases List.mem_append.mp hx with hx | hx
    · obtain ⟨i, hi, hk⟩ := ih hx
      exact ⟨i, by omega, hk⟩
    · rcases List.mem_append.mp hx with hx | hx
      · have : ∀ d, x ∈ outputFrom a.aggregate input ds.sum d →
            ∃ i, i < d + ds.sum ∧ a.msgKey (input i) = some (a.kv x.2).1 := by
          intro d hx
          induction d with
          | zero => cases hx
          | succ d ih =>
            rcases List.mem_append.mp hx with hx | hx
            · obtain ⟨i, hi, hk⟩ := ih hx
              exact ⟨i, by omega, hk⟩
            · refine ⟨ds.sum + d, by omega, ?_⟩
              simp only [App.aggregate] at hx
              split at hx
              · rename_i k _ hk
                rw [List.mem_singleton] at hx; subst hx
                exact hk
              · cases hx
        exact this d hx
      · have hx : x ∈ if a.everyChange then [] else
            (changesFrom a.aggregate input ds.sum d).keys.map fun k =>
              a.send k (state a.aggregate input (ds.sum + d) k) := hx
        split at hx
        · cases hx
        · obtain ⟨k, hk, rfl⟩ := List.mem_map.mp hx
          obtain ⟨i, hi, hk⟩ := changed_key a (Changes.mem_keys hk)
          exact ⟨i, by omega, hk⟩

/-! ## The specification -/

def Message.record? : Message R K V → Option R
  | .record r => some r
  | .result .. => none

/-- All records in the input topic. -/
def App.records (w : World K V (Message R K V) Chan) : List R :=
  (List.range a.partitions).flatMap fun i => (w.external (.input, i)).filterMap Message.record?

/-- The total of the accepted records with the key `k`: what a simple loop over the input computes. -/
def App.correct (records : List R) (k : K) : Option V :=
  (records.filter fun r => a.accept r && decide (a.key r = k)).foldl (fun v r => some (a.add v r)) none

/-- The table that somebody gets who reads the results of a key. -/
def App.table (w : World K V (Message R K V) Chan) (k : K) : Option V :=
  follow a.kv (fun _ => none) (w.log (.results, a.part k)) k

def App.pick (k : K) : Message R K V → Option R
  | .record r => if a.key r = k then some r else none
  | .result .. => none

omit [Inhabited R] in
theorem total_pick (l : List (Message R K V)) (k : K) :
    total a.msgKey a.msgAdd l k =
      (l.filterMap (a.pick k)).foldl (fun v r => some (a.add v r)) none := by
  unfold total
  generalize (none : Option V) = v
  induction l generalizing v with
  | nil => rfl
  | cons m l ih =>
    cases m with
    | record r =>
      by_cases hk : a.key r = k
      · simpa [App.msgKey, App.pick, hk, App.msgAdd] using ih _
      · simpa [App.msgKey, App.pick, hk] using ih v
    | result =>
      rw [List.filterMap_cons_none rfl]
      simpa [App.msgKey] using ih v

omit [Inhabited R] [Inhabited V] in
theorem pick_routed (l : List (Message R K V)) (k : K) :
    (sent (.repartition, a.part k) (l.flatMap a.route)).filterMap (a.pick k) =
      (l.filterMap Message.record?).filter fun r => a.accept r && decide (a.key r = k) := by
  induction l with
  | nil => rfl
  | cons m l ih =>
    rw [List.flatMap_cons, sent_append, List.filterMap_append, ih]
    cases m with
    | record r =>
      by_cases ha : a.accept r = true
      · by_cases hk : a.key r = k
        · simp [App.route, Message.record?, ha, hk, sent, App.pick]
        · by_cases hp : a.part (a.key r) = a.part k <;>
            simp [App.route, Message.record?, ha, hk, hp, sent, App.pick]
      · simp [App.route, Message.record?, ha, sent]
    | result =>
      rw [List.filterMap_cons_none (f := Message.record?) rfl]
      simp [App.route, sent]

/-- Nobody else writes to the topics of the application, and `add` does not care about the order. -/
structure App.Fair (w : World K V (Message R K V) Chan) : Prop where
  external : ∀ c : Chan, c.1 ≠ .input → w.external c = []
  commutes : ∀ v x y, a.add (some (a.add v x)) y = a.add (some (a.add v y)) x

/-- **The application is correct.** When everything is processed, the results topic has for each key the
total of all its accepted records in the input. This holds for any number of partitions, however often
and wherever the tasks crashed, moved, or had several owners, for both kinds of `emit`. -/
theorem app_correct {w : World K V (Message R K V) Chan} (h : WorldReachable a.network w)
    (hd : Drained a.network w) (hw : a.Fair w) (k : K) :
    a.table w k = a.correct (a.records w) k := by
  let g : Nat → Message R K V → List (Chan × Message R K V) :=
    fun i m => if i < a.partitions then a.route m else []
  have hp := a.part_lt k
  have hproc : ∀ i, ¬ i < a.partitions → a.network.processor i = a.aggregate :=
    fun i hi => ite_eq_right hi
  have hproc' : ∀ i, i < a.partitions → a.network.processor i = a.rekey :=
    fun i hi => ite_eq_left hi
  have hsource : a.network.source (a.partitions + a.part k) = (.repartition, a.part k) := by
    show a.source _ = _
    rw [App.source, ite_eq_right (by omega), Nat.add_sub_cancel_left]
  -- Only the first tasks write to the topic in between.
  have writers : ∀ i q, (a.network.processor i).Writes (.repartition, q) → i < a.partitions := by
    rintro i q ⟨x, hx, hc⟩
    apply Classical.byContradiction
    intro hi
    rw [hproc i hi] at hx
    have := aggregate_sends a hx
    rw [hc] at this; cases this
  have main := results_correct (g := g) (up := fun i => i < a.partitions) (key := a.msgKey)
    (add := a.msgAdd) (kv := a.kv) (c := (.results, a.part k)) (k := k) h hd
    (j := a.partitions + a.part k) (show _ < a.partitions + a.partitions by omega)
    (by
      rintro i j - - hj ⟨x, hx, hc⟩
      have hs : a.network.source j = (.input, j) := ite_eq_left hj
      rw [hs] at hc
      by_cases hi : i < a.partitions
      · exact hi
      · rw [hproc i hi] at hx
        have := aggregate_sends a hx
        rw [hc] at this; cases this)
    (fun i _ hw => writers i (a.part k) (by rwa [hsource] at hw))
    (fun i _ hi t m => by
      rw [hproc' i hi]; show a.route m = if i < a.partitions then _ else _; rw [ite_eq_left hi])
    (fun i _ hi t d => by rw [hproc' i hi]; rfl)
    (fun i hi m => ite_eq_right hi)
    (by rw [hproc _ (by omega)]; exact aggregate_aggregates a)
    (by
      intro v x y k hx hy
      cases x with
      | record x =>
        cases y with
        | record y => exact hw.commutes v x y
        | result => cases hy
      | result => cases hx)
    (by rw [hproc _ (by omega)]; exact aggregate_emits a)
    (by
      intro x hx hk
      have hr := task_reachable_now h (a.partitions + a.part k)
      rw [hproc _ (by omega)] at hr
      rw [aggregate_sends a (output_sends hr hx), hk])
    (by rw [hw.external _ (by simp)]; intro m hm; cases hm)
    (by
      -- Other tasks do not have the key, because its records are in another partition.
      intro i hi hij x hx hc hk
      have hr := task_reachable_now h i
      by_cases hi' : i < a.partitions
      · rw [hproc' i hi'] at hr
        have := (rekey_sends a (output_sends hr hx)).1
        rw [hc] at this; cases this
      · rw [hproc i hi'] at hr
        obtain ⟨o, ho, hkey⟩ := output_key a hr hx
        have hle := (reachable_within hr).1
        have hs : a.network.source i = (.repartition, i - a.partitions) := ite_eq_right hi'
        have hmem : recordAt (w.log (a.network.source i)) o ∈ w.log (.repartition, i - a.partitions) := by
          rw [hs] at hle ⊢
          have : o < (w.log (.repartition, i - a.partitions)).length := by omega
          rw [recordAt, List.getD, List.getElem?_eq_getElem this]
          exact List.getElem_mem this
        have := key_has_one_partition h (key := a.msgKey) (part := a.part)
          (fun q m k hm => by rw [hw.external _ (by simp)] at hm; cases hm)
          (by
            intro i' _ x hx ht
            by_cases h' : i' < a.partitions
            · rw [hproc' i' h'] at hx; exact (rekey_sends a hx).2
            · rw [hproc i' h'] at hx
              have := aggregate_sends a hx
              rw [this] at ht; cases ht)
          hmem hkey
        rw [hk] at this
        omega)
  rw [App.table, main, total_pick, hsource]
  -- Now without any tasks: the topic in between has the accepted records, by partition of their key.
  have input : ∀ n i, expected a.network g w.external n (.input, i) = w.external (.input, i) := by
    intro n i
    induction n with
    | zero => rfl
    | succ n ih =>
      rw [expected, ih, sent_eq_nil, List.append_nil]
      intro x hx he
      obtain ⟨m, -, hx⟩ := List.mem_flatMap.mp hx
      by_cases hn : n < a.partitions
      · have := (route_topic a (by simpa [g, hn] using hx)).1
        rw [he] at this; cases this
      · simp [g, hn] at hx
  have between : ∀ n, (expected a.network g w.external n (.repartition, a.part k)).filterMap (a.pick k) =
      ((List.range (min n a.partitions)).flatMap fun i =>
        (w.external (.input, i)).filterMap Message.record?).filter
          fun r => a.accept r && decide (a.key r = k) := by
    intro n
    induction n with
    | zero => simp [expected, hw.external (.repartition, a.part k) (by simp)]
    | succ n ih =>
      rw [expected, List.filterMap_append, ih]
      by_cases hn : n < a.partitions
      · have h1 : min (n + 1) a.partitions = n + 1 := by omega
        have h2 : min n a.partitions = n := by omega
        have hs : a.network.source n = (.input, n) := ite_eq_left hn
        have hg : g n = a.route := by funext m; exact ite_eq_left hn
        rw [h1, h2, hs, input, hg, pick_routed, List.range_succ, List.flatMap_append,
          List.filter_append]
        simp
      · have h1 : min (n + 1) a.partitions = min n a.partitions := by omega
        have hg : ∀ l : List (Message R K V), l.flatMap (g n) = [] := by
          intro l; rw [List.flatMap_eq_nil_iff]; exact fun m _ => ite_eq_right hn
        rw [h1, hg]; simp
  rw [between, show min a.network.tasks a.partitions = a.partitions from
    Nat.min_eq_right (Nat.le_add_left _ _)]
  rfl

/-- **It gets there from everywhere.** Whatever happened, the tasks can continue such that the results
are correct for all records that are in the input now. -/
theorem app_can_finish {w : World K V (Message R K V) Chan} (h : WorldReachable a.network w)
    (hw : a.Fair w) :
    ∃ w', TaskSteps a.network w w' ∧ a.table w' = a.correct (a.records w) := by
  obtain ⟨w', hs, hd⟩ := can_drain h
  refine ⟨w', hs, ?_⟩
  have he := hs.external
  funext k
  rw [app_correct a (hs.reachable h) hd ⟨fun c hc => he ▸ hw.external c hc, hw.commutes⟩ k]
  simp only [App.records, he]
end

/-- Counts even numbers by their tens, with four partitions. Just to see that there is such an `App`. -/
def counts : App Nat Nat Nat where
  partitions := 4
  accept r := r % 2 == 0
  key r := r / 10
  part k := k % 4
  part_lt k := Nat.mod_lt k (by decide)
  add v _ := v.getD 0 + 1
  everyChange := false

example : counts.Fair World.initial := ⟨fun _ _ => rfl, fun _ _ _ => rfl⟩

end Example
end KStreams
