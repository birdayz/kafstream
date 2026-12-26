/-!
Only the key waits (15 in `docs/spec`).

If a record cannot be processed now, because of an error or because an answer from outside is missing, it is parked in
the state, and the task goes on. Later records of the same key are parked behind it. All of this is part of the
checkpoint of the task, so each step here is something that is committed.
-/

namespace KStreams.Parking

open Classical

structure Rec (K V : Type) where
  k : K
  v : V

structure Sys (K V : Type) where
  /-- The records before the committed offset, and those after it. -/
  read : List (Rec K V)
  todo : List (Rec K V)
  /-- What was processed for each key: its state is a function of this. -/
  seen : K → List (Rec K V)
  parked : K → List (Rec K V)
  /-- What can be processed at the moment. -/
  ok : Rec K V → Prop

variable {K V : Type}

noncomputable def upd (f : K → List (Rec K V)) (k : K) (l : List (Rec K V)) : K → List (Rec K V) :=
  fun j => if j = k then l else f j

@[simp] theorem upd_same (f : K → List (Rec K V)) (k : K) (l : List (Rec K V)) : upd f k l k = l := by simp [upd]

theorem upd_other (f : K → List (Rec K V)) {j k : K} (l : List (Rec K V)) (h : j ≠ k) : upd f k l j = f j := by
  simp [upd, h]

noncomputable def ofKey (k : K) (l : List (Rec K V)) : List (Rec K V) := l.filter fun r => decide (r.k = k)

def init (ok : Rec K V → Prop) : Sys K V := ⟨[], [], fun _ => [], fun _ => [], ok⟩

/-- `careless` processes a record although others of its key are parked. -/
inductive Step (careless : Bool) : Sys K V → Sys K V → Prop where
  | arrive {s} (r : Rec K V) : Step careless s { s with todo := s.todo ++ [r] }
  /-- A service is back, or somebody has corrected the code. Or the other way round. -/
  | change {s} (ok : Rec K V → Prop) : Step careless s { s with ok := ok }
  | process {s} (r : Rec K V) (rest : List (Rec K V)) (ht : s.todo = r :: rest) (hok : s.ok r)
      (hp : careless = false → s.parked r.k = []) : Step careless s
      { s with read := s.read ++ [r], todo := rest, seen := upd s.seen r.k (s.seen r.k ++ [r]) }
  | park {s} (r : Rec K V) (rest : List (Rec K V)) (ht : s.todo = r :: rest) : Step careless s
      { s with read := s.read ++ [r], todo := rest, parked := upd s.parked r.k (s.parked r.k ++ [r]) }
  /-- Any key, at any time. -/
  | retry {s} (k : K) (r : Rec K V) (rest : List (Rec K V)) (hp : s.parked k = r :: rest) (hok : s.ok r) :
      Step careless s { s with seen := upd s.seen k (s.seen k ++ [r]), parked := upd s.parked k rest }

inductive Steps (careless : Bool) : Sys K V → Sys K V → Prop where
  | refl (s) : Steps careless s s
  | tail {s s' s''} (h : Steps careless s s') (hs : Step careless s' s'') : Steps careless s s''

def Reachable (careless : Bool) (s : Sys K V) : Prop := ∃ ok, Steps careless (init ok) s

/-- What was processed for a key and what is parked are its records so far, in their order. -/
def Inv (s : Sys K V) : Prop := ∀ k, s.seen k ++ s.parked k = ofKey k s.read

theorem ofKey_append (k : K) (a b : List (Rec K V)) : ofKey k (a ++ b) = ofKey k a ++ ofKey k b :=
  List.filter_append ..

theorem ofKey_one (r : Rec K V) : ofKey r.k [r] = [r] := by simp [ofKey]

theorem ofKey_other {k : K} {r : Rec K V} (h : k ≠ r.k) : ofKey k [r] = [] := by
  simp [ofKey, Ne.symm h]

theorem inv_step {s s' : Sys K V} (h : Inv s) (hs : Step false s s') : Inv s' := by
  cases hs with
  | arrive r => exact h
  | change ok => exact h
  | process r rest ht hok hp =>
    intro k
    show upd s.seen r.k _ k ++ s.parked k = ofKey k (s.read ++ [r])
    rw [ofKey_append, ← h k]
    by_cases hk : k = r.k
    · subst hk; rw [upd_same, hp rfl, ofKey_one, List.append_nil, List.append_nil]
    · rw [upd_other _ _ hk, ofKey_other hk, List.append_nil]
  | park r rest ht =>
    intro k
    show s.seen k ++ upd s.parked r.k _ k = ofKey k (s.read ++ [r])
    rw [ofKey_append, ← h k]
    by_cases hk : k = r.k
    · subst hk; rw [upd_same, ofKey_one, List.append_assoc]
    · rw [upd_other _ _ hk, ofKey_other hk, List.append_nil]
  | retry j r rest hp hok =>
    intro k
    show upd s.seen j _ k ++ upd s.parked j _ k = ofKey k s.read
    by_cases hk : k = j
    · subst hk; rw [upd_same, upd_same, ← h k, hp, List.append_assoc]; rfl
    · rw [upd_other _ _ hk, upd_other _ _ hk]; exact h k

theorem inv_steps {s s' : Sys K V} (hs : Steps false s s') (h : Inv s) : Inv s' := by
  induction hs with
  | refl => exact h
  | tail _ hs ih => exact inv_step ih hs

theorem inv {s : Sys K V} (h : Reachable false s) : Inv s := by
  obtain ⟨_, h⟩ := h
  exact inv_steps h fun _ => rfl

/-- **Nothing is lost, twice or out of order.** For each key, the first of its records are processed, in their order, and
the others are still there. -/
theorem in_order {s : Sys K V} (h : Reachable false s) (k : K) :
    s.seen k ++ (s.parked k ++ ofKey k s.todo) = ofKey k (s.read ++ s.todo) := by
  rw [ofKey_append, ← inv h k, List.append_assoc]

theorem Steps.trans {s s' s'' : Sys K V} (h : Steps false s s') (h' : Steps false s' s'') : Steps false s s'' := by
  induction h' with
  | refl => exact h
  | tail _ hs ih => exact ih.tail hs

theorem read_all (l : List (Rec K V)) : ∀ {s : Sys K V}, s.todo = l →
    ∃ s', Steps false s s' ∧ s'.todo = [] ∧ s'.read = s.read ++ l ∧ s'.ok = s.ok := by
  induction l with
  | nil => intro s h; exact ⟨s, .refl s, h, (List.append_nil _).symm, rfl⟩
  | cons r l ih =>
    intro s h
    have : ∃ t, Step false s t ∧ t.todo = l ∧ t.read = s.read ++ [r] ∧ t.ok = s.ok := by
      by_cases hc : s.ok r ∧ s.parked r.k = []
      · exact ⟨_, .process r l h hc.1 (fun _ => hc.2), rfl, rfl, rfl⟩
      · exact ⟨_, .park r l h, rfl, rfl, rfl⟩
    obtain ⟨t, ht, a, b, c⟩ := this
    obtain ⟨u, hu, a', b', c'⟩ := ih a
    refine ⟨u, ((Steps.refl s).tail ht).trans hu, a', ?_, c'.trans c⟩
    rw [b', b, List.append_assoc]; rfl

theorem retry_all (k : K) (q : List (Rec K V)) : ∀ {s : Sys K V}, s.parked k = q → (∀ r ∈ q, s.ok r) →
    ∃ s', Steps false s s' ∧ s'.parked k = [] ∧ (∀ j, j ≠ k → s'.parked j = s.parked j) ∧ s'.read = s.read ∧
      s'.todo = s.todo ∧ s'.ok = s.ok := by
  induction q with
  | nil => intro s h _; exact ⟨s, .refl s, h, fun _ _ => rfl, rfl, rfl, rfl⟩
  | cons r q ih =>
    intro s h hok
    have step := Step.retry (careless := false) k r q h (hok r List.mem_cons_self)
    obtain ⟨t, ht, a, b, c, d, e⟩ := ih (s := { s with seen := upd s.seen k (s.seen k ++ [r]), parked := upd s.parked k q })
      (upd_same ..) (fun x hx => hok x (List.mem_cons_of_mem _ hx))
    exact ⟨t, ((Steps.refl s).tail step).trans ht, a, fun j hj => (b j hj).trans (upd_other _ _ hj), c, d, e⟩

theorem retry_keys (l : List K) {s : Sys K V} (hok : ∀ k ∈ l, ∀ r ∈ s.parked k, s.ok r) :
    ∃ s', Steps false s s' ∧ (∀ k ∈ l, s'.parked k = []) ∧ (∀ j, s.parked j = [] → s'.parked j = []) ∧ s'.read = s.read ∧
      s'.todo = s.todo ∧ s'.ok = s.ok := by
  induction l generalizing s with
  | nil => exact ⟨s, .refl s, (by intro _ h; cases h), fun _ h => h, rfl, rfl, rfl⟩
  | cons k l ih =>
    obtain ⟨t, ht, a, b, c, d, e⟩ := retry_all k _ (s := s) rfl (hok k List.mem_cons_self)
    have hok' : ∀ j ∈ l, ∀ r ∈ t.parked j, t.ok r := by
      intro j hj r hr
      by_cases hc : j = k
      · subst hc; rw [a] at hr; cases hr
      · rw [b j hc] at hr; rw [e]; exact hok j (List.mem_cons_of_mem _ hj) r hr
    obtain ⟨u, hu, a', b', c', d', e'⟩ := ih hok'
    refine ⟨u, ht.trans hu, ?_, ?_, c'.trans c, d'.trans d, e'.trans e⟩
    · intro j hj
      rcases List.mem_cons.mp hj with rfl | hj
      · exact b' _ a
      · exact a' j hj
    · intro j hj
      by_cases hc : j = k
      · subst hc; exact b' _ a
      · exact b' j ((b j hc).trans hj)

theorem mem_ofKey {k : K} {r : Rec K V} {l : List (Rec K V)} (h : r ∈ ofKey k l) : r ∈ l ∧ r.k = k := by
  have := List.mem_filter.mp h
  exact ⟨this.1, of_decide_eq_true this.2⟩

/-- **Nobody waits for others.** Whatever has happened, the task can read all of its input, and process everything of
each key whose own records can be processed, however many others are stuck. If nothing is stuck any more, that is
everything. -/
theorem nobody_waits_for_others {s : Sys K V} (h : Reachable false s) : ∃ s', Steps false s s' ∧ s'.todo = [] ∧
    s'.read = s.read ++ s.todo ∧ ∀ k, (∀ r ∈ s.read ++ s.todo, r.k = k → s.ok r) →
      s'.seen k = ofKey k (s.read ++ s.todo) := by
  obtain ⟨t, ht, a, b, c⟩ := read_all s.todo (s := s) rfl
  have it := inv_steps ht (inv h)
  have inside : ∀ k, ∀ r ∈ t.parked k, r ∈ t.read ∧ r.k = k := by
    intro k r hr
    exact mem_ofKey (it k ▸ List.mem_append_right _ hr)
  let good := fun k => ∀ r ∈ s.read ++ s.todo, r.k = k → s.ok r
  obtain ⟨u, hu, a', _, c', d', _⟩ := retry_keys ((t.read.map (·.k)).filter fun k => decide (good k)) (s := t) (by
    intro k hk r hr
    have hg : good k := of_decide_eq_true (List.mem_filter.mp hk).2
    obtain ⟨hr, hrk⟩ := inside k r hr
    rw [c]; exact hg r (b ▸ hr) hrk)
  have iu := inv_steps hu it
  refine ⟨u, ht.trans hu, d'.trans a, c'.trans b, fun k hg => ?_⟩
  have empty : u.parked k = [] := by
    by_cases hk : k ∈ t.read.map (·.k)
    · exact a' k (List.mem_filter.mpr ⟨hk, decide_eq_true hg⟩)
    · apply List.eq_nil_iff_forall_not_mem.mpr
      intro r hr
      have := mem_ofKey (iu k ▸ List.mem_append_right _ hr)
      rw [c'] at this
      exact hk (List.mem_map.mpr ⟨r, this.1, this.2⟩)
  have := iu k
  rw [empty, List.append_nil, c', b] at this
  exact this

/-- Processing a record while an older one of its key is parked turns their order round. -/
theorem careless_changes_the_order : ∃ s : Sys Unit Bool, Reachable true s ∧ s.read = [⟨(), false⟩, ⟨(), true⟩] ∧
    s.seen () = [⟨(), true⟩, ⟨(), false⟩] := by
  have h0 := Steps.refl (careless := true) (init (K := Unit) (V := Bool) fun _ => True)
  have h1 := h0.tail (.arrive ⟨(), false⟩)
  have h2 := h1.tail (.arrive ⟨(), true⟩)
  have h3 := h2.tail (.park ⟨(), false⟩ [⟨(), true⟩] rfl)
  have h4 := h3.tail (.process ⟨(), true⟩ [] rfl trivial (fun c => by cases c))
  have h5 := h4.tail (.retry () ⟨(), false⟩ [] (by simp [init]) trivial)
  exact ⟨_, ⟨_, h5⟩, rfl, by simp [init]⟩

end KStreams.Parking
