import KStreams.Task

/-!
# The topology

Many tasks that read from and write to channels, which are partitions of topics. Every task runs the
whole protocol, with competing owners and crashes. The steps of all tasks are mixed in any order.
-/

namespace KStreams

variable {K V M C : Type}

/-- The processor is able to write this. -/
def Processor.Sends {R O : Type} (p : Processor K V R O) (x : O) : Prop :=
  (∃ t m, x ∈ (p.step t m).2) ∨ ∃ t d, x ∈ p.flush t d

/-- The processor is able to write to the channel. -/
def Processor.Writes (p : Processor K V M (C × M)) (c : C) : Prop := ∃ x, p.Sends x ∧ x.1 = c

/-- Tasks 0 to `tasks - 1`, one for each partition of each sub-topology. -/
structure Network (K V M C : Type) where
  tasks : Nat
  source : Nat → C
  processor : Nat → Processor K V M (C × M)
  /-- There are no cycles: who writes to a channel comes before the one who reads from it. The library
  checks this when an application starts. -/
  acyclic : ∀ i j, i < tasks → j < tasks → (processor i).Writes (source j) → i < j

/-- What goes to the channel `c`. -/
def sent [DecidableEq C] (c : C) (output : List (C × M)) : List M :=
  output.filterMap fun x => if x.1 = c then some x.2 else none

structure World (K V M C : Type) where
  /-- Committed records of each channel. -/
  log : C → List M
  task : Nat → Sys K V (C × M)
  /-- Records that came from outside. Only for the proof. -/
  external : C → List M

def World.initial : World K V M C := ⟨fun _ => [], fun _ => Sys.initial, fun _ => []⟩

/-- The log as the input of a task. -/
def recordAt [Inhabited M] (log : List M) (i : Nat) : M := log.getD i default

section
variable [DecidableEq C] [Inhabited M] (N : Network K V M C)

inductive WorldStep : World K V M C → World K V M C → Prop
  /-- Somebody outside writes a record. -/
  | produce (w : World K V M C) (c : C) (m : M) :
    WorldStep w
      { w with
        log := fun d => if d = c then w.log d ++ [m] else w.log d
        external := fun d => if d = c then w.external d ++ [m] else w.external d }
  /-- A task makes one step of the protocol. What it commits appears in the channels. -/
  | task (w : World K V M C) (i : Nat) (s : Sys K V (C × M)) :
    i < N.tasks →
    Step (N.processor i) (recordAt (w.log (N.source i))) (w.log (N.source i)).length (w.task i) s →
    WorldStep w
      { w with
        log := fun c => w.log c ++ sent c (s.output.drop (w.task i).output.length)
        task := update w.task i s }

inductive WorldReachable : World K V M C → Prop
  | initial : WorldReachable World.initial
  | step {w w' : World K V M C} : WorldReachable w → WorldStep N w w' → WorldReachable w'

/-- Any number of steps of the tasks, with nothing new from outside. -/
inductive TaskSteps : World K V M C → World K V M C → Prop
  | refl (w : World K V M C) : TaskSteps w w
  | tail {w w' w'' : World K V M C} :
    TaskSteps w w' → WorldStep N w' w'' → w''.external = w'.external → TaskSteps w w''
end

/-! ## Small things about lists -/

section
variable [DecidableEq C]

@[simp] theorem sent_nil (c : C) : sent c ([] : List (C × M)) = [] := rfl

theorem sent_append (c : C) (a b : List (C × M)) : sent c (a ++ b) = sent c a ++ sent c b :=
  List.filterMap_append

theorem sent_eq_nil {c : C} {l : List (C × M)} (h : ∀ x ∈ l, x.1 ≠ c) : sent c l = [] := by
  induction l with
  | nil => rfl
  | cons x l ih =>
    rw [sent, List.filterMap_cons, ite_eq_right (h x (List.mem_cons_self ..))]
    exact ih fun y hy => h y (List.mem_cons_of_mem _ hy)

theorem mem_sent {c : C} {l : List (C × M)} {m : M} (h : m ∈ sent c l) : (c, m) ∈ l := by
  simp only [sent, List.mem_filterMap] at h
  obtain ⟨x, hx, he⟩ := h
  split at he
  · rename_i hc
    cases he; subst hc; exact hx
  · cases he

theorem recordAt_prefix [Inhabited M] {l l' : List M} (h : l <+: l') {i : Nat} (hi : i < l.length) :
    recordAt l i = recordAt l' i := by
  obtain ⟨t, rfl⟩ := h
  simp [recordAt, List.getD, List.getElem?_append_left hi]

theorem perm_flatMap {α β : Type} {l l' : List α} (h : l.Perm l') (f : α → List β) :
    (l.flatMap f).Perm (l'.flatMap f) := by
  induction h with
  | nil => exact .refl _
  | cons x _ ih => simp only [List.flatMap_cons]; exact ih.append_left _
  | swap x y l =>
    simp only [List.flatMap_cons, ← List.append_assoc]
    exact List.perm_append_comm.append_right _
  | trans _ _ ih ih' => exact ih.trans ih'

theorem flatMap_congr {α β : Type} {l : List α} {f g : α → List β} (h : ∀ x ∈ l, f x = g x) :
    l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons x l ih =>
    rw [List.flatMap_cons, List.flatMap_cons, h x (List.mem_cons_self ..),
      ih fun y hy => h y (List.mem_cons_of_mem _ hy)]

/-- One summand gets longer, the others stay the same. -/
theorem flatMap_grows {β : Type} (n : Nat) {f f' : Nat → List β} {i : Nat} {more : List β}
    (hi : i < n) (hsame : ∀ j, j ≠ i → f' j = f j) (hmore : f' i = f i ++ more) :
    ((List.range n).flatMap f').Perm ((List.range n).flatMap f ++ more) := by
  induction n with
  | zero => omega
  | succ n ih =>
    simp only [List.range_succ, List.flatMap_append, List.flatMap_cons, List.flatMap_nil,
      List.append_nil]
    by_cases h : i = n
    · subst h
      have : (List.range i).flatMap f' = (List.range i).flatMap f := by
        apply flatMap_congr
        intro j hj
        exact hsame j (by have := List.mem_range.mp hj; omega)
      rw [this, hmore, List.append_assoc]
    · rw [hsame n (Ne.symm h)]
      refine ((ih (by omega)).append_right _).trans ?_
      rw [List.append_assoc, List.append_assoc]
      exact List.perm_append_comm.append_left _
end

/-! ## Each task sees a fixed input

A task only looks at records that are there, and records that are there never change. So its steps are
the same as if the final log had been its input from the start. -/

section
variable {R O : Type} {p : Processor K V R O} {input input' : Nat → R} {n n' : Nat} {s s' : Sys K V O}

theorem Step.other_input (h : Step p input n s s') (hn : n ≤ n')
    (hi : ∀ i, i < n → input i = input' i) : Step p input' n' s s' := by
  cases h with
  | openDb => exact .openDb _
  | initProducer i o h1 h2 => exact .initProducer _ i o h1 h2
  | readOffset i o h1 h2 => exact .readOffset _ i o h1 h2
  | recover i o e f db h1 h2 h3 => exact .recover _ i o e f db h1 h2 h3
  | process i o r h1 h2 h3 =>
    have : r.process p input = r.process p input' := by simp only [Running.process, hi _ h3]
    rw [this]
    exact .process _ i o r h1 h2 (Nat.lt_of_lt_of_le h3 hn)
  | start i o r b h1 h2 h3 => exact .start _ i o r b h1 h2 h3
  | stage o r c h1 h2 h3 h4 => exact .stage _ o r c h1 h2 h3 h4
  | commit i o r c h1 h2 h3 h4 h5 => exact .commit _ i o r c h1 h2 h3 h4 h5
  | finish i o r c h1 h2 h3 h4 => exact .finish _ i o r c h1 h2 h3 h4
  | publish i o r h1 h2 h3 => exact .publish _ i o r h1 h2 h3
  | flush o h1 => exact .flush _ o h1
  | crash i => exact .crash _ i

theorem Reachable.mono (h : Reachable p input n s) (hn : n ≤ n') : Reachable p input n' s := by
  cases h with
  | initial => exact .initial _
  | step h1 h2 h3 =>
    exact .step h1 (Nat.le_trans h2 hn) (h3.other_input hn fun _ _ => rfl)
end

section
variable [DecidableEq C] [Inhabited M] {N : Network K V M C} {w w' : World K V M C}

theorem log_grows (h : WorldStep N w w') (c : C) : w.log c <+: w'.log c := by
  cases h with
  | produce d m =>
    show w.log c <+: if c = d then _ else _
    split
    · exact List.prefix_append _ _
    · exact List.prefix_refl _
  | task i s => exact List.prefix_append _ _

/-- **Every task runs the protocol**, on the log of its channel. -/
theorem task_reachable (h : WorldReachable N w) (final : C → List M)
    (hf : ∀ c, w.log c <+: final c) (i : Nat) :
    Reachable (N.processor i) (recordAt (final (N.source i))) (w.log (N.source i)).length
      (w.task i) := by
  induction h with
  | initial => exact .initial _
  | @step w w' _ hs ih =>
    have ih := ih fun c => (log_grows hs c).trans (hf c)
    have hlen := (log_grows hs (N.source i)).length_le
    cases hs with
    | produce c m => exact ih.mono hlen
    | task j s hj hs' =>
      show Reachable _ _ _ (update w.task j s i)
      by_cases hij : i = j
      · subst hij
        rw [update_same]
        refine ih.step hlen (hs'.other_input hlen fun k hk => ?_)
        exact recordAt_prefix ((List.prefix_append _ _).trans (hf (N.source i))) hk
      · rw [update_other _ _ hij]
        exact ih.mono hlen

theorem task_reachable_now (h : WorldReachable N w) (i : Nat) :
    Reachable (N.processor i) (recordAt (w.log (N.source i))) (w.log (N.source i)).length
      (w.task i) :=
  task_reachable h w.log (fun _ => List.prefix_refl _) i

/-! ## Nothing gets lost or duplicated on the way -/

/-- **A channel has what came from outside and what the tasks have committed**, each record as many times
as it was written, and nothing else. -/
theorem channel_content (h : WorldReachable N w) (c : C) :
    (w.log c).Perm
      (w.external c ++ (List.range N.tasks).flatMap fun i => sent c (w.task i).output) := by
  induction h with
  | initial =>
    have : ((List.range N.tasks).flatMap fun _ => ([] : List M)) = [] := by simp
    show List.Perm [] ([] ++ (List.range N.tasks).flatMap fun _ => sent c [])
    rw [sent_nil, this]
    exact .refl _
  | @step w w' hr hs ih =>
    cases hs with
    | produce d m =>
      show List.Perm (if c = d then _ else _) ((if c = d then _ else _) ++ _)
      split
      · refine (ih.append_right [m]).trans ?_
        rw [List.append_assoc, List.append_assoc]
        exact List.perm_append_comm.append_left _
      · exact ih
    | task i s hi hs' =>
      obtain ⟨more, hmore⟩ := output_grows hs'
      show List.Perm (w.log c ++ sent c (s.output.drop _)) (w.external c ++ _)
      rw [hmore, List.drop_left]
      have grow := flatMap_grows (more := sent c more)
        (f := fun j => sent c (w.task j).output)
        (f' := fun j => sent c (update w.task i s j).output) N.tasks hi
        (fun j hj => by simp only [update_other _ _ hj])
        (by simp only [update_same, hmore, sent_append])
      refine (ih.append_right _).trans ?_
      rw [List.append_assoc]
      exact grow.symm.append_left _

/-- The records of a task keep their order in the channel. -/
theorem channel_order (h : WorldReachable N w) (c : C) (i : Nat) :
    (sent c (w.task i).output).Sublist (w.log c) := by
  induction h with
  | initial => exact List.nil_sublist _
  | @step w w' hr hs ih =>
    cases hs with
    | produce d m =>
      refine ih.trans ?_
      show List.Sublist _ (if c = d then _ else _)
      split
      · exact List.sublist_append_left _ _
      · exact List.Sublist.refl _
    | task j s hj hs' =>
      obtain ⟨more, hmore⟩ := output_grows hs'
      show List.Sublist (sent c (update w.task j s i).output) (w.log c ++ sent c (s.output.drop _))
      by_cases hij : i = j
      · subst hij
        rw [update_same, hmore, List.drop_left, sent_append]
        exact ih.append (List.Sublist.refl _)
      · rw [update_other _ _ hij]
        exact ih.trans (List.sublist_append_left _ _)

/-- **What a task has written is what it has to write** for the records it has consumed. -/
theorem task_output (h : WorldReachable N w) (i : Nat)
    (hf : ∀ t d, (N.processor i).flush t d = []) :
    (w.task i).offset ≤ (w.log (N.source i)).length ∧
    (w.task i).output =
      outputFrom (N.processor i) (recordAt (w.log (N.source i))) 0 (w.task i).offset :=
  ⟨(reachable_within (task_reachable_now h i)).1, exactly_once (task_reachable_now h i) hf⟩

/-! ## Everything gets processed in the end -/

omit [DecidableEq C] [Inhabited M] in
theorem outputFrom_writes {R : Type} {p : Processor K V R (C × M)} {input : Nat → R} {a d : Nat}
    {x : C × M} (h : x ∈ outputFrom p input a d) : ∃ t r, x ∈ (p.step t r).2 := by
  induction d with
  | zero => cases h
  | succ d ih =>
    rcases List.mem_append.mp h with h | h
    · exact ih h
    · exact ⟨_, _, h⟩

omit [DecidableEq C] [Inhabited M] in
theorem output_sends {p : Processor K V M (C × M)} {input : Nat → M} {n : Nat}
    {s : Sys K V (C × M)} (h : Reachable p input n s) {x : C × M} (hx : x ∈ s.output) :
    p.Sends x := by
  rw [h.inv.output] at hx
  generalize s.history = sizes at hx
  induction sizes with
  | nil => cases hx
  | cons d ds ih =>
    rcases List.mem_append.mp hx with hx | hx
    · exact ih hx
    · rcases List.mem_append.mp hx with hx | hx
      · exact .inl (outputFrom_writes hx)
      · exact .inr ⟨_, _, hx⟩

omit [DecidableEq C] [Inhabited M] in
theorem output_writes {p : Processor K V M (C × M)} {input : Nat → M} {n : Nat}
    {s : Sys K V (C × M)} (h : Reachable p input n s) {x : C × M} (hx : x ∈ s.output) :
    p.Writes x.1 := ⟨x, output_sends h hx, rfl⟩

theorem TaskSteps.trans {w w' w'' : World K V M C} (h : TaskSteps N w w') (h' : TaskSteps N w' w'') :
    TaskSteps N w w'' := by
  induction h' with
  | refl => exact h
  | tail _ hs he ih => exact ih.tail hs he

theorem TaskSteps.external (h : TaskSteps N w w') : w'.external = w.external := by
  induction h with
  | refl => rfl
  | tail _ _ he ih => exact he.trans ih

theorem TaskSteps.reachable (h : TaskSteps N w w') (hr : WorldReachable N w) :
    WorldReachable N w' := by
  induction h with
  | refl => exact hr
  | tail _ hs _ ih => exact ih.step hs

/-- Steps of one task, as steps of the world. -/
theorem run_task (hr : WorldReachable N w) {i : Nat} (hi : i < N.tasks) {s : Sys K V (C × M)}
    (h : Steps (N.processor i) (recordAt (w.log (N.source i))) (w.log (N.source i)).length
      (w.task i) s) :
    ∃ w', TaskSteps N w w' ∧ w'.task = update w.task i s ∧
      ∀ c, ¬ (N.processor i).Writes c → w'.log c = w.log c := by
  generalize hs : w.task i = s₀ at h
  induction h with
  | refl =>
    refine ⟨w, .refl w, ?_, fun _ _ => rfl⟩
    funext j
    by_cases hj : j = i
    · subst hj; rw [update_same, hs]
    · rw [update_other _ _ hj]
  | @tail s' s'' _ hstep ih =>
    subst hs
    obtain ⟨w', hsteps, htask, hlog⟩ := ih
    have own : ¬ (N.processor i).Writes (N.source i) :=
      fun hw => Nat.lt_irrefl _ (N.acyclic i i hi hi hw)
    have hti : w'.task i = s' := by rw [htask, update_same]
    rw [← hlog _ own, ← hti] at hstep
    have hr' := hsteps.reachable hr
    refine ⟨_, hsteps.tail (.task w' i s'' hi hstep) rfl, ?_, ?_⟩
    · show update w'.task i s'' = _
      rw [htask, update_update]
    · intro c hc
      show w'.log c ++ sent c (s''.output.drop _) = _
      have hr'' := (task_reachable_now hr' i).step (Nat.le_refl _) hstep
      rw [sent_eq_nil, List.append_nil, hlog c hc]
      intro x hx he
      exact hc (he ▸ output_writes hr'' (List.mem_of_mem_drop hx))

/-- All records of all channels are processed. -/
def Drained (N : Network K V M C) (w : World K V M C) : Prop :=
  ∀ i, i < N.tasks → (w.task i).offset = (w.log (N.source i)).length

/-- **No dead ends in the topology.** Whatever happened, the tasks can process everything that is in the
channels, including what they write to each other meanwhile. -/
theorem can_drain (h : WorldReachable N w) : ∃ w', TaskSteps N w w' ∧ Drained N w' := by
  -- One task after the other, in the order of the topology.
  have : ∀ k, k ≤ N.tasks → ∃ w', TaskSteps N w w' ∧
      ∀ i, i < k → (w'.task i).offset = (w'.log (N.source i)).length := by
    intro k
    induction k with
    | zero => exact fun _ => ⟨w, .refl w, fun i hi => absurd hi (Nat.not_lt_zero i)⟩
    | succ k ih =>
      intro hk
      obtain ⟨w1, h1, hd⟩ := ih (Nat.le_of_succ_le hk)
      have hr := h1.reachable h
      have hle := (reachable_within (task_reachable_now hr k)).1
      obtain ⟨s, hs, ho⟩ := way_forward (task_reachable_now hr k)
        ((w1.log (N.source k)).length - (w1.task k).offset) (by omega)
      obtain ⟨w2, h2, ht, hl⟩ := run_task hr hk hs
      refine ⟨w2, h1.trans h2, fun i hi => ?_⟩
      -- Task k does not write to the channels of the tasks up to k.
      have quiet : ¬ (N.processor k).Writes (N.source i) :=
        fun hw => by have := N.acyclic k i hk (by omega) hw; omega
      rw [hl _ quiet, ht]
      by_cases hik : i = k
      · subst hik; rw [update_same, ho]; omega
      · rw [update_other _ _ hik]; exact hd i (by omega)
  exact this N.tasks (Nat.le_refl _)

/-! ## The result does not depend on timing -/

omit [DecidableEq C] in
theorem outputFrom_flatMap {p : Processor K V M (C × M)} {g : M → List (C × M)}
    (hg : ∀ t m, (p.step t m).2 = g m) (l : List M) :
    outputFrom p (recordAt l) 0 l.length = l.flatMap g := by
  have : ∀ k, k ≤ l.length → outputFrom p (recordAt l) 0 k = (l.take k).flatMap g := by
    intro k
    induction k with
    | zero => intro _; simp [outputFrom]
    | succ k ih =>
      intro hk
      rw [outputFrom, ih (Nat.le_of_succ_le hk), hg, List.take_succ_eq_append_getElem hk,
        List.flatMap_append, Nat.zero_add]
      simp [recordAt, List.getD, List.getElem?_eq_getElem hk]
  simpa using this l.length (Nat.le_refl _)

/-- The content of each channel after the first tasks of the topology, computed without any tasks, offsets
or checkpoints: `g i` is what task `i` writes for a record. -/
def expected (N : Network K V M C) (g : Nat → M → List (C × M)) (external : C → List M) :
    Nat → C → List M
  | 0, c => external c
  | i + 1, c =>
    expected N g external i c ++ sent c ((expected N g external i (N.source i)).flatMap (g i))

/-- **The topology computes what it should.** When everything is processed, a channel has exactly the
records that it has to have, no matter in which order the tasks ran and how often they crashed.

`up` are the tasks that the channel gets its records from, directly or through others. Their output has to
depend on the record only, like that of filters and rekeying: `g i` is what task `i` writes for a record.
The other tasks may do what they want. See `Changelog` for aggregations that send their results on. -/
theorem drained_content (h : WorldReachable N w) (hd : Drained N w) {up : Nat → Prop} {c : C}
    (hup : ∀ i j, i < N.tasks → j < N.tasks → up j → (N.processor i).Writes (N.source j) → up i)
    (hc : ∀ i, i < N.tasks → (N.processor i).Writes c → up i) {g : Nat → M → List (C × M)}
    (hg : ∀ i, i < N.tasks → up i → ∀ t m, ((N.processor i).step t m).2 = g i m)
    (hf : ∀ i, i < N.tasks → up i → ∀ t d, (N.processor i).flush t d = [])
    (hno : ∀ i, ¬ up i → ∀ m, g i m = []) :
    (w.log c).Perm (expected N g w.external N.tasks c) := by
  have key : ∀ n, n ≤ N.tasks → ∀ c, (∀ i, i < N.tasks → (N.processor i).Writes c → up i) →
      (w.external c ++ (List.range n).flatMap fun i => sent c (w.task i).output).Perm
        (expected N g w.external n c) := by
    intro n
    induction n with
    | zero => intro _ c _; simp [expected]
    | succ n ih =>
      intro hn c hc
      rw [List.range_succ, List.flatMap_append, ← List.append_assoc, expected]
      refine (ih (Nat.le_of_succ_le hn) c hc).append ?_
      simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
      by_cases hu : up n
      · -- The channel that task n reads is complete: nobody after task n writes to it.
        have complete : (w.log (N.source n)).Perm (expected N g w.external n (N.source n)) := by
          refine (channel_content h _).trans
            (.trans (.of_eq ?_) (ih (Nat.le_of_succ_le hn) _ fun i hi hw => hup i n hi hn hu hw))
          congr 1
          have : ∀ m, n ≤ m → m ≤ N.tasks →
              ((List.range m).flatMap fun i => sent (N.source n) (w.task i).output) =
                (List.range n).flatMap fun i => sent (N.source n) (w.task i).output := by
            intro m
            induction m with
            | zero => intro h0 _; have : n = 0 := by omega
                      subst this; rfl
            | succ m ihm =>
              intro h1 h2
              by_cases hm : n = m + 1
              · rw [hm]
              · rw [List.range_succ, List.flatMap_append, ihm (by omega) (by omega)]
                have : sent (N.source n) (w.task m).output = [] := by
                  apply sent_eq_nil
                  intro x hx he
                  have hw := output_writes (task_reachable_now h m) hx
                  have := N.acyclic m n h2 hn (he ▸ hw)
                  omega
                simp [this]
          exact this N.tasks (Nat.le_of_succ_le hn) (Nat.le_refl _)
        rw [(task_output h n (hf n hn hu)).2, hd n hn, outputFrom_flatMap (hg n hn hu)]
        exact (perm_flatMap complete (g n)).filterMap _
      · have h1 : sent c (w.task n).output = [] := sent_eq_nil fun x hx he =>
          hu (hc n hn (he ▸ output_writes (task_reachable_now h n) hx))
        have h2 : (expected N g w.external n (N.source n)).flatMap (g n) = [] := by
          rw [List.flatMap_eq_nil_iff]; exact fun m _ => hno n hu m
        rw [h1, h2]; exact .refl _
  exact (channel_content h c).trans (key N.tasks (Nat.le_refl _) c hc)
end

end KStreams
