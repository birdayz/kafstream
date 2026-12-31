import KStreams.ClassicGroupParity

/-! Task assignment (R-20, R-21). The decision is for one generation. Ownership.lean covers
instances still acting on older decisions. -/
namespace KStreams.Assignment

/-- The assignor is arbitrary. Keys are the member IDs of its ordered map. -/
structure Plan where
  keys : List Nat
  tasks : Nat → List Nat

def accepted (members tasks : List Nat) (p : Plan) : Prop :=
  p.keys = members ∧ (p.keys.flatMap p.tasks).Perm tasks

/-- No task twice, and precisely the requested tasks are assigned to a group member. -/
theorem exact_coverage {members tasks : List Nat} {p : Plan} (hs : tasks.Nodup)
    (ok : accepted members tasks p) :
    (members.flatMap p.tasks).Nodup ∧
    ∀ t, t ∈ tasks ↔ ∃ m, m ∈ members ∧ t ∈ p.tasks m := by
  obtain ⟨rfl, h⟩ := ok
  exact ⟨h.nodup_iff.mpr hs, fun _ => h.mem_iff.symm.trans List.mem_flatMap⟩

/-- Disjoint protocol names. Model the sorted map and custom ID by their exact bytes. -/
inductive Protocol where
  | sticky | weighted (weights : String) | custom (id : String)
  deriving DecidableEq

/-- Every member offers a singleton. Even a static restart that would skip the leader has to join. -/
def restart (group offer : Protocol) (cached : Plan) : Option Plan :=
  let reply := ClassicGroupParity.admit true true true true false (decide (group = offer)) false .active
  if reply.1 = .ok then some cached else none

theorem reuse {group offer : Protocol} {cached p : Plan} (h : restart group offer cached = some p) :
    group = offer ∧ cached = p := by
  by_cases same : group = offer <;> simp [restart, same, ClassicGroupParity.admit] at h ⊢
  exact h

/-- Load spread starts at zero. Each weighted placement preserves a spread of at most the
largest task, independent of how ties are resolved or which tasks fill the resulting quotas. -/
theorem weighted_step {M : Type} [DecidableEq M] (load : M → Nat) (m : M) (weight largest : Nat)
    (before : ∀ i j, load i ≤ load j + largest) (light : ∀ i, load m ≤ load i) (hw : weight ≤ largest) :
    let next := fun i => if i = m then load i + weight else load i
    ∀ i j, next i ≤ next j + largest := by
  intro next i j
  have b := before i j
  have l := light j
  dsimp [next]
  split <;> split <;> subst_vars <;> omega

end KStreams.Assignment
