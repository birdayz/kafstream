//! Spreads tasks over instances.

use std::collections::{BTreeMap, HashSet};

use crate::app::TaskId;

/// Each instance gets the same number of tasks of every sub-topology, give or take one, and keeps as
/// many of its current tasks as that allows. Takes (instance, current tasks).
pub(crate) fn assign_tasks(
    tasks: &[TaskId],
    mut members: Vec<(String, Vec<TaskId>)>,
) -> Vec<(String, Vec<TaskId>)> {
    if members.is_empty() {
        return Vec::new();
    }
    members.sort();
    let owned: Vec<HashSet<TaskId>> = members
        .iter()
        .map(|(_, o)| o.iter().cloned().collect())
        .collect();
    let mut out: Vec<Vec<TaskId>> = vec![Vec::new(); members.len()];
    let mut by_sub: BTreeMap<&str, Vec<&TaskId>> = BTreeMap::new();
    for t in tasks {
        by_sub.entry(&t.sub).or_default().push(t);
    }
    for tasks in by_sub.values() {
        let keeps = |m: usize| tasks.iter().filter(|t| owned[m].contains(**t)).count();
        // The remainder goes to those with the fewest tasks so far, then to those that keep the most.
        let mut order: Vec<usize> = (0..members.len()).collect();
        order.sort_by_key(|m| (out[*m].len(), std::cmp::Reverse(keeps(*m)), *m));
        let mut quota = vec![tasks.len() / members.len(); members.len()];
        for m in order.iter().take(tasks.len() % members.len()) {
            quota[*m] += 1;
        }
        let mut free = Vec::new();
        for t in tasks {
            match (0..members.len()).find(|m| quota[*m] > 0 && owned[*m].contains(*t)) {
                Some(m) => {
                    quota[m] -= 1;
                    out[m].push((*t).clone());
                }
                None => free.push(*t),
            }
        }
        let mut takers = (0..members.len()).flat_map(|m| std::iter::repeat_n(m, quota[m]));
        for t in free {
            out[takers.next().expect("quotas add up")].push(t.clone());
        }
    }
    members.into_iter().map(|(id, _)| id).zip(out).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tasks(subs: &[(&str, i32)]) -> Vec<TaskId> {
        let sub = |(s, n): &(&str, i32)| {
            let s = s.to_string();
            (0..*n).map(move |partition| TaskId {
                sub: s.clone(),
                partition,
            })
        };
        subs.iter().flat_map(sub).collect()
    }

    fn moved(before: &[(String, Vec<TaskId>)], after: &[(String, Vec<TaskId>)]) -> usize {
        let had = |id: &str, t: &TaskId| before.iter().any(|(i, ts)| i == id && ts.contains(t));
        after
            .iter()
            .map(|(id, ts)| ts.iter().filter(|t| !had(id, t)).count())
            .sum()
    }

    fn check(all: &[TaskId], got: &[(String, Vec<TaskId>)]) {
        let mut seen: Vec<_> = got.iter().flat_map(|(_, t)| t.clone()).collect();
        seen.sort();
        let mut all = all.to_vec();
        all.sort();
        assert_eq!(seen, all);
        let sizes: Vec<usize> = got.iter().map(|(_, t)| t.len()).collect();
        assert!(
            sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1,
            "{sizes:?}"
        );
    }

    #[test]
    fn moves_only_what_it_must() {
        let all = tasks(&[("a", 32), ("b", 32), ("c", 1)]);
        let one = assign_tasks(&all, vec![("x".into(), vec![])]);
        check(&all, &one);
        let mut members = one.clone();
        members.push(("y".into(), vec![]));
        let two = assign_tasks(&all, members);
        check(&all, &two);
        assert!(moved(&one, &two) <= 33);
        // Nothing changes without a reason.
        assert_eq!(assign_tasks(&all, two.clone()), two);
        // x leaves
        let rest: Vec<_> = two.iter().filter(|m| m.0 == "y").cloned().collect();
        let back = assign_tasks(&all, rest);
        check(&all, &back);
    }

    #[test]
    fn more_instances_than_tasks() {
        let all = tasks(&[("a", 2)]);
        let got = assign_tasks(&all, (0..5).map(|i| (format!("m{i}"), vec![])).collect());
        check(&all, &got);
    }
}
