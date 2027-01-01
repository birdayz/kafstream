//! Spreads tasks over instances.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use serde::de::{Deserializer, MapAccess, Visitor};

use crate::{Result, TaskId};

/// Group member ID to tasks. Includes members with no tasks.
pub type Assignment = BTreeMap<String, Vec<TaskId>>;

/// A task assignment strategy with its own settings. Pass it to [`Assignor::Custom`].
pub trait TaskAssignor: std::fmt::Debug + Send + Sync {
    /// A stable, nonempty ID for this algorithm, its version **and** its settings.
    /// Sent to Kafka, so do not include secrets. Change it when assignment decisions change.
    fn id(&self) -> String;

    /// Called on the group leader. Return the same members, with every task assigned exactly once.
    /// Previous ownership is a hint: a task may be missing, obsolete or claimed by several members.
    /// Must be deterministic, fast and free of side effects. On failure the leader sends each member
    /// an error instead of a plan. Members that receive it stop. A rebalance can replace the decision
    /// before delivery, so returning an error does not guarantee that the whole group stops.
    fn assign(&self, tasks: &[TaskId], members: &Assignment) -> Result<Assignment>;
}

/// How [`Config::assignor`](crate::Config::assignor) divides tasks. All instances must agree.
/// To change the strategy or its settings, stop all instances and wait for the group to empty,
/// including the session timeout for static members.
///
/// ```
/// use kafstream::{Assignor, Config};
/// let mut config = Config::new("localhost:9092", "s3://bucket/state");
/// config.assignor = Assignor::Weighted { weights: [("catalog".into(), 20)].into() };
/// ```
#[derive(Debug, Clone, Default)]
pub enum Assignor {
    /// Balance counts per sub-topology and overall, keeping tasks where possible.
    #[default]
    Sticky,
    /// Spread the heaviest tasks first, balancing total weight rather than task count.
    Weighted {
        /// Positive cost per task by sub-topology (alphabetically first source). Unlisted tasks cost one.
        weights: BTreeMap<String, u32>,
    },
    /// An application-defined strategy. No registration needed.
    Custom(Arc<dyn TaskAssignor>),
}

impl Assignor {
    pub(crate) fn parse(kind: Option<&str>, weights: Option<&str>) -> Result<Self> {
        match (kind.unwrap_or("sticky"), weights) {
            ("sticky", None) => Ok(Self::Sticky),
            ("sticky", Some(_)) => {
                bail!("KSTREAMS_ASSIGNOR_WEIGHTS requires KSTREAMS_ASSIGNOR=weighted")
            }
            ("weighted", None) => {
                bail!("KSTREAMS_ASSIGNOR=weighted requires KSTREAMS_ASSIGNOR_WEIGHTS")
            }
            ("weighted", Some(json)) => {
                let mut de = serde_json::Deserializer::from_str(json);
                let weights = de
                    .deserialize_map(Weights)
                    .context("KSTREAMS_ASSIGNOR_WEIGHTS")?;
                de.end().context("KSTREAMS_ASSIGNOR_WEIGHTS")?;
                check_weights(&weights, |_| true).context("KSTREAMS_ASSIGNOR_WEIGHTS")?;
                Ok(Self::Weighted { weights })
            }
            (other, _) => bail!("unknown KSTREAMS_ASSIGNOR {other:?}, expected sticky or weighted"),
        }
    }

    // Kafka checks this even on static restarts that reuse an assignment without consulting the leader.
    pub(crate) fn protocol(&self, subs: &[&str]) -> Result<String> {
        let name = match self {
            Self::Sticky => return Ok("kstreams-1".into()),
            Self::Weighted { weights } => {
                check_weights(weights, |name| subs.contains(&name))?;
                format!("kstreams-weighted-1:{}", serde_json::to_string(weights)?)
            }
            Self::Custom(strategy) => {
                let id = strategy.id();
                ensure!(!id.trim().is_empty(), "a custom assignor needs an ID");
                format!("kstreams-custom-1:{id}")
            }
        };
        ensure!(
            name.len() <= i16::MAX as usize,
            "assignor protocol exceeds 32767 bytes"
        );
        Ok(name)
    }

    /// Compute and check a plan just as the group leader does. Can be used to try a strategy offline.
    pub fn assign(&self, tasks: &[TaskId], members: &Assignment) -> Result<Assignment> {
        ensure!(!members.is_empty(), "no group members");
        let plan = match self {
            Self::Sticky => spread(tasks, members, None),
            Self::Weighted { weights } => {
                let subs: BTreeSet<_> = tasks.iter().map(|t| t.sub.as_str()).collect();
                check_weights(weights, |name| subs.contains(name))?;
                spread(tasks, members, Some(weights))
            }
            Self::Custom(strategy) => strategy.assign(tasks, members)?,
        };
        ensure!(
            plan.keys().eq(members.keys()),
            "assignor changed the group members"
        );
        let mut pending: BTreeSet<_> = tasks.iter().collect();
        ensure!(pending.len() == tasks.len(), "duplicate task in topology");
        for task in plan.values().flatten() {
            ensure!(
                pending.remove(task),
                "assignor returned duplicate or unknown task {task}"
            );
        }
        if let Some(task) = pending.first() {
            bail!("assignor omitted task {task}");
        }
        Ok(plan)
    }
}

fn check_weights(weights: &BTreeMap<String, u32>, known: impl Fn(&str) -> bool) -> Result<()> {
    ensure!(
        !weights.is_empty(),
        "expected at least one sub-topology weight"
    );
    for (sub, weight) in weights {
        ensure!(!sub.trim().is_empty(), "empty sub-topology name");
        ensure!(*weight > 0, "weight for {sub:?} must be positive");
        ensure!(known(sub), "weight for unknown sub-topology {sub:?}");
    }
    Ok(())
}

// A plain map would silently discard duplicate settings, even invalid ones.
struct Weights;

impl<'de> Visitor<'de> for Weights {
    type Value = BTreeMap<String, u32>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON object of sub-topology weights")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut weights = BTreeMap::new();
        while let Some((sub, weight)) = map.next_entry()? {
            if weights.insert(sub, weight).is_some() {
                return Err(serde::de::Error::custom("duplicate sub-topology"));
            }
        }
        Ok(weights)
    }
}

/// Set quotas per sub-topology, heaviest first.
/// Both keep previous owners up to those quotas before distributing the rest.
fn spread(
    tasks: &[TaskId],
    members: &Assignment,
    weights: Option<&BTreeMap<String, u32>>,
) -> Assignment {
    let owned: Vec<HashSet<_>> = members.values().map(|o| o.iter().collect()).collect();
    let mut out: Vec<Vec<TaskId>> = vec![Vec::new(); members.len()];
    let mut groups = BTreeMap::new();
    for t in tasks {
        let weight = weights.and_then(|w| w.get(&t.sub)).copied().unwrap_or(1);
        let key = (Reverse(weight), t.sub.as_str());
        groups.entry(key).or_insert_with(Vec::new).push(t);
    }
    let mut load = vec![0u128; members.len()];
    for ((Reverse(weight), _), tasks) in &groups {
        let keeps: Vec<_> = owned
            .iter()
            .map(|o| tasks.iter().filter(|t| o.contains(**t)).count())
            .collect();
        let mut quota = vec![0usize; members.len()];
        if weights.is_some() {
            for _ in tasks {
                let m = (0..members.len())
                    .min_by_key(|&m| {
                        (
                            load[m],
                            quota[m],
                            Reverse(keeps[m].saturating_sub(quota[m])),
                            m,
                        )
                    })
                    .expect("at least one member");
                quota[m] += 1;
                load[m] += u128::from(*weight);
            }
        } else {
            // The remainder goes to those with the fewest tasks so far, then to those that keep the most.
            let mut order: Vec<usize> = (0..members.len()).collect();
            order.sort_by_key(|&m| (out[m].len(), Reverse(keeps[m]), m));
            quota.fill(tasks.len() / members.len());
            for m in order.iter().take(tasks.len() % members.len()) {
                quota[*m] += 1;
            }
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
    // Reclaimed and newly acquired tasks have the same order on the next assignment.
    if weights.is_some() {
        for assigned in &mut out {
            assigned.sort();
        }
    }
    members.keys().cloned().zip(out).collect()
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

    fn moved(before: &Assignment, after: &Assignment) -> usize {
        let had = |id: &str, t: &TaskId| before.iter().any(|(i, ts)| i == id && ts.contains(t));
        after
            .iter()
            .map(|(id, ts)| ts.iter().filter(|t| !had(id, t)).count())
            .sum()
    }

    fn check(all: &[TaskId], got: &Assignment) {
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
        let sticky = |members: &Assignment| Assignor::Sticky.assign(&all, members).unwrap();
        let one = sticky(&Assignment::from([("x".into(), vec![])]));
        check(&all, &one);
        let mut members = one.clone();
        members.insert("y".into(), vec![]);
        let two = sticky(&members);
        check(&all, &two);
        assert!(moved(&one, &two) <= 33);
        // Nothing changes without a reason.
        assert_eq!(sticky(&two), two);
        // x leaves
        let mut rest = two;
        rest.remove("x");
        let back = sticky(&rest);
        check(&all, &back);
    }

    #[test]
    fn weighing_tasks_keeps_heavy_ones_apart() {
        let all = tasks(&[("orders", 26), ("catalog", 1), ("prices", 1)]);
        let weights = BTreeMap::from([("catalog".into(), 12), ("prices".into(), 12)]);
        let strategy = Assignor::Weighted {
            weights: weights.clone(),
        };
        let mut members = (0..5).map(|i| (format!("m{i}"), vec![])).collect();
        let plan = strategy.assign(&all, &members).unwrap();
        for assigned in plan.values() {
            let load: u32 = assigned
                .iter()
                .map(|t| weights.get(&t.sub).copied().unwrap_or(1))
                .sum();
            assert!((8..=12).contains(&load));
            if load == 12 {
                assert_eq!(assigned.len(), 1);
            }
        }
        assert_eq!(strategy.assign(&all, &plan).unwrap(), plan);
        members = plan.clone();
        members.insert("m5".into(), vec![]);
        let more = strategy.assign(&all, &members).unwrap();
        // Nobody needs to move except to the newcomer.
        for (m, had) in &plan {
            assert!(more[m].iter().all(|t| had.contains(t)));
        }
    }

    #[test]
    fn equal_weight_sub_topologies_are_spread_individually() {
        let all = tasks(&[("orders", 18), ("totals", 16)]);
        let strategy = Assignor::Weighted {
            weights: [("orders".into(), 2), ("totals".into(), 2)].into(),
        };
        let members = (0..5).map(|i| (format!("m{i}"), vec![])).collect();
        let plan = strategy.assign(&all, &members).unwrap();
        for assigned in plan.values() {
            for sub in ["orders", "totals"] {
                assert!((3..=4).contains(&assigned.iter().filter(|t| t.sub == sub).count()));
            }
        }
        let mut partial = plan.clone();
        partial.values_mut().for_each(|v| {
            v.remove(0);
        });
        let restored = strategy.assign(&all, &partial).unwrap();
        assert_eq!(strategy.assign(&all, &restored).unwrap(), restored);
    }

    #[test]
    fn weighted_ties_prefer_previous_owners_then_member_id() {
        let all = tasks(&[("a", 1), ("b", 2)]);
        let strategy = Assignor::Weighted {
            weights: [("a".into(), 1)].into(),
        };
        let members = Assignment::from([
            ("first".into(), all[1..].to_vec()),
            ("last".into(), vec![all[0].clone()]),
        ]);
        let plan = strategy.assign(&all, &members).unwrap();
        assert_eq!(plan["first"].len(), 1);
        assert!(plan["last"].contains(&all[0]));
        let empty = Assignment::from([("first".into(), vec![]), ("last".into(), vec![])]);
        let plan = strategy.assign(&all[..1], &empty).unwrap();
        assert_eq!(plan["first"], all[..1]);
    }

    #[test]
    fn settings_are_checked_and_identify_the_protocol() {
        let parse = |s| Assignor::parse(Some("weighted"), s);
        for bad in [
            "{}",
            "{",
            "[]",
            r#"{"a":0}"#,
            r#"{"a":-1}"#,
            r#"{"a":1.5}"#,
            r#"{"":1}"#,
            r#"{"a":2,"a":3}"#,
        ] {
            assert!(parse(Some(bad)).is_err(), "{bad}");
        }
        assert!(parse(None).is_err());
        assert!(Assignor::parse(None, Some("{}")).is_err());
        assert!(Assignor::parse(Some("other"), None).is_err());
        for kind in [None, Some("sticky")] {
            assert_eq!(
                Assignor::parse(kind, None).unwrap().protocol(&[]).unwrap(),
                "kstreams-1"
            );
        }
        let a = parse(Some(r#"{"a": 4, "b": 1}"#)).unwrap();
        let b = parse(Some(r#"{"b":1,"a":4}"#)).unwrap();
        assert!(a.protocol(&["a"]).is_err());
        let members = Assignment::from([("x".into(), vec![])]);
        assert!(a.assign(&tasks(&[("a", 1)]), &members).is_err());
        let subs = &["a", "b"];
        assert_eq!(a.protocol(subs).unwrap(), b.protocol(subs).unwrap());
        let zero = Assignor::Weighted {
            weights: BTreeMap::from([("a".into(), 0)]),
        };
        assert!(zero.protocol(subs).is_err());
    }

    #[derive(Debug)]
    struct Fixed(Assignment, String);

    impl TaskAssignor for Fixed {
        fn id(&self) -> String {
            self.1.clone()
        }

        fn assign(&self, _: &[TaskId], _: &Assignment) -> Result<Assignment> {
            Ok(self.0.clone())
        }
    }

    #[test]
    fn a_custom_assignor_must_cover_the_group_and_tasks_exactly() {
        let all = tasks(&[("a", 2)]);
        let valid = Assignment::from([("x".into(), all.clone()), ("y".into(), vec![])]);
        let fixed = |plan| Assignor::Custom(Arc::new(Fixed(plan, "fixed".into())));
        let run = |plan| fixed(plan).assign(&all, &valid);
        let no_members = Assignor::Sticky
            .assign(&all, &Assignment::new())
            .unwrap_err();
        assert!(no_members.to_string().contains("no group members"));
        let duplicate = [all[0].clone(), all[1].clone(), all[0].clone()];
        let err = fixed(valid.clone()).assign(&duplicate, &valid).unwrap_err();
        assert!(err.to_string().contains("duplicate task in topology"));
        assert_eq!(run(valid.clone()).unwrap(), valid);
        for bad in [
            Assignment::from([("x".into(), all.clone())]),
            Assignment::from([("x".into(), all.clone()), ("z".into(), vec![])]),
            Assignment::from([("x".into(), vec![]), ("y".into(), vec![])]),
            Assignment::from([("x".into(), all.clone()), ("y".into(), all.clone())]),
            Assignment::from([("x".into(), all.clone()), ("y".into(), tasks(&[("b", 1)]))]),
        ] {
            assert!(run(bad).is_err());
        }
    }

    #[tokio::test]
    async fn invalid_assignors_fail_before_connecting() {
        use crate::{App, Config, Topic, Topology};

        let custom = |id| Assignor::Custom(Arc::new(Fixed(Assignment::new(), id)));
        let unknown = Assignor::Weighted {
            weights: [("other".into(), 1)].into(),
        };
        let prefix = "kstreams-custom-1:";
        let id = "a".repeat(i16::MAX as usize - prefix.len() - 2) + "é";
        assert_eq!(custom(id.clone()).protocol(&[]).unwrap().len(), 32767);
        for (assignor, expected) in [
            (unknown, "unknown sub-topology"),
            (custom(" ".into()), "needs an ID"),
            (custom(id + "b"), "exceeds 32767 bytes"),
        ] {
            let t = Topology::new("app");
            t.stream(Topic::<String, u64>::new("in")).count("counts");
            let mut config = Config::new("", "");
            config.assignor = assignor;
            let err = App::new(t, config)
                .run_until(std::future::pending())
                .await
                .unwrap_err();
            assert!(err.to_string().contains(expected), "{err:#}");
        }
    }

    #[test]
    fn more_instances_than_tasks() {
        let all = tasks(&[("a", 2)]);
        let members = (0..5).map(|i| (format!("m{i}"), vec![])).collect();
        let got = Assignor::Sticky.assign(&all, &members).unwrap();
        check(&all, &got);
    }
}
