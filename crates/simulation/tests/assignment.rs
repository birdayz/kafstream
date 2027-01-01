//! Task assignment at the application boundary, including the group protocol.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail, ensure};
use kafstream::runtime::World;
use kafstream::{App, Assignment, Assignor, Config, TaskAssignor, TaskId, Topic, Topology};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const LIMIT: Duration = Duration::from_secs(10);

struct Group {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    store: Arc<InMemory>,
}

impl Group {
    fn new() -> Self {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("heavy", 1);
        cluster.create_topic("light", 4);
        Self {
            sim,
            cluster,
            store: Arc::default(),
        }
    }

    fn app(&self, assignor: Assignor, instance: Option<&str>) -> App {
        let t = Topology::new("app");
        for name in ["heavy", "light"] {
            t.stream(Topic::<String, u64>::new(name)).for_each(|_| {});
        }
        let wire = Wire {
            sim: self.sim.clone(),
            host: Arc::new(Host::new(instance.unwrap_or("dynamic").into())),
            cluster: self.cluster.clone(),
        };
        let mut config = Config::new(Cluster::address(), "unused");
        config.instance_id = instance.map(String::from);
        config.assignor = assignor;
        App::new(t, config)
            .world(World::simulated(Arc::new(wire), self.sim.clock(), 1))
            .object_store(self.store.clone())
    }

    fn append(&self, sub: &str, partition: i32) {
        self.cluster.append(
            sub,
            partition,
            self.sim.now_ms(),
            Some(b"k"),
            Some(&0u64.to_be_bytes()),
        );
    }

    async fn process_one(&self, assignor: Assignor, instance: Option<&str>) {
        self.append("heavy", 0);
        let app = self.app(assignor, instance);
        let stats = app.stats();
        app.run_until(tokio::time::sleep(LIMIT)).await.unwrap();
        assert_eq!(stats.snapshot().input, 1);
    }
}

#[derive(Debug, Clone, Copy)]
enum Policy {
    MoveHeavy,
    Invalid(usize),
    Refuse(usize),
}

impl Policy {
    fn strategy(self) -> Assignor {
        Assignor::Custom(Arc::new(self))
    }
}

impl TaskAssignor for Policy {
    fn id(&self) -> String {
        format!("policy-v1-{self:?}")
    }

    fn assign(&self, tasks: &[TaskId], members: &Assignment) -> Result<Assignment> {
        match *self {
            Self::Invalid(n) if members.len() == n => Ok(Assignment::new()),
            Self::Refuse(n) if members.len() == n => bail!("test strategy refused placement"),
            Self::MoveHeavy if members.len() == 2 => {
                let mut plan = members.clone();
                let (new, _) = members.iter().find(|(_, owned)| owned.is_empty()).unwrap();
                let old = members.values().find(|owned| !owned.is_empty()).unwrap();
                ensure!(
                    tasks.len() == 5 && old.len() == 5 && tasks.iter().all(|t| old.contains(t)),
                    "wrong task list or previous assignment"
                );
                for (id, owned) in &mut plan {
                    *owned = tasks
                        .iter()
                        .filter(|t| (id == new) == (t.sub == "heavy"))
                        .cloned()
                        .collect();
                }
                Ok(plan)
            }
            _ => Assignor::Sticky.assign(tasks, members),
        }
    }
}

fn weighted(weight: u32) -> Assignor {
    Assignor::Weighted {
        weights: [("heavy".into(), weight)].into(),
    }
}

const INVALID: &str = "assignor changed the group members";
const REFUSED: &str = "test strategy refused placement";

fn expect_error(result: Result<()>, message: &str) {
    let error = result.unwrap_err();
    assert!(format!("{error:#}").contains(message), "{error:#}");
}

#[tokio::test(start_paused = true)]
async fn a_failed_dynamic_member_leaves_before_returning() {
    for (bad, expected) in [(Policy::Invalid(1), INVALID), (Policy::Refuse(1), REFUSED)] {
        let group = Group::new();
        expect_error(
            group
                .app(bad.strategy(), None)
                .run_until(tokio::time::sleep(LIMIT))
                .await,
            expected,
        );
        // A new ID is incompatible until the previous member leaves (or times out in 45 s).
        group.process_one(Policy::MoveHeavy.strategy(), None).await;
    }
}

#[tokio::test(start_paused = true)]
async fn static_restart_cannot_change_the_assignor() {
    for (original, changed) in [
        (weighted(2), weighted(3)),
        (Policy::Refuse(2).strategy(), Policy::Refuse(3).strategy()),
    ] {
        let group = Group::new();
        let instance = Some("static");
        group.process_one(original.clone(), instance).await;
        for other in [Assignor::Sticky, changed] {
            let result = group
                .app(other, instance)
                .run_until(tokio::time::sleep(LIMIT))
                .await;
            expect_error(result, "InconsistentGroupProtocol");
        }
        group.process_one(original, instance).await;
    }
}

async fn until(ready: impl Fn() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

// The first member has every task when the second joins. Neither leaves the group on stop.
async fn pair(strategy: Assignor, second_gets: Option<&str>) -> [Result<()>; 2] {
    let group = Group::new();
    let start = |id| {
        let app = group.app(strategy.clone(), Some(id));
        let stats = app.stats();
        (
            stats,
            tokio::spawn(app.run_until(tokio::time::sleep(LIMIT * 2))),
        )
    };
    let (a, first) = start("first");
    until(|| a.task_times().len() == 5).await;
    let (b, second) = start("second");
    if let Some(sub) = second_gets {
        let expected = a
            .task_times()
            .into_keys()
            .filter(|t| t.sub == sub)
            .collect::<Vec<_>>();
        until(|| b.task_times().len() >= expected.len()).await;
        for t in a.task_times().keys() {
            group.append(&t.sub, t.partition);
        }
        until(|| a.snapshot().input + b.snapshot().input >= 5).await;
        assert_eq!(b.task_times().into_keys().collect::<Vec<_>>(), expected);
        assert_eq!(b.snapshot().input, expected.len() as u64);
        assert_eq!(a.snapshot().input, 5 - b.snapshot().input);
    }
    [first.await.unwrap(), second.await.unwrap()]
}

#[tokio::test(start_paused = true)]
async fn weighted_and_custom_strategies_control_placement() {
    for (strategy, sub) in [
        (weighted(8), "light"),
        (Policy::MoveHeavy.strategy(), "heavy"),
    ] {
        for result in pair(strategy, Some(sub)).await {
            result.unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn bad_plans_and_errors_stop_both_applications() {
    for (policy, expected) in [(Policy::Invalid(2), INVALID), (Policy::Refuse(2), REFUSED)] {
        for result in pair(policy.strategy(), None).await {
            expect_error(result, expected);
        }
    }
}
