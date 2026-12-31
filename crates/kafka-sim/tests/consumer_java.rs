//! Our consumer and the one of Java in the same groups, with a real broker: `--features containers`.
#![cfg(feature = "containers")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

use kafka_client::assignor::Strategy;
use kafka_client::consumer::{Event, GroupProtocol, OffsetReset};
use kafka_client::{Client, Consumer, ConsumerConfig};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::core::ExecCommand;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const PARTITIONS: usize = 6;
const SOME_TIME: Duration = Duration::from_secs(60);

struct Broker {
    container: ContainerAsync<Kafka>,
    brokers: String,
}

impl Broker {
    async fn start() -> Self {
        let image = Kafka::default().with_jvm_image().with_tag("4.1.1");
        // A new group does not have to wait for others.
        let image = image.with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");
        let container = image.start().await.unwrap();
        let port = container.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        Broker {
            container,
            brokers: format!("127.0.0.1:{port}"),
        }
    }

    async fn client(&self) -> Client {
        Client::connect(&self.brokers, "ours").await.unwrap()
    }

    /// Runs it in the container, where the tools of Kafka are, and returns what it writes.
    async fn shell(&self, command: String) -> String {
        let command = command.replace("kafka-", "/opt/kafka/bin/kafka-");
        let command = ExecCommand::new(["bash", "-c", &command]);
        let mut done = self.container.exec(command).await.unwrap();
        let out = done.stdout_to_vec().await.unwrap();
        String::from_utf8(out).unwrap()
    }

    async fn write(&self, topic: &str, numbers: std::ops::RangeInclusive<u32>) {
        let (from, to) = numbers.into_inner();
        self.shell(format!(
            "seq {from} {to} | sed 's/.*/&:&/' | kafka-console-producer.sh --bootstrap-server localhost:9093 \
             --topic {topic} --property parse.key=true --property key.separator=:"
        ))
        .await;
    }
}

/// Partition of each record that somebody has read, by its number.
type Seen = BTreeMap<u32, Vec<i32>>;

/// A console consumer that ends after some time.
fn java(
    broker: &Arc<Broker>,
    topic: &str,
    group: &str,
    settings: &str,
    seconds: u32,
) -> JoinHandle<Seen> {
    let settings = settings.split_whitespace();
    let settings: String = settings
        .map(|s| format!(" --consumer-property {s}"))
        .collect();
    let command = format!(
        "timeout {seconds} kafka-console-consumer.sh --bootstrap-server localhost:9093 --topic {topic} --group {group} \
         --from-beginning --property print.partition=true{settings} 2>/tmp/{group}.log; cat /tmp/{group}.log >&2"
    );
    let broker = broker.clone();
    tokio::spawn(async move {
        let mut seen = Seen::new();
        for line in broker.shell(command).await.lines() {
            let Some((partition, value)) = line.split_once('\t') else {
                continue;
            };
            let partition = partition.strip_prefix("Partition:").unwrap();
            let number = value.parse().unwrap();
            seen.entry(number)
                .or_default()
                .push(partition.parse().unwrap());
        }
        seen
    })
}

/// Our own consumer, which commits after each poll.
struct Ours {
    /// How many partitions it has.
    assigned: watch::Receiver<usize>,
    seen: Arc<Mutex<Seen>>,
    events: Arc<Mutex<Vec<Event>>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Ours {
    async fn start(broker: &Broker, topic: &str, config: ConsumerConfig) -> Self {
        let mut consumer = Consumer::new(broker.client().await, config).unwrap();
        consumer.subscribe([topic]).unwrap();
        let (stop, mut stopped) = oneshot::channel();
        let (tx, assigned) = watch::channel(0);
        let (seen, events) = (
            Arc::<Mutex<Seen>>::default(),
            Arc::<Mutex<Vec<Event>>>::default(),
        );
        let (all, told) = (seen.clone(), events.clone());
        let task = tokio::spawn(async move {
            loop {
                let event = tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    event = consumer.event() => event.unwrap(),
                };
                match event {
                    Event::Records(records) => {
                        for r in records.iter() {
                            let r = r.unwrap();
                            let number = std::str::from_utf8(r.value.unwrap()).unwrap();
                            let mut all = all.lock().await;
                            let number = number.parse().unwrap();
                            all.entry(number).or_default().push(r.partition);
                        }
                        // It can be in the middle of a rebalance, and is tried again with the next one.
                        let _ = consumer.commit().await;
                    }
                    event => {
                        if let Event::Revoked(_) = event {
                            consumer.commit().await.unwrap();
                        }
                        told.lock().await.push(event);
                    }
                }
                tx.send_replace(consumer.assignment().len());
            }
            consumer.commit().await.unwrap();
            consumer.close().await;
        });
        Ours {
            assigned,
            seen,
            events,
            stop,
            task,
        }
    }

    async fn has(&mut self, partitions: usize) {
        let wait = self.assigned.wait_for(|n| *n == partitions);
        if timeout(SOME_TIME, wait).await.is_err() {
            let events = self.events.lock().await;
            panic!("it never has {partitions} partitions: {events:?}");
        }
    }

    async fn stop(self) -> (Seen, Vec<Event>) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap();
        let seen = self.seen.lock().await.clone();
        let events = self.events.lock().await.clone();
        (seen, events)
    }
}

static NEXT: AtomicU32 = AtomicU32::new(0);

/// Both share the partitions, whoever comes first, and each record is read once.
async fn together(broker: &Arc<Broker>, config: ConsumerConfig, settings: &str) -> Vec<Vec<Event>> {
    let mut events = Vec::new();
    for ours_first in [true, false] {
        let name = format!("g{}", NEXT.fetch_add(1, Relaxed));
        println!("{name}: ours first: {ours_first}, Java with {settings:?}");
        let client = broker.client().await;
        client
            .create_topic(&name, PARTITIONS as i32, 1, &[])
            .await
            .unwrap();
        broker.write(&name, 1..=100).await;
        let config = ConsumerConfig {
            group_id: Some(name.clone()),
            auto_offset_reset: OffsetReset::Earliest,
            enable_auto_commit: Some(false),
            ..config.clone()
        };
        let (mut ours, theirs) = if ours_first {
            let mut ours = Ours::start(broker, &name, config).await;
            ours.has(PARTITIONS).await;
            broker.write(&name, 101..=200).await;
            (ours, java(broker, &name, &name, settings, 40))
        } else {
            let theirs = java(broker, &name, &name, settings, 45);
            // Until it has everything.
            let describe = format!(
                "kafka-consumer-groups.sh --bootstrap-server localhost:9093 --describe --members --group {name}"
            );
            while !broker
                .shell(describe.clone())
                .await
                .contains(&format!(" {PARTITIONS} "))
            {
                sleep(Duration::from_millis(500)).await;
            }
            broker.write(&name, 101..=200).await;
            (Ours::start(broker, &name, config).await, theirs)
        };
        ours.has(PARTITIONS / 2).await;
        // A cooperative rebalance needs two rounds.
        sleep(Duration::from_secs(3)).await;
        ours.has(PARTITIONS / 2).await;
        broker.write(&name, 201..=1000).await;
        // Java leaves, and we get all of it.
        ours.has(PARTITIONS).await;
        let theirs = theirs.await.unwrap();
        broker.write(&name, 1001..=1100).await;
        sleep(Duration::from_secs(3)).await;
        let (seen, told) = ours.stop().await;
        println!(
            "{name}: {} records here, {} there, {told:?}",
            seen.len(),
            theirs.len()
        );
        assert!(!seen.is_empty() && !theirs.is_empty());
        for n in 1..=1100 {
            let both = [&seen, &theirs].map(|s| s.get(&n).map_or(0, Vec::len));
            assert_eq!(both[0] + both[1], 1, "{n}: {both:?}");
        }
        // While both were there, each partition had one owner.
        let of = |seen: &Seen| -> std::collections::BTreeSet<i32> {
            seen.range(201..=1000)
                .flat_map(|(_, p)| p.clone())
                .collect()
        };
        assert_eq!(
            (of(&seen).len(), of(&theirs).len()),
            (PARTITIONS / 2, PARTITIONS / 2)
        );
        assert!(of(&seen).is_disjoint(&of(&theirs)));
        events.push(told);
    }
    events
}

fn classic(strategies: &[Strategy]) -> ConsumerConfig {
    ConsumerConfig {
        partition_assignment_strategy: strategies.to_vec(),
        ..ConsumerConfig::default()
    }
}

fn java_class(strategy: Strategy) -> &'static str {
    match strategy {
        Strategy::Range => "RangeAssignor",
        Strategy::RoundRobin => "RoundRobinAssignor",
        Strategy::Sticky => "StickyAssignor",
        Strategy::CooperativeSticky => "CooperativeStickyAssignor",
    }
}

#[tokio::test]
async fn in_a_group_with_java() {
    let broker = Arc::new(Broker::start().await);
    // All at once, because each of them waits a lot.
    let each = Strategy::ALL.map(async |strategy| {
        let class = java_class(strategy);
        let settings =
            format!("partition.assignment.strategy=org.apache.kafka.clients.consumer.{class}");
        let events = together(&broker, classic(&[strategy]), &settings).await;
        if strategy == Strategy::CooperativeSticky {
            // We were first, and have given up only what Java has got.
            let first = events[0].iter().find_map(|e| match e {
                Event::Revoked(partitions) => Some(partitions.len()),
                _ => None,
            });
            assert_eq!(first, Some(PARTITIONS / 2));
        }
    });
    // With the defaults of both.
    let defaults = together(&broker, ConsumerConfig::default(), "");
    futures::join!(futures::future::join_all(each), defaults);
}

#[tokio::test]
async fn in_a_group_with_java_that_the_broker_assigns() {
    let broker = Arc::new(Broker::start().await);
    let new = ConsumerConfig {
        group_protocol: GroupProtocol::Consumer,
        ..ConsumerConfig::default()
    };
    futures::join!(
        together(&broker, new.clone(), "group.protocol=consumer"),
        // Groups that are on their way from one protocol to the other.
        together(&broker, new, "group.protocol=classic"),
        together(
            &broker,
            classic(&[Strategy::Range]),
            "group.protocol=consumer"
        ),
    );
}
