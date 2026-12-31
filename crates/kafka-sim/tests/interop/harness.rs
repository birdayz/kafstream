//! Brokers, and the other clients.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use kafka_client::Client;
use kafka_client::admin::{Admin, ListOffsetsOptions, NewTopic, OffsetSpec};
use kafka_client::consumer::IsolationLevel;
use kafka_client::network::{Network, Tcp};
use redpanda::redpanda::{Redpanda, RedpandaAsyncExt};
use serde_json::Value;
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::OnceCell;

/// Who does something.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Who {
    Ours,
    Java,
    Librdkafka,
}

pub const ALL: [Who; 3] = [Who::Ours, Who::Java, Who::Librdkafka];

// The test owns the container until every client has finished.
enum Container {
    Apache { _broker: ContainerAsync<Kafka> },
    Redpanda { _broker: ContainerAsync<Redpanda> },
}

pub struct Broker {
    pub address: String,
    _container: Container,
}

impl Broker {
    pub async fn apache() -> Self {
        // It has one broker, and the defaults are for three.
        let broker = Kafka::default()
            .with_jvm_image()
            .with_tag("4.4.0")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_startup_timeout(Duration::from_secs(180));
        let broker = broker.start().await.expect("Kafka starts");
        let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        Broker {
            address: format!("127.0.0.1:{port}"),
            _container: Container::Apache { _broker: broker },
        }
    }

    pub async fn redpanda() -> Self {
        let broker = Redpanda::default().start().await.expect("Redpanda starts");
        Broker {
            address: broker.bootstrap_servers().await.unwrap(),
            _container: Container::Redpanda { _broker: broker },
        }
    }

    pub async fn client(&self, id: &str) -> Client {
        let client = Client::connect(&self.address, id).await;
        client.expect("can connect")
    }

    pub async fn create_topic(&self, name: &str, partitions: i32, configs: &[(&str, &str)]) {
        let admin = Admin::new(self.client("interop-admin").await);
        let mut topic = NewTopic::new(name, partitions, 1);
        for (key, value) in configs {
            topic = topic.config(*key, *value);
        }
        let created = admin.create_topics([topic]).await.unwrap();
        created[name].as_ref().expect("created");
    }

    /// Where the next record of each partition goes. With `read_committed`, the end of what is decided.
    pub async fn ends(
        &self,
        partitions: &[(String, i32)],
        read_committed: bool,
    ) -> BTreeMap<(String, i32), i64> {
        let admin = Admin::new(self.client("interop-admin").await);
        let specs = partitions.iter().map(|tp| (tp.clone(), OffsetSpec::Latest));
        let options = ListOffsetsOptions {
            isolation_level: if read_committed {
                IsolationLevel::ReadCommitted
            } else {
                IsolationLevel::ReadUncommitted
            },
        };
        let ends = admin.list_offsets_with(specs, options).await.unwrap();
        ends.into_iter()
            .map(|(tp, end)| (tp, end.expect("an end").offset))
            .collect()
    }
}

/// The images of `dev/interop`, built once.
async fn image(who: Who) -> &'static str {
    static JAVA: OnceCell<String> = OnceCell::const_new();
    static LIBRDKAFKA: OnceCell<String> = OnceCell::const_new();
    let (once, directory) = match who {
        Who::Java => (&JAVA, "java"),
        Who::Librdkafka => (&LIBRDKAFKA, "librdkafka"),
        Who::Ours => panic!("that is this program"),
    };
    once.get_or_init(|| async {
        let path = format!(
            "{}/../../dev/interop/{directory}",
            env!("CARGO_MANIFEST_DIR")
        );
        let built = Command::new("docker")
            .args(["build", "--quiet", &path])
            .output()
            .await
            .expect("docker runs");
        let text = String::from_utf8_lossy(&built.stderr);
        assert!(built.status.success(), "{directory}: {text}");
        // Use the immutable ID so another worktree cannot replace the helper while the tests are running.
        String::from_utf8(built.stdout).unwrap().trim().to_owned()
    })
    .await
}

/// A container that goes away with this.
pub struct Running {
    name: String,
    pub child: Child,
}

impl Drop for Running {
    fn drop(&mut self) {
        let finished = matches!(self.child.try_wait(), Ok(Some(_)));
        if !finished {
            let _ = std::process::Command::new("docker")
                .args(["rm", "--force", &self.name])
                .output();
        }
    }
}

/// Starts one command of the other client. It talks on stdin and stdout, and what it logs goes to our stderr.
pub async fn start(who: Who, command: &str, broker: &Broker, args: &[String]) -> Running {
    let image = image(who).await;
    let random: [u8; 8] = Tcp.random()[..8].try_into().unwrap();
    let name = format!("kstreams-interop-{:016x}", u64::from_be_bytes(random));
    let mut docker = Command::new("docker");
    // Both brokers advertise host addresses. The client container does not listen on any port.
    docker.args([
        "run",
        "--rm",
        "--interactive",
        "--init",
        "--network",
        "host",
    ]);
    docker.args(["--name", &name, image]);
    if who == Who::Java {
        docker.arg("Interop");
    }
    docker.arg(command).arg(&broker.address).args(args);
    docker
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let child = docker.spawn().expect("docker runs");
    Running { name, child }
}

/// Runs one command to its end. Each line of `input` and of the result is a JSON value.
pub async fn run(
    who: Who,
    command: &str,
    broker: &Broker,
    args: &[String],
    input: &[Value],
) -> Vec<Value> {
    let mut running = start(who, command, broker, args).await;
    let mut stdin = running.child.stdin.take().unwrap();
    let text: String = input.iter().map(|line| format!("{line}\n")).collect();
    let write = async move {
        stdin.write_all(text.as_bytes()).await.unwrap();
        // Closes it.
        drop(stdin);
    };
    let stdout = running.child.stdout.take().unwrap();
    let read = async {
        let mut lines = BufReader::new(stdout).lines();
        let mut all = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            let value = serde_json::from_str(&line);
            all.push(value.unwrap_or_else(|_| panic!("{who:?} {command}: {line}")));
        }
        all
    };
    let both = async { tokio::join!(write, read).1 };
    let all = tokio::time::timeout(Duration::from_secs(120), both).await;
    let all = all.unwrap_or_else(|_| panic!("{who:?} {command} takes too long"));
    let status = running.child.wait().await.unwrap();
    assert!(status.success(), "{who:?} {command} {args:?}: {status}");
    all
}
