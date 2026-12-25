use std::time::Duration;

use testcontainers::{
    core::{CmdWaitFor, ExecCommand},
    runners::AsyncRunner,
    ContainerRequest, GenericImage, ImageExt,
};

use super::*;

type TestResult = Result<(), Box<dyn std::error::Error + 'static>>;

/// Runs a bash script in the container. Returns its output if it succeeds, else its errors.
async fn sh<I: Image>(container: &ContainerAsync<I>, script: &str) -> Result<String, String> {
    let cmd = ExecCommand::new(["bash", "-c", script]).with_cmd_ready_condition(CmdWaitFor::exit());
    let mut result = container.exec(cmd).await.unwrap();
    let stdout = String::from_utf8(result.stdout_to_vec().await.unwrap()).unwrap();
    let stderr = String::from_utf8(result.stderr_to_vec().await.unwrap()).unwrap();
    match result.exit_code().await.unwrap() {
        Some(0) => Ok(stdout),
        _ => Err(stdout + &stderr),
    }
}

/// A container with rpk as a client. In the network `host` it uses the same addresses as this process.
fn client(network: &str) -> ContainerRequest<GenericImage> {
    GenericImage::new(NAME, &format!("{TAG}@{DIGEST}"))
        .with_entrypoint("sleep")
        .with_cmd(["infinity"])
        .with_network(network)
}

/// Creates a topic, and writes and reads a record. `flags` are for the connection.
async fn produce_and_consume<I: Image>(client: &ContainerAsync<I>, flags: &str) {
    let script = format!(
        "set -e; f=({flags}); rpk topic create greetings \"${{f[@]}}\" >&2
         echo hello | rpk topic produce greetings \"${{f[@]}}\" >&2
         timeout 20 rpk topic consume greetings -n 1 -f '%v' \"${{f[@]}}\""
    );
    assert_eq!(sh(client, &script).await.as_deref(), Ok("hello"));
}

/// The status and the body of a GET request.
async fn get(client: &reqwest::Client, url: String, user: Option<(&str, &str)>) -> (u16, String) {
    let mut request = client.get(url);
    if let Some((name, password)) = user {
        request = request.basic_auth(name, Some(password));
    }
    let response = request.send().await.unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}

fn file(files: &[(&str, String)], name: &str) -> String {
    files.iter().find(|f| f.0 == name).unwrap().1.clone()
}

fn files(redpanda: &Redpanda) -> Result<Vec<(&'static str, String)>, String> {
    config::files(redpanda, "127.0.0.1:5555".parse().unwrap(), "ready").map_err(|e| e.to_string())
}

#[test]
fn cluster_properties_win_over_the_defaults() {
    let redpanda = Redpanda::default()
        .with_auto_create_topics()
        .with_sasl(Sasl::new("admin", "secret").with_superuser("a \"b\\", "secret"))
        .with_cluster_property("group_topic_partitions", 16)
        .with_cluster_property("log_compression_type", "zstd");
    let bootstrap = file(&files(&redpanda).unwrap(), ".bootstrap.yaml");
    for line in [
        "auto_create_topics_enabled: true",
        "group_initial_rebalance_delay: 0",
        "group_topic_partitions: 16",
        "log_compression_type: zstd",
        r#"superusers: ["admin", "a \"b\\"]"#,
    ] {
        assert_eq!(
            bootstrap.lines().filter(|l| *l == line).count(),
            1,
            "{line}"
        );
    }
    assert_eq!(bootstrap.matches("group_topic_partitions").count(), 1);
}

#[test]
fn invalid_configurations_are_refused() {
    let default = Redpanda::default;
    for (redpanda, error) in [
        (
            default().with_network_listener("redpanda", 9092),
            "needs another port",
        ),
        (
            default().with_network_listener("redpanda", 0),
            "needs another port",
        ),
        (
            default()
                .with_network_listener("a", 29092)
                .with_network_listener("b", 29092),
            "needs another port",
        ),
        (
            default().with_network_listener("", 29092),
            "not a valid host",
        ),
        (default().with_sasl(Sasl::new("a:b", "secret")), "colon"),
        (
            default().with_sasl(Sasl::new("admin", "")),
            "needs a name and a password",
        ),
        (
            default().with_sasl(Sasl::new("admin", "secret").with_user("a\nb", "secret")),
            "control characters",
        ),
        (
            default().with_sasl(Sasl::new("admin", "secret").with_user("admin", "secret")),
            "two users",
        ),
        (
            default().with_tls("-----BEGIN PRIVATE KEY-----", "-----BEGIN CERTIFICATE-----"),
            "not a certificate",
        ),
        (
            default().with_cluster_property("a", "1\nb: 2"),
            "single line",
        ),
    ] {
        let actual = files(&redpanda).unwrap_err();
        assert!(actual.contains(error), "{actual}");
    }
}

#[tokio::test]
async fn all_apis_work_when_started() -> TestResult {
    let redpanda = Redpanda::default().start().await?;
    let http = reqwest::Client::new();

    // The first request, without retries.
    let registry = redpanda.schema_registry_url().await?;
    let response = http
        .post(format!("{registry}/subjects/orders-value/versions"))
        .header("Content-Type", "application/vnd.schemaregistry.v1+json")
        .body(r#"{"schema": "\"string\""}"#)
        .send()
        .await?;
    assert_eq!(response.status(), 200, "{}", response.text().await?);
    let subjects = get(&http, format!("{registry}/subjects"), None).await;
    assert_eq!(subjects, (200, r#"["orders-value"]"#.into()));

    let host = client("host").start().await?;
    let brokers = redpanda.bootstrap_servers().await?;
    produce_and_consume(&host, &format!("-X brokers={brokers}")).await;

    let admin = redpanda.admin_api_url().await?;
    let (status, body) = get(&http, format!("{admin}/v1/brokers"), None).await;
    assert!(status == 200 && body.contains(r#""node_id":0"#), "{body}");
    let proxy = redpanda.http_proxy_url().await?;
    let (status, body) = get(&http, format!("{proxy}/topics"), None).await;
    assert!(status == 200 && body.contains("greetings"), "{body}");
    Ok(())
}

#[test]
#[cfg(feature = "blocking")]
fn works_with_the_sync_runner() -> TestResult {
    let redpanda = testcontainers::runners::SyncRunner::start(Redpanda::default())?;
    let port = redpanda.get_host_port_ipv4(KAFKA_PORT)?;
    assert_eq!(redpanda.bootstrap_servers()?, format!("127.0.0.1:{port}"));
    for url in [
        redpanda.schema_registry_url()?,
        redpanda.admin_api_url()?,
        redpanda.http_proxy_url()?,
    ] {
        assert!(url.starts_with("http://127.0.0.1:"), "{url}");
    }
    Ok(())
}

#[tokio::test]
async fn sasl_checks_users_and_permissions() -> TestResult {
    let redpanda = Redpanda::default()
        .with_sasl(
            Sasl::new("admin", "it's \"secret\"")
                .with_user("-app", "app $ecret")
                .with_mechanism(ScramMechanism::Sha512)
                .with_admin_api_auth()
                .with_schema_registry_auth()
                .with_http_proxy_auth(),
        )
        .start()
        .await?;
    let host = client("host").start().await?;
    let brokers = redpanda.bootstrap_servers().await?;
    let flags = |user: &str, password: &str, mechanism: &str| {
        format!("-X brokers={brokers} -X user={user} -X 'pass={password}' -X sasl.mechanism={mechanism}")
    };
    let app = flags("-app", "app $ecret", "SCRAM-SHA-512");

    for refused in [
        flags("-app", "wrong", "SCRAM-SHA-512"),
        flags("nobody", "app $ecret", "SCRAM-SHA-512"),
        flags("-app", "app $ecret", "SCRAM-SHA-256"),
        format!("-X brokers={brokers}"),
    ] {
        let result = sh(&host, &format!("timeout 20 rpk cluster info {refused}")).await;
        assert!(result.is_err(), "{refused}: {result:?}");
    }

    // Authenticated, but without ACLs.
    sh(&host, &format!("rpk cluster info {app}")).await?;
    let result = sh(&host, &format!("rpk topic create greetings {app}")).await;
    assert!(result.unwrap_err().contains("AUTHORIZATION_FAILED"));
    // rpk is the superuser in the container.
    let acl = "rpk security acl create --allow-principal User:-app --operation all --topic '*'";
    sh(&redpanda, acl).await?;
    produce_and_consume(&host, &app).await;

    let http = reqwest::Client::new();
    let admin = Some(("admin", "it's \"secret\""));
    for url in [
        redpanda.schema_registry_url().await? + "/subjects",
        redpanda.http_proxy_url().await? + "/topics",
        redpanda.admin_api_url().await? + "/v1/security/users",
    ] {
        assert_eq!(get(&http, url.clone(), admin).await.0, 200, "{url}");
        for refused in [None, Some(("admin", "wrong"))] {
            let (status, body) = get(&http, url.clone(), refused).await;
            assert!([401, 403].contains(&status), "{url}: {status} {body}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn sasl_without_authorization_needs_no_acls() -> TestResult {
    let sasl = Sasl::new("admin", "secret")
        .with_user("app", "secret")
        .without_authorization();
    let redpanda = Redpanda::default().with_sasl(sasl).start().await?;
    let host = client("host").start().await?;
    let brokers = redpanda.bootstrap_servers().await?;
    let app = "-X user=app -X pass=secret -X sasl.mechanism=SCRAM-SHA-256";
    produce_and_consume(&host, &format!("-X brokers={brokers} {app}")).await;
    Ok(())
}

#[tokio::test]
async fn tls_is_used_by_all_apis() -> TestResult {
    let names = ["127.0.0.1".into(), "redpanda-tls".into()];
    let cert = rcgen::generate_simple_self_signed(names)?;
    let network = "testcontainers-redpanda-tls";
    let redpanda = Redpanda::default()
        .with_tls(cert.cert.pem(), cert.signing_key.serialize_pem())
        .with_network_listener("redpanda-tls", 29092)
        .with_network((network, ["redpanda-tls"]))
        .start()
        .await?;
    let brokers = redpanda.bootstrap_servers().await?;
    let tls = "-X tls.enabled=true -X tls.ca=/ca.pem";

    let host = client("host")
        .with_copy_to("/ca.pem", cert.cert.pem().into_bytes())
        .start()
        .await?;
    produce_and_consume(&host, &format!("-X brokers={brokers} {tls}")).await;
    let plain = sh(
        &host,
        &format!("timeout 20 rpk cluster info -X brokers={brokers}"),
    )
    .await;
    assert!(plain.is_err(), "{plain:?}");

    let peer = client(network)
        .with_copy_to("/ca.pem", cert.cert.pem().into_bytes())
        .start()
        .await?;
    sh(
        &peer,
        &format!("rpk cluster info -X brokers=redpanda-tls:29092 {tls}"),
    )
    .await?;

    let ca = reqwest::Certificate::from_pem(cert.cert.pem().as_bytes())?;
    let http = reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .add_root_certificate(ca)
        .build()?;
    for url in [
        redpanda.schema_registry_url().await? + "/subjects",
        redpanda.http_proxy_url().await? + "/topics",
        redpanda.admin_api_url().await? + "/v1/brokers",
    ] {
        assert!(url.starts_with("https://"), "{url}");
        assert_eq!(get(&http, url.clone(), None).await.0, 200, "{url}");
    }
    Ok(())
}

#[tokio::test]
async fn other_containers_use_the_network_listener() -> TestResult {
    let network = "testcontainers-redpanda-listener";
    let _redpanda = Redpanda::default()
        .with_network_listener("redpanda", 29092)
        .with_network((network, ["redpanda"]))
        .start()
        .await?;
    let peer = client(network).start().await?;
    produce_and_consume(&peer, "-X brokers=redpanda:29092").await;
    let subjects = sh(&peer, "curl -sf http://redpanda:8081/subjects").await?;
    assert_eq!(subjects, "[]");
    Ok(())
}

#[tokio::test]
async fn a_network_listener_without_its_alias_fails_the_start() {
    let result = Redpanda::default()
        .with_network_listener("redpanda-without-alias", 29092)
        .start()
        .await;
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("'redpanda-without-alias' of a network listener does not resolve"),
        "{error}"
    );
}

#[tokio::test]
async fn two_containers_at_once_are_independent() -> TestResult {
    let (a, b) = tokio::try_join!(Redpanda::default().start(), Redpanda::default().start())?;
    let host = client("host").start().await?;
    let (a, b) = (a.bootstrap_servers().await?, b.bootstrap_servers().await?);
    assert_ne!(a, b);
    for brokers in [&a, &b] {
        // Creates the topic, which fails if it exists.
        produce_and_consume(&host, &format!("-X brokers={brokers}")).await;
    }
    Ok(())
}

#[tokio::test]
async fn options_reach_the_cluster() -> TestResult {
    let redpanda = Redpanda::default()
        .with_auto_create_topics()
        .with_data_transforms()
        .with_cluster_property("default_topic_partitions", 7)
        .with_cmd([
            "redpanda",
            "start",
            "--mode=dev-container",
            "--smp=2",
            "--memory=2G",
            // The ready check does not depend on the log of Redpanda.
            "--default-log-level=error",
        ])
        .start()
        .await?;
    sh(
        &redpanda,
        "echo hello | rpk topic produce new --allow-auto-topic-creation",
    )
    .await?;
    let topics = sh(&redpanda, "rpk topic list").await?;
    let new: Vec<_> = topics
        .lines()
        .find(|l| l.starts_with("new "))
        .unwrap()
        .split_whitespace()
        .collect();
    assert_eq!(new, ["new", "7", "1"]);
    sh(&redpanda, "rpk transform list").await?;
    let delay = sh(
        &redpanda,
        "rpk cluster config get group_initial_rebalance_delay",
    )
    .await?;
    assert_eq!(delay.trim(), "0");
    Ok(())
}

#[tokio::test]
async fn topics_are_not_created_by_default() -> TestResult {
    let redpanda = Redpanda::default().start().await?;
    let produce = "echo hello | timeout 20 rpk topic produce new --allow-auto-topic-creation";
    let result = sh(&redpanda, produce).await;
    assert!(result.is_err(), "{result:?}");
    Ok(())
}

#[tokio::test]
async fn data_and_users_survive_a_restart() -> TestResult {
    let sasl = Sasl::new("admin", "secret").with_superuser("app", "secret");
    let redpanda = Redpanda::default().with_sasl(sasl).start().await?;
    let host = client("host").start().await?;
    let app = "-X user=app -X pass=secret -X sasl.mechanism=SCRAM-SHA-256";
    let brokers = redpanda.bootstrap_servers().await?;
    produce_and_consume(&host, &format!("-X brokers={brokers} {app}")).await;

    redpanda.stop().await?;
    redpanda.start().await?;
    // Has another port now, which the broker has to advertise.
    let brokers = redpanda.bootstrap_servers().await?;
    let consume = "timeout 20 rpk topic consume greetings -n 1 -f '%v'";
    let value = sh(&host, &format!("{consume} -X brokers={brokers} {app}")).await?;
    assert_eq!(value, "hello");
    Ok(())
}

#[tokio::test]
async fn an_error_of_redpanda_fails_the_start_with_its_log() {
    let result = Redpanda::default()
        .with_cmd(["redpanda", "start", "--no-such-flag"])
        .with_startup_timeout(Duration::from_secs(600))
        .start()
        .await;
    let error = result.unwrap_err().to_string();
    assert!(error.contains("no-such-flag"), "{error}");
}
