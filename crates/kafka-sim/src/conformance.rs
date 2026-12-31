//! What our client and our proofs expect from Kafka. The simulated one and real ones have to pass the same
//! checks (V-13 in `docs/spec`).

mod consumer_groups;
mod list_offsets;
mod parity_groups;
mod produce_wire;
mod topic_admin_wire;
mod transactions_v2;
mod txn_offset_verification;

pub use consumer_groups::{
    consumer_group_migration_keeps_offsets, consumer_groups_revoke_before_new_ownership,
    consumer_static_members_can_pause_and_resume,
};

pub use list_offsets::list_offsets_search_timestamps;
pub use parity_groups::{
    classic_group_parity, coordinator_batch_parity, legacy_static_replacement_and_group_delete,
};
pub use produce_wire::produce_wire_outcomes;
pub use topic_admin_wire::{metadata_auto_creation_is_opt_in, topic_admin_wire_versions};
pub use transactions_v2::transactions_v2_fence_the_previous_epoch;
pub use txn_offset_verification::completed_legacy_transaction_rejects_a_fresh_offset_commit;

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use kafka_client::client::{EARLIEST, LATEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::conn::Conn;
use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel, PartitionStream};
use kafka_client::group::{self, Assignor, GroupConfig};
use kafka_client::network::{Network, ReadHalf, Socket, WriteHalf};
use kafka_client::producer::{OffsetCommit, Producer};
use kafka_client::records::BatchBuilder;
use kafka_client::security::Login;
use kafka_client::{Client, ClientConfig, Result, Security};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, MetadataRequest, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// A cluster, simulated or real.
#[derive(Clone)]
pub struct Env {
    pub network: Arc<dyn Network>,
    pub brokers: String,
    /// Makes the names of topics and groups different from those of other runs.
    pub run: String,
}

impl Env {
    async fn client(&self) -> Client {
        let network = self.network.clone();
        let client =
            Client::connect_on(network, &self.brokers, "conformance", Security::default()).await;
        client.expect("can connect")
    }

    fn unique(&self, name: &str) -> String {
        static N: AtomicU32 = AtomicU32::new(0);
        format!("{name}-{}-{}", self.run, N.fetch_add(1, Relaxed))
    }
}

pub async fn all(env: Env) {
    api_versions_and_unknown_requests(&env).await;
    transactions(&env).await;
    aborts_take_back_early_records(&env).await;
    batches_that_come_again_are_recognized(&env).await;
    a_lost_reply_allows_a_retry_before_sealing(&env).await;
    offsets_that_come_late_do_no_harm(&env).await;
    pending_offsets_are_not_visible(&env).await;
    ends_include_open_transactions(&env).await;
    old_producers_cannot_do_anything(&env).await;
    offsets_are_visible_after_the_records(&env).await;
    acknowledged_records_are_returned(&env).await;
    forgotten_transactions_time_out(&env).await;
    membership(&env).await;
    static_members_come_back_without_a_rebalance(&env).await;
    a_group_can_refuse_a_member(&env).await;
    ordinary_offsets_and_classic_groups(&env).await;
    partition_count_can_grow(&env).await;
}

// These probes intentionally send a version which Conn::send would reject before writing it.
async fn raw_connection(env: &Env) -> (ReadHalf, WriteHalf) {
    env.network
        .connect(env.brokers.split(',').next().unwrap(), &Socket::default())
        .await
        .unwrap()
}

async fn write_header(w: &mut WriteHalf, api: ApiKey, version: i16, id: i32) {
    let mut frame = BytesMut::new();
    RequestHeader::default()
        .with_request_api_key(api as i16)
        .with_request_api_version(version)
        .with_correlation_id(id)
        .with_client_id(Some(StrBytes::from_static_str("conformance")))
        .encode(&mut frame, api.request_header_version(version))
        .unwrap();
    if api == ApiKey::ApiVersions && version >= 3 {
        ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("conformance"))
            .with_client_software_version(StrBytes::from_static_str("1"))
            .encode(&mut frame, 3)
            .unwrap();
    }
    let mut out = BytesMut::new();
    out.put_i32(frame.len() as i32);
    out.extend_from_slice(&frame);
    w.write_all(&out).await.unwrap();
    w.flush().await.unwrap();
}

async fn api_versions(r: &mut ReadHalf, w: &mut WriteHalf, version: i16) -> ApiVersionsResponse {
    write_header(w, ApiKey::ApiVersions, version, 71).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        let len = r.read_i32().await.unwrap();
        assert!((4..1_000_000).contains(&len));
        let mut frame = vec![0; len as usize];
        r.read_exact(&mut frame).await.unwrap();
        let mut body = Bytes::from(frame);
        assert_eq!(
            ResponseHeader::decode(&mut body, 0).unwrap().correlation_id,
            71
        );
        let response = ApiVersionsResponse::decode(&mut body, 0).unwrap();
        assert!(body.is_empty(), "the fallback response must be exactly v0");
        response
    })
    .await
    .expect("ApiVersions response")
}

fn version_range(response: &ApiVersionsResponse, api: ApiKey) -> (i16, i16) {
    let mut versions = response.api_keys.iter().filter(|v| v.api_key == api as i16);
    let version = versions.next().expect("advertised API range");
    assert!(versions.next().is_none(), "duplicate API range");
    (version.min_version, version.max_version)
}

pub async fn api_versions_and_unknown_requests(env: &Env) {
    let (mut r, mut w) = raw_connection(env).await;
    let too_new = api_versions(&mut r, &mut w, 1000).await;
    assert_eq!(too_new.error_code, ResponseError::UnsupportedVersion.code());
    let supported = api_versions(&mut r, &mut w, 0).await;
    assert_eq!(supported.error_code, 0);
    assert_eq!(
        version_range(&too_new, ApiKey::ApiVersions),
        version_range(&supported, ApiKey::ApiVersions),
    );
    // Redpanda returns its whole table, Apache just the ApiVersions entry.

    let (_, hi) = version_range(&supported, ApiKey::Metadata);
    write_header(&mut w, ApiKey::Metadata, hi + 1, 72).await;
    let got = tokio::time::timeout(Duration::from_secs(10), r.read_i32()).await;
    assert!(
        matches!(&got, Ok(Err(e)) if matches!(e.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset)),
        "the broker should disconnect on an unsupported Metadata version: {got:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn every_era_has_its_own_range() {
    use crate::{Cluster, Era, Host, Sim, network::Wire};

    for (era, api, metadata, produce, fetch) in [
        (Era::Kafka2_1, 2, 7, 7, 10),
        (Era::Kafka2_8, 3, 11, 9, 12),
        (Era::Kafka3_9, 4, 12, 11, 17),
        (Era::Kafka4_1, 4, 13, 13, 18),
    ] {
        let sim = Sim::new(1);
        sim.calm();
        let env = Env {
            network: Arc::new(Wire {
                cluster: Cluster::start_in(sim.clone(), era),
                host: Arc::new(Host::new("test".into())),
                sim: sim.clone(),
            }),
            brokers: Cluster::address(),
            run: "era".into(),
        };
        let (mut r, mut w) = raw_connection(&env).await;
        let got = api_versions(&mut r, &mut w, api + 1).await;
        assert_eq!(got.error_code, ResponseError::UnsupportedVersion.code());
        if era == Era::Kafka2_1 {
            assert!(got.api_keys.is_empty());
        } else {
            assert_eq!(version_range(&got, ApiKey::ApiVersions), (0, api));
            assert_eq!(got.api_keys.len(), 1);
        }
        let got = api_versions(&mut r, &mut w, 0).await;
        assert_eq!(got.error_code, 0);
        assert_eq!(version_range(&got, ApiKey::ApiVersions), (0, api));
        assert_eq!(version_range(&got, ApiKey::Metadata), (0, metadata));
        assert_eq!(version_range(&got, ApiKey::Produce), (3, produce));
        assert_eq!(version_range(&got, ApiKey::Fetch), (4, fetch));
        assert_eq!(sim.failures(), Vec::<String>::new());
    }
}

/// Java: RequestResponseTest.testApiVersionsRequestBeforeV3Validation
/// Java: RequestResponseTest.testValidApiVersionsRequest, RequestResponseTest.testInvalidApiVersionsRequest
pub async fn api_versions_software_fields(env: &Env) {
    let conn = raw_client(env, "software-fields").await;
    for version in 0..3 {
        let reply = conn
            .start(
                &ApiVersionsRequest::default(),
                version,
                Duration::from_secs(10),
            )
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(reply.error_code, 0);
    }
    for version in [3, 4] {
        for (name, release, valid) in [
            ("java@apache_kafka", "0.0.0-SNAPSHOT", false),
            ("apache-kafka-java", "0.0.0@java", false),
            ("-apache-kafka-java", "0.0.0", false),
            ("apache-kafka-java.", "0.0.0", false),
            ("", "1", false),
            ("app", "", false),
            ("é", "1", false),
            ("a", "1+2", false),
            ("a", "1", true),
            ("a.0", "1..1", true),
            ("apache-kafka.java", "0.0.0-SNAPSHOT", true),
            ("apache-kafka-java", "4.1.1", true),
        ] {
            let request = ApiVersionsRequest::default()
                .with_client_software_name(StrBytes::from_static_str(name))
                .with_client_software_version(StrBytes::from_static_str(release));
            let reply = conn
                .start(&request, version, Duration::from_secs(10))
                .unwrap()
                .recv()
                .await
                .unwrap();
            if !valid {
                assert_eq!(
                    reply.error_code,
                    ResponseError::InvalidRequest.code(),
                    "v{version}: {name:?} {release:?}"
                );
                assert!(reply.api_keys.is_empty());
                assert!(reply.supported_features.is_empty());
                assert!(reply.finalized_features.is_empty());
                continue;
            }
            assert_eq!(reply.error_code, 0);
            assert_eq!(version_range(&reply, ApiKey::ApiVersions), (0, 4));
            let group = reply
                .supported_features
                .iter()
                .find(|f| f.name.as_str() == "group.version");
            assert_eq!(group.map(|f| f.min_version), (version == 4).then_some(0));
            assert!(
                reply
                    .finalized_features
                    .iter()
                    .any(|f| f.name.as_str() == "group.version" && f.max_version_level == 1)
            );
        }
    }
}

async fn raw_client(env: &Env, client_id: &str) -> Conn {
    let config = ClientConfig {
        client_id: client_id.into(),
        network: env.network.clone(),
        ..ClientConfig::default()
    };
    Conn::connect(&config, env.brokers.split(',').next().unwrap())
        .await
        .unwrap()
}

/// The two requests are pipelined, so client-side throttling cannot make this check pass.
pub async fn quota_throttles_the_connection(env: &Env, client_id: &str) {
    let conn = raw_client(env, client_id).await;
    let req = MetadataRequest::default()
        .with_topics(Some(vec![]))
        .with_allow_auto_topic_creation(false);
    // Like Kafka's RequestQuotaTest.runUntil: the quota charges processing time, so
    // cheap requests can succeed before the first throttle. Measure only a pair
    // sent together, never a request issued after the client saw the throttle.
    let sample = async {
        loop {
            let (a, b) = (conn.send(&req, 9).unwrap(), conn.send(&req, 9).unwrap());
            let first = a.recv().await.unwrap();
            let received = Instant::now();
            b.recv().await.unwrap();
            if first.throttle_time_ms > 0 {
                return (first.throttle_time_ms, received.elapsed());
            }
        }
    };
    let (millis, elapsed) = tokio::time::timeout(Duration::from_secs(10), sample)
        .await
        .expect("no throttled pair within the request quota probe deadline");
    let advertised = Duration::from_millis(millis as u64);
    // The timer starts at the broker before the first answer crosses the wire.
    assert!(elapsed + Duration::from_millis(50) >= advertised);
}

#[tokio::test(start_paused = true)]
async fn a_quota_can_take_several_requests_to_apply() {
    use crate::{Cluster, Host, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    let env = Env {
        network: Arc::new(Wire {
            cluster: cluster.clone(),
            host: Arc::new(Host::new("test".into())),
            sim,
        }),
        brokers: Cluster::address(),
        run: "quota".into(),
    };
    let probe = quota_throttles_the_connection(&env, "pipeline");
    tokio::pin!(probe);
    // Unthrottled responses alone must neither fail nor pass the check.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut probe)
            .await
            .is_err()
    );
    cluster.set_throttle(Duration::from_secs(1));
    let applied = Instant::now();
    probe.await;
    assert!(applied.elapsed() >= Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn throttled_requests_do_not_run_early() {
    use crate::{Cluster, Host, Sim, network::Wire};
    use kafka_protocol::messages::{CreateTopicsRequest, create_topics_request::CreatableTopic};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    let env = Env {
        network: Arc::new(Wire {
            cluster: cluster.clone(),
            host: Arc::new(Host::new("test".into())),
            sim: sim.clone(),
        }),
        brokers: Cluster::address(),
        run: "throttle".into(),
    };
    let conn = raw_client(&env, "blocked").await;
    let other = raw_client(&env, "other").await;
    cluster.set_throttle(Duration::from_secs(2));
    quota_throttles_the_connection(&env, "pipeline").await;

    let meta = MetadataRequest::default().with_topics(Some(vec![]));
    let first = conn.send(&meta, 9).unwrap();
    let create = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(StrBytes::from_static_str("not-yet").into())
            .with_num_partitions(1)
            .with_replication_factor(1),
    ]);
    let queued = conn.send(&create, 6).unwrap();
    assert_eq!(first.recv().await.unwrap().throttle_time_ms, 2000);
    cluster.set_throttle(Duration::ZERO);
    let unaffected = tokio::time::timeout(
        Duration::from_millis(200),
        other.send(&meta, 9).unwrap().recv(),
    )
    .await;
    assert_eq!(unaffected.unwrap().unwrap().throttle_time_ms, 0);
    assert_eq!(cluster.partitions("not-yet"), 0);
    let res = tokio::time::timeout(Duration::from_secs(3), queued.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res.topics[0].error_code, 0);
    assert_eq!(cluster.partitions("not-yet"), 1);
    assert_eq!(sim.failures(), Vec::<String>::new());
}

async fn sasl_connection(env: &Env, login: Option<Login>) -> Result<Conn> {
    let config = ClientConfig {
        client_id: "conformance-sasl".into(),
        network: env.network.clone(),
        security: Security { tls: None, login },
        ..ClientConfig::default()
    };
    Conn::connect(&config, env.brokers.split(',').next().unwrap()).await
}

/// Both the successful and the rejected credentials reach the broker.
pub async fn sasl_logins(env: &Env, right: Login, wrong: Login) {
    let conn = sasl_connection(env, Some(right)).await.unwrap();
    let metadata = MetadataRequest::default().with_topics(Some(vec![]));
    let response = conn.send(&metadata, 9).unwrap().recv().await.unwrap();
    assert!(!response.brokers.is_empty());
    let wrong = sasl_connection(env, Some(wrong)).await;
    assert!(
        matches!(wrong, Err(kafka_client::Error::Login(_))),
        "wrong credentials must be rejected during login"
    );
}

pub async fn the_sasl_session_ends(env: &Env, login: Login, lifetime: Duration) {
    let metadata = MetadataRequest::default().with_topics(Some(vec![]));
    let conn = sasl_connection(env, Some(login.clone())).await.unwrap();
    conn.send(&metadata, 9).unwrap().recv().await.unwrap();
    tokio::time::sleep(lifetime).await;
    let old = async { conn.send(&metadata, 9)?.recv().await };
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(10), old)
            .await
            .unwrap(),
        Err(kafka_client::Error::Closed),
    ));
    let conn = sasl_connection(env, Some(login)).await.unwrap();
    conn.send(&metadata, 9).unwrap().recv().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn simulated_sasl() {
    use crate::{Cluster, Era, Host, SaslConfig, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let lifetime = Duration::from_secs(2);
    let env = Env {
        network: Arc::new(Wire {
            cluster: Cluster::start_secured(
                sim.clone(),
                Era::default(),
                SaslConfig {
                    passwords: [("user".into(), "test-password".into())].into(),
                    oauth_token: Some("fixture-token".into()),
                    session_lifetime: lifetime,
                    ..Default::default()
                },
            ),
            host: Arc::new(Host::new("test".into())),
            sim: sim.clone(),
        }),
        brokers: Cluster::address(),
        run: "sasl".into(),
    };
    for login in [Login::plain, Login::scram_sha256, Login::scram_sha512] {
        sasl_logins(&env, login("user", "test-password"), login("user", "wrong")).await;
    }
    let bearer =
        |token: &'static str| Login::oauth_bearer(move || async move { Ok(token.to_owned()) });
    sasl_logins(&env, bearer("fixture-token"), bearer("wrong")).await;
    the_sasl_session_ends(&env, Login::plain("user", "test-password"), lifetime).await;
    let unauthenticated = sasl_connection(&env, None).await.unwrap();
    let metadata = MetadataRequest::default().with_topics(Some(vec![]));
    assert!(matches!(
        unauthenticated.send(&metadata, 9).unwrap().recv().await,
        Err(kafka_client::Error::Closed)
    ));
    assert_eq!(sim.failures(), Vec::<String>::new());
}

async fn named_topic(
    conn: &Conn,
    name: &str,
    version: i16,
) -> kafka_protocol::messages::metadata_response::MetadataResponseTopic {
    use kafka_protocol::messages::metadata_request::MetadataRequestTopic;

    let req = MetadataRequest::default().with_topics(Some(vec![
        MetadataRequestTopic::default().with_name(Some(StrBytes::from_string(name.into()).into())),
    ]));
    let mut res = conn.send(&req, version).unwrap().recv().await.unwrap();
    assert_eq!(res.topics.len(), 1);
    res.topics.remove(0)
}

async fn epoch_end(
    conn: &Conn,
    name: &str,
    current: i32,
    epoch: i32,
) -> kafka_protocol::messages::offset_for_leader_epoch_response::EpochEndOffset {
    use kafka_protocol::messages::{
        OffsetForLeaderEpochRequest,
        offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
    };
    let req = OffsetForLeaderEpochRequest::default().with_topics(vec![
        OffsetForLeaderTopic::default()
            .with_topic(StrBytes::from_string(name.into()).into())
            .with_partitions(vec![
                OffsetForLeaderPartition::default()
                    .with_partition(0)
                    .with_current_leader_epoch(current)
                    .with_leader_epoch(epoch),
            ]),
    ]);
    let mut res = conn.send(&req, 4).unwrap().recv().await.unwrap();
    res.topics.remove(0).partitions.remove(0)
}

async fn fetch_epoch(
    conn: &Conn,
    name: &str,
    current: i32,
    last: i32,
    offset: i64,
) -> kafka_protocol::messages::fetch_response::PartitionData {
    use kafka_protocol::messages::{
        FetchRequest,
        fetch_request::{FetchPartition, FetchTopic},
    };
    let req = FetchRequest::default()
        .with_replica_id((-1).into())
        .with_session_epoch(-1)
        .with_max_bytes(1 << 20)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(StrBytes::from_string(name.into()).into())
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_current_leader_epoch(current)
                        .with_last_fetched_epoch(last)
                        .with_fetch_offset(offset)
                        .with_partition_max_bytes(1 << 20),
                ]),
        ]);
    let mut res = conn.send(&req, 12).unwrap().recv().await.unwrap();
    assert_eq!(res.error_code, 0);
    res.responses.remove(0).partitions.remove(0)
}

pub async fn leaders_fence_epochs(env: &Env, diverging_fetch: bool) {
    use kafka_client::client::Lane;

    let topic: Arc<str> = env.unique("leader-epoch").into();
    let client = env.client().await;
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = Producer::idempotent(client.clone(), KafkaCompression::None)
        .await
        .unwrap();
    send(&mut p, &topic, 0, &["one"]).await.unwrap();
    p.flush().await.unwrap();
    let meta = client.any_conn().await.unwrap();
    let meta = named_topic(&meta, &topic, 9).await;
    assert_eq!(meta.error_code, 0);
    let first = &meta.partitions[0];
    let epoch = first.leader_epoch;
    assert!(epoch >= 0);
    let conn = client.conn(first.leader_id.0, Lane::Control).await.unwrap();
    let known = epoch_end(&conn, &topic, epoch, epoch).await;
    assert_eq!(
        (known.error_code, known.leader_epoch, known.end_offset),
        (0, epoch, 1)
    );
    let future = epoch_end(&conn, &topic, epoch + 1, epoch).await;
    assert_eq!(future.error_code, ResponseError::UnknownLeaderEpoch.code());
    use kafka_protocol::messages::{
        ListOffsetsRequest,
        list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    };
    for (current, error) in [
        (epoch, 0),
        (epoch + 1, ResponseError::UnknownLeaderEpoch.code()),
    ] {
        let req = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(StrBytes::from_string(topic.to_string()).into())
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_current_leader_epoch(current)
                            .with_timestamp(LATEST),
                    ]),
            ]);
        let res = conn.send(&req, 5).unwrap().recv().await.unwrap();
        let part = &res.topics[0].partitions[0];
        assert_eq!(part.error_code, error);
        if error == 0 {
            assert_eq!((part.leader_epoch, part.offset), (epoch, 1));
        }
    }
    let future = fetch_epoch(&conn, &topic, epoch + 1, -1, 0).await;
    assert_eq!(future.error_code, ResponseError::UnknownLeaderEpoch.code());
    let data = fetch_epoch(&conn, &topic, epoch, -1, 0).await;
    assert_eq!(data.error_code, 0);
    let bytes = data.records.unwrap();
    assert_eq!(&bytes[12..16], &epoch.to_be_bytes());
    let divergent = fetch_epoch(&conn, &topic, epoch, epoch, 2).await;
    if !diverging_fetch {
        // Redpanda rejects the offset instead of returning Apache Kafka’s diverging_epoch tag.
        assert_eq!(divergent.error_code, ResponseError::OffsetOutOfRange.code());
        return;
    }
    assert_eq!(divergent.error_code, 0);
    assert_eq!(
        (
            divergent.diverging_epoch.epoch,
            divergent.diverging_epoch.end_offset
        ),
        (epoch, 1)
    );
    assert!(divergent.records.is_none_or(|b| b.is_empty()));
}

#[tokio::test(start_paused = true)]
async fn an_unclean_election_diverges() {
    use crate::{Cluster, Host, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    let wire: Arc<dyn Network> = Arc::new(Wire {
        cluster: cluster.clone(),
        host: Arc::new(Host::new("test".into())),
        sim,
    });
    let topic = "epoch-cut";
    cluster.create_topic(topic, 1);
    cluster.append(topic, 0, 0, None, Some(b"first"));
    cluster.append(topic, 0, 0, None, Some(b"second"));
    assert!(cluster.elect_leader(topic, 0, 1));
    assert_eq!(cluster.read(topic, 0).unwrap().len(), 2);
    cluster.append(topic, 0, 0, None, Some(b"third"));
    assert!(cluster.elect_unclean(topic, 0, 2, 1));
    assert_eq!(cluster.read(topic, 0).unwrap().len(), 1);
    let config = ClientConfig {
        client_id: "epochs".into(),
        network: wire.clone(),
        ..ClientConfig::default()
    };
    let conn = Conn::connect(&config, "kafka-2:9092").await.unwrap();
    assert_eq!(
        named_topic(&conn, topic, 9).await.partitions[0].leader_epoch,
        2
    );
    let fenced = epoch_end(&conn, topic, 1, 0).await;
    assert_eq!(fenced.error_code, ResponseError::FencedLeaderEpoch.code());
    let fenced = fetch_epoch(&conn, topic, 1, 1, 3).await;
    assert_eq!(fenced.error_code, ResponseError::FencedLeaderEpoch.code());
    let divergent = fetch_epoch(&conn, topic, 2, 1, 3).await;
    assert_eq!(divergent.error_code, 0);
    assert_eq!(
        (
            divergent.diverging_epoch.epoch,
            divergent.diverging_epoch.end_offset
        ),
        (0, 1)
    );
    cluster.set_diverging_fetch(false);
    let redpanda = fetch_epoch(&conn, topic, 2, 1, 3).await;
    assert_eq!(redpanda.error_code, ResponseError::OffsetOutOfRange.code());
    cluster.append(topic, 0, 0, None, Some(b"replacement"));
    let new = fetch_epoch(&conn, topic, 2, 2, 1).await;
    assert_eq!(new.error_code, 0);
    assert_eq!(&new.records.unwrap()[12..16], &2i32.to_be_bytes());
}

pub async fn topic_ids_survive_no_name_reuse(env: &Env, require_all: bool) {
    use kafka_client::{client::Lane, records::Stamp};
    use kafka_protocol::messages::{
        CreateTopicsRequest, DeleteTopicsRequest, FetchRequest, ProduceRequest,
        create_topics_request::CreatableTopic,
        delete_topics_request::DeleteTopicState,
        fetch_request::{FetchPartition, FetchTopic},
        metadata_request::MetadataRequestTopic,
        produce_request::{PartitionProduceData, TopicProduceData},
    };
    use uuid::Uuid;

    let c = env.client().await;
    let conn = c.any_conn().await.unwrap();
    let has = |api: ApiKey, version: i16| {
        conn.broker_versions(api as i16)
            .is_some_and(|(_, max)| max >= version)
    };
    if !has(ApiKey::Metadata, 10) {
        assert!(
            !require_all,
            "the broker must support topic IDs in Metadata"
        );
        return;
    }
    let topic = env.unique("topic-id");
    let name = StrBytes::from_string(topic.clone()).into();
    let create = CreateTopicsRequest::default()
        .with_timeout_ms(5000)
        .with_topics(vec![
            CreatableTopic::default()
                .with_name(name)
                .with_num_partitions(1)
                .with_replication_factor(1),
        ]);
    let create_topic = async || {
        let response = conn.send(&create, 7).unwrap().recv().await.unwrap();
        assert_eq!(response.topics[0].error_code, 0);
        c.create_topic(&topic, 1, 1, &[]).await.unwrap();
        let meta = named_topic(&conn, &topic, 10).await;
        assert_eq!(meta.error_code, 0);
        assert!(!meta.topic_id.is_nil());
        if has(ApiKey::CreateTopics, 7) {
            assert_eq!(response.topics[0].topic_id, meta.topic_id);
        }
        meta
    };
    let old = create_topic().await;
    let remove = async |id: Uuid| {
        let del = if has(ApiKey::DeleteTopics, 6) {
            DeleteTopicsRequest::default()
                .with_topics(vec![DeleteTopicState::default().with_topic_id(id)])
        } else {
            DeleteTopicsRequest::default()
                .with_topic_names(vec![StrBytes::from_string(topic.clone()).into()])
        };
        conn.send(&del.with_timeout_ms(5000), 6)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .responses
            .remove(0)
    };
    assert_eq!(remove(old.topic_id).await.error_code, 0);
    let new = create_topic().await;
    assert_ne!(old.topic_id, new.topic_id);
    if has(ApiKey::DeleteTopics, 6) {
        // A late duplicate of the first request must not delete the replacement.
        assert_eq!(
            remove(old.topic_id).await.error_code,
            ResponseError::UnknownTopicId.code()
        );
    }

    if has(ApiKey::Metadata, 12) {
        let metadata = MetadataRequest::default().with_topics(Some(
            vec![old.topic_id, new.topic_id]
                .into_iter()
                .map(|id| MetadataRequestTopic::default().with_topic_id(id))
                .collect(),
        ));
        let response = conn.send(&metadata, 12).unwrap().recv().await.unwrap();
        let gone = response
            .topics
            .iter()
            .find(|t| t.topic_id == old.topic_id)
            .unwrap();
        assert!(gone.name.is_none());
        assert_eq!(gone.error_code, ResponseError::UnknownTopicId.code());
        let replacement = response
            .topics
            .iter()
            .find(|t| t.topic_id == new.topic_id)
            .unwrap();
        assert_eq!(replacement.error_code, 0);
        assert_eq!(replacement.name.as_ref().unwrap().0.as_str(), topic);
    } else {
        assert!(!require_all);
    }

    let leader = c
        .conn(new.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();
    if has(ApiKey::Produce, 13) {
        let mut b = BatchBuilder::default();
        b.push(1_700_000_000_000, None, Some(b"new incarnation"));
        let bytes = b.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        for (id, error) in [
            (old.topic_id, ResponseError::UnknownTopicId.code()),
            (new.topic_id, 0),
        ] {
            let produce = ProduceRequest::default()
                .with_acks(1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_topic_id(id)
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(bytes.clone())),
                        ]),
                ]);
            let res = leader.send(&produce, 13).unwrap().recv().await.unwrap();
            assert_eq!(res.responses[0].topic_id, id);
            let part = &res.responses[0].partition_responses[0];
            assert_eq!(part.error_code, error);
            if error == 0 {
                assert_eq!(part.base_offset, 0);
            }
        }
    } else {
        // Redpanda has not always advertised topic ID-based Produce.
        assert!(!require_all);
    }
    if has(ApiKey::Fetch, 13) {
        for (id, error) in [
            (old.topic_id, ResponseError::UnknownTopicId.code()),
            (new.topic_id, 0),
        ] {
            let fetch = FetchRequest::default()
                .with_session_epoch(-1)
                .with_max_bytes(1 << 20)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic_id(id)
                        .with_partitions(vec![
                            FetchPartition::default().with_partition_max_bytes(1 << 20),
                        ]),
                ]);
            let res = leader.send(&fetch, 13).unwrap().recv().await.unwrap();
            assert_eq!(res.error_code, 0);
            assert_eq!(res.responses[0].topic_id, id);
            assert_eq!(res.responses[0].partitions[0].error_code, error);
        }
    } else {
        assert!(!require_all);
    }
}

#[tokio::test(start_paused = true)]
async fn an_old_marker_skips_a_recreated_topic() {
    use crate::{Cluster, Host, Sim, network::Wire};
    use kafka_protocol::messages::DeleteTopicsRequest;

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    let env = Env {
        network: Arc::new(Wire {
            cluster: cluster.clone(),
            host: Arc::new(Host::new("test".into())),
            sim,
        }),
        brokers: Cluster::address(),
        run: "old-marker".into(),
    };
    let topic = Arc::<str>::from("reused");
    cluster.create_topic(&topic, 1);
    let client = env.client().await;
    let mut old = producer(&client, "old-log", 60).await.unwrap();
    send(&mut old, &topic, 0, &["old"]).await.unwrap();
    old.flush().await.unwrap();
    let remove = DeleteTopicsRequest::default()
        .with_topic_names(vec![StrBytes::from_string(topic.to_string()).into()]);
    let conn = client.any_conn().await.unwrap();
    assert_eq!(
        conn.send(&remove, 5)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .responses[0]
            .error_code,
        0
    );
    cluster.create_topic(&topic, 1);
    old.commit("unused", &[]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cluster.is_settled() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(cluster.raw(&topic, 0).unwrap().is_empty());
}

fn fetch_part(
    topic: &str,
    offset: i64,
    max_bytes: i32,
) -> kafka_protocol::messages::fetch_request::FetchTopic {
    use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
    FetchTopic::default()
        .with_topic(StrBytes::from_string(topic.into()).into())
        .with_partitions(vec![
            FetchPartition::default()
                .with_fetch_offset(offset)
                .with_partition_max_bytes(max_bytes),
        ])
}

async fn fetch_reply(
    conn: &Conn,
    req: &kafka_protocol::messages::FetchRequest,
    version: i16,
) -> kafka_protocol::messages::FetchResponse {
    tokio::time::timeout(
        Duration::from_secs(10),
        conn.send(req, version).unwrap().recv(),
    )
    .await
    .unwrap()
    .unwrap()
}

pub async fn fetch_sessions_keep_requests(env: &Env, check_topic_id_error: bool) {
    use kafka_client::client::Lane;
    use kafka_protocol::messages::{FetchRequest, fetch_request::ForgottenTopic};

    let topic: Arc<str> = env.unique("incremental-fetch").into();
    let c = env.client().await;
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let leader = named_topic(&boot, &topic, 9).await.partitions[0]
        .leader_id
        .0;
    let first = c.conn(leader, Lane::Control).await.unwrap();
    let open = FetchRequest::default()
        .with_session_epoch(0)
        .with_max_bytes(1 << 20)
        .with_topics(vec![fetch_part(&topic, 0, 1 << 20)]);
    let full = fetch_reply(&first, &open, 12).await;
    assert_eq!(full.error_code, 0);
    assert!(full.session_id > 0);
    assert_eq!(full.responses.len(), 1);
    let id = full.session_id;
    let delta = |epoch| {
        FetchRequest::default()
            .with_session_id(id)
            .with_session_epoch(epoch)
            .with_max_bytes(1 << 20)
    };
    // The session belongs to the broker, not the original TCP connection.
    let second = c.conn(leader, Lane::Group).await.unwrap();
    if check_topic_id_error {
        let wrong_mode = fetch_reply(&second, &delta(1), 13).await;
        assert_eq!(
            wrong_mode.error_code,
            ResponseError::FetchSessionTopicIdError.code()
        );
        assert_eq!(wrong_mode.session_id, 0);
    }
    let wrong = fetch_reply(&second, &delta(2), 12).await;
    assert_eq!(
        wrong.error_code,
        ResponseError::InvalidFetchSessionEpoch.code()
    );
    assert_eq!(wrong.session_id, 0);
    let same = fetch_reply(&second, &delta(1), 12).await;
    assert_eq!((same.error_code, same.session_id), (0, id));
    assert!(same.responses.is_empty());

    let mut producer = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    send(&mut producer, &topic, 0, &["kept request"])
        .await
        .unwrap();
    producer.flush().await.unwrap();
    let changed = fetch_reply(&second, &delta(2), 12).await;
    assert_eq!((changed.error_code, changed.session_id), (0, id));
    assert!(
        changed.responses[0].partitions[0]
            .records
            .as_ref()
            .is_some_and(|b| !b.is_empty())
    );

    let forget = delta(3).with_forgotten_topics_data(vec![
        ForgottenTopic::default()
            .with_topic(StrBytes::from_string(topic.to_string()).into())
            .with_partitions(vec![0]),
    ]);
    let forgot = fetch_reply(&second, &forget, 12).await;
    assert_eq!((forgot.error_code, forgot.session_id), (0, 0));
    assert!(forgot.responses.is_empty());
    let lost = fetch_reply(&second, &delta(4), 12).await;
    assert_eq!(
        lost.error_code,
        ResponseError::FetchSessionIdNotFound.code()
    );
    assert_eq!(lost.session_id, 0);
}

pub async fn a_fetch_respects_the_shared_byte_limit(env: &Env, moves_after_full: bool) {
    use kafka_client::client::Lane;
    use kafka_protocol::messages::FetchRequest;

    let c = env.client().await;
    let a: Arc<str> = env.unique("fetch-limit-a").into();
    let b: Arc<str> = env.unique("fetch-limit-b").into();
    let mut producer = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    for topic in [&a, &b] {
        c.create_topic(topic, 1, 1, &[]).await.unwrap();
        send(&mut producer, topic, 0, &["one whole batch"])
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let leader = named_topic(&boot, &a, 9).await.partitions[0].leader_id.0;
    assert_eq!(
        named_topic(&boot, &b, 9).await.partitions[0].leader_id.0,
        leader
    );
    let conn = c.conn(leader, Lane::Control).await.unwrap();
    let request = FetchRequest::default()
        .with_session_epoch(-1)
        .with_max_bytes(1)
        .with_topics(vec![fetch_part(&a, 0, 1), fetch_part(&b, 0, 1)]);
    let answer = fetch_reply(&conn, &request, 12).await;
    let sizes: Vec<_> = answer
        .responses
        .iter()
        .map(|t| t.partitions[0].records.as_ref().map_or(0, Bytes::len))
        .collect();
    assert_eq!(sizes.len(), 2);
    assert!(sizes[0] > 1, "the first batch is always complete");
    assert_eq!(sizes[1], 0, "the other partition has no byte budget left");

    let full = fetch_reply(&conn, &request.with_session_epoch(0), 12).await;
    assert!(full.session_id > 0);
    let winner = async |epoch| {
        let next = FetchRequest::default()
            .with_session_id(full.session_id)
            .with_session_epoch(epoch)
            .with_max_bytes(1);
        let next = fetch_reply(&conn, &next, 12).await;
        assert_eq!(next.error_code, 0);
        next.responses
            .into_iter()
            .find(|t| {
                t.partitions[0]
                    .records
                    .as_ref()
                    .is_some_and(|b| !b.is_empty())
            })
            .unwrap()
            .topic
    };
    // Kafka keeps the full-response order until the first incremental reply; Redpanda moves it immediately.
    let (first, second) = if moves_after_full { (&b, &a) } else { (&a, &b) };
    assert_eq!(winner(1).await.0.as_str(), first.as_ref());
    assert_eq!(
        winner(2).await.0.as_str(),
        second.as_ref(),
        "the prior incremental winner should go to the back of the session"
    );
}

#[tokio::test(start_paused = true)]
async fn evicted_fetch_sessions_are_not_reused() {
    use crate::{Cluster, Host, Sim, network::Wire};
    use kafka_protocol::messages::FetchRequest;

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("evict", 1);
    let env = Env {
        network: Arc::new(Wire {
            cluster: cluster.clone(),
            host: Arc::new(Host::new("test".into())),
            sim,
        }),
        brokers: Cluster::address(),
        run: "evict".into(),
    };
    let conn = raw_client(&env, "evict").await;
    let open = FetchRequest::default()
        .with_session_epoch(0)
        .with_max_bytes(1024)
        .with_topics(vec![fetch_part("evict", 0, 1024)]);
    let a = fetch_reply(&conn, &open, 12).await.session_id;
    assert!(a > 0);
    cluster.evict_fetch_sessions(0);
    let b = fetch_reply(&conn, &open, 12).await.session_id;
    assert_ne!(a, b);
    let delta = FetchRequest::default()
        .with_session_id(a)
        .with_session_epoch(1);
    assert_eq!(
        fetch_reply(&conn, &delta, 12).await.error_code,
        ResponseError::FetchSessionIdNotFound.code()
    );
}

pub async fn deleted_records_are_not_fetchable(env: &Env) {
    use kafka_client::client::Lane;
    use kafka_protocol::messages::{
        DeleteRecordsRequest,
        delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    };

    let c = env.client().await;
    let topic: Arc<str> = env.unique("delete-records").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut producer = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    send(&mut producer, &topic, 0, &["one", "two", "three"])
        .await
        .unwrap();
    producer.flush().await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let leader = named_topic(&boot, &topic, 9).await.partitions[0]
        .leader_id
        .0;
    let conn = c.conn(leader, Lane::Control).await.unwrap();
    let trim = async |offset| {
        let req = DeleteRecordsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                DeleteRecordsTopic::default()
                    .with_name(StrBytes::from_string(topic.to_string()).into())
                    .with_partitions(vec![DeleteRecordsPartition::default().with_offset(offset)]),
            ]);
        conn.send(&req, 2)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics
            .remove(0)
            .partitions
            .remove(0)
    };
    assert_eq!(trim(1).await.low_watermark, 1);
    assert_eq!(trim(0).await.low_watermark, 1);
    assert_eq!(
        trim(4).await.error_code,
        ResponseError::OffsetOutOfRange.code()
    );
    assert_eq!(c.list_offset(&topic, 0, EARLIEST, true).await.unwrap(), 1);
    let gone = fetch_epoch(&conn, &topic, -1, -1, 0).await;
    assert_eq!(gone.error_code, ResponseError::OffsetOutOfRange.code());
    let at = fetch_epoch(&conn, &topic, -1, -1, 1).await;
    assert_eq!(
        (at.error_code, at.log_start_offset, at.high_watermark),
        (0, 1, 3)
    );
    assert_eq!(trim(-1).await.low_watermark, 3);
    assert_eq!(c.list_offset(&topic, 0, LATEST, true).await.unwrap(), 3);
}

pub async fn rack_locals_serve_fetches(env: &Env) {
    use kafka_client::client::Lane;
    use kafka_protocol::messages::FetchRequest;

    let c = env.client().await;
    let topic: Arc<str> = env.unique("nearby-replica").into();
    c.create_topic(&topic, 1, 2, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let meta = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let meta = named_topic(&boot, &topic, 10).await;
            if let Some(p) = meta.partitions.first()
                && p.isr_nodes.len() == 2
            {
                return meta;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let p = &meta.partitions[0];
    let follower = p
        .replica_nodes
        .iter()
        .find(|id| **id != p.leader_id)
        .unwrap()
        .0;
    let no_topics = MetadataRequest::default().with_topics(Some(vec![]));
    let brokers = boot
        .send(&no_topics, 9)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .brokers;
    let rack = brokers
        .iter()
        .find(|b| b.node_id.0 == follower)
        .unwrap()
        .rack
        .clone()
        .unwrap();
    let outside = brokers
        .iter()
        .find(|b| !p.replica_nodes.contains(&b.node_id))
        .unwrap()
        .node_id
        .0;
    let mut producer = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    send(&mut producer, &topic, 0, &["rack-local"])
        .await
        .unwrap();
    producer.flush().await.unwrap();
    let leader = c.conn(p.leader_id.0, Lane::Control).await.unwrap();
    let near = FetchRequest::default()
        .with_session_epoch(-1)
        .with_rack_id(rack)
        .with_max_bytes(1024)
        .with_topics(vec![fetch_part(&topic, 0, 1024)]);
    let redirect = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let answer = fetch_reply(&leader, &near, 11)
                .await
                .responses
                .remove(0)
                .partitions
                .remove(0);
            assert_eq!(answer.error_code, 0);
            if answer.preferred_read_replica.0 == follower {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(redirect.records.is_none_or(|b| b.is_empty()));
    let follower = c.conn(follower, Lane::Control).await.unwrap();
    let wait = near.clone().with_min_bytes(1).with_max_wait_ms(500);
    // The follower's high water mark can lag the leader's even after acks=all.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let got = fetch_reply(&follower, &wait, 11)
                .await
                .responses
                .remove(0)
                .partitions
                .remove(0);
            assert_eq!(got.error_code, 0);
            if got.records.is_some_and(|b| !b.is_empty()) {
                return;
            }
        }
    })
    .await
    .unwrap();
    let outside = c.conn(outside, Lane::Control).await.unwrap();
    let mut part = fetch_part(&topic, 0, 1024);
    part.topic_id = meta.topic_id;
    let redirected = fetch_reply(&outside, &near.with_topics(vec![part]), 16).await;
    let wrong = &redirected.responses[0].partitions[0];
    assert_eq!(wrong.error_code, ResponseError::NotLeaderOrFollower.code());
    assert_eq!(
        (
            wrong.current_leader.leader_id,
            wrong.current_leader.leader_epoch
        ),
        (p.leader_id, p.leader_epoch)
    );
    assert_eq!(redirected.node_endpoints[0].node_id, p.leader_id);
}

#[tokio::test(start_paused = true)]
async fn simulated_racks_read_from_the_nearest_replica() {
    use crate::{Cluster, Host, Sim, network::Wire};
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    for (id, rack) in ["north", "east", "west"].into_iter().enumerate() {
        cluster.set_broker_rack(id as i32, rack);
    }
    cluster.set_rack_aware_reads(true);
    let env = Env {
        network: Arc::new(Wire {
            cluster,
            host: Arc::new(Host::new("test".into())),
            sim,
        }),
        brokers: Cluster::address(),
        run: "racks".into(),
    };
    rack_locals_serve_fetches(&env).await;
}

fn manual_commit(
    group: &str,
    topic: &str,
    offset: i64,
) -> kafka_protocol::messages::OffsetCommitRequest {
    use kafka_protocol::messages::{
        OffsetCommitRequest,
        offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    };
    OffsetCommitRequest::default()
        .with_group_id(StrBytes::from_string(group.into()).into())
        .with_generation_id_or_member_epoch(-1)
        .with_topics(vec![
            OffsetCommitRequestTopic::default()
                .with_name(StrBytes::from_string(topic.into()).into())
                .with_partitions(vec![
                    OffsetCommitRequestPartition::default()
                        .with_committed_offset(offset)
                        .with_committed_leader_epoch(2)
                        .with_committed_metadata(Some(StrBytes::from_static_str("manual"))),
                ]),
        ])
}

async fn forget_offset(
    conn: &Conn,
    group: &str,
    topic: &str,
) -> kafka_protocol::messages::OffsetDeleteResponse {
    use kafka_protocol::messages::{
        OffsetDeleteRequest,
        offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic},
    };
    let req = OffsetDeleteRequest::default()
        .with_group_id(StrBytes::from_string(group.into()).into())
        .with_topics(vec![
            OffsetDeleteRequestTopic::default()
                .with_name(StrBytes::from_string(topic.into()).into())
                .with_partitions(vec![OffsetDeleteRequestPartition::default()]),
        ]);
    conn.send(&req, 0).unwrap().recv().await.unwrap()
}

async fn raw_offset(
    conn: &Conn,
    group: &str,
    topic: &str,
) -> kafka_protocol::messages::offset_fetch_response::OffsetFetchResponsePartition {
    use kafka_protocol::messages::{
        OffsetFetchRequest, offset_fetch_request::OffsetFetchRequestTopic,
    };
    let req = OffsetFetchRequest::default()
        .with_group_id(StrBytes::from_string(group.into()).into())
        .with_topics(Some(vec![
            OffsetFetchRequestTopic::default()
                .with_name(StrBytes::from_string(topic.into()).into())
                .with_partition_indexes(vec![0]),
        ]));
    let mut res = conn.send(&req, 7).unwrap().recv().await.unwrap();
    assert_eq!(res.error_code, 0);
    res.topics.remove(0).partitions.remove(0)
}

async fn ordinary_offsets_and_classic_groups(env: &Env) {
    use kafka_client::client::{Coordinator, Lane};
    use kafka_protocol::messages::{
        DescribeGroupsRequest, JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest,
        SyncGroupRequest, consumer_protocol_subscription::ConsumerProtocolSubscription,
        join_group_request::JoinGroupRequestProtocol, leave_group_request::MemberIdentity,
        offset_commit_request::OffsetCommitRequestPartition,
        sync_group_request::SyncGroupRequestAssignment,
    };

    let topic = env.unique("ordinary-offsets");
    let group = env.unique("classic-admin");
    let c = env.client().await;
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let group_id = kafka_protocol::messages::GroupId(StrBytes::from_string(group.clone()));

    let mut manual = manual_commit(&group, &topic, 10);
    manual.topics[0]
        .partitions
        .push(OffsetCommitRequestPartition::default().with_partition_index(1));
    let res = conn.send(&manual, 8).unwrap().recv().await.unwrap();
    let parts = &res.topics[0].partitions;
    assert_eq!(
        parts
            .iter()
            .find(|p| p.partition_index == 0)
            .unwrap()
            .error_code,
        0
    );
    assert_eq!(
        parts
            .iter()
            .find(|p| p.partition_index == 1)
            .unwrap()
            .error_code,
        ResponseError::UnknownTopicOrPartition.code()
    );
    let saved = raw_offset(&conn, &group, &topic).await;
    assert_eq!(
        (saved.committed_offset, saved.committed_leader_epoch),
        (10, 2)
    );
    assert_eq!(saved.metadata.as_deref(), Some("manual"));
    let describes = DescribeGroupsRequest::default().with_groups(vec![group_id.clone()]);
    let empty = conn
        .send(&describes, 6)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(empty.group_state.as_str(), "Empty");
    assert!(empty.members.is_empty());

    let mut metadata = BytesMut::new();
    metadata.put_i16(0);
    ConsumerProtocolSubscription::default()
        .with_topics(vec![StrBytes::from_string(topic.clone())])
        .encode(&mut metadata, 0)
        .unwrap();
    let join = JoinGroupRequest::default()
        .with_group_id(group_id.clone())
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(metadata.freeze()),
        ]);
    let announced = conn.send(&join, 5).unwrap().recv().await.unwrap();
    assert_eq!(announced.error_code, ResponseError::MemberIdRequired.code());
    let joined = tokio::time::timeout(
        Duration::from_secs(30),
        conn.send(&join.with_member_id(announced.member_id), 5)
            .unwrap()
            .recv(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(joined.error_code, 0);
    let commit = manual_commit(&group, &topic, 11)
        .with_member_id(joined.member_id.clone())
        .with_generation_id_or_member_epoch(joined.generation_id);
    let unsynced = conn.send(&commit, 8).unwrap().recv().await.unwrap();
    assert_eq!(
        unsynced.topics[0].partitions[0].error_code,
        ResponseError::RebalanceInProgress.code()
    );
    let sync = SyncGroupRequest::default()
        .with_group_id(group_id.clone())
        .with_generation_id(joined.generation_id)
        .with_member_id(joined.member_id.clone())
        .with_assignments(vec![
            SyncGroupRequestAssignment::default().with_member_id(joined.member_id.clone()),
        ]);
    assert_eq!(
        conn.send(&sync, 3)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        0
    );
    let stale = commit
        .clone()
        .with_generation_id_or_member_epoch(joined.generation_id - 1);
    assert_eq!(
        conn.send(&stale, 8).unwrap().recv().await.unwrap().topics[0].partitions[0].error_code,
        ResponseError::IllegalGeneration.code()
    );
    let stranger = manual_commit(&group, &topic, 12);
    assert_eq!(
        conn.send(&stranger, 8)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics[0]
            .partitions[0]
            .error_code,
        ResponseError::UnknownMemberId.code()
    );
    assert_eq!(
        conn.send(&commit, 8).unwrap().recv().await.unwrap().topics[0].partitions[0].error_code,
        0
    );

    let desc = conn
        .send(&describes, 6)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(desc.error_code, 0);
    assert_eq!(desc.group_state.as_str(), "Stable");
    assert_eq!(desc.protocol_type.as_str(), "consumer");
    assert_eq!(desc.members[0].member_id, joined.member_id);
    let listed = conn
        .send(&ListGroupsRequest::default(), 5)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(listed.error_code, 0);
    assert!(
        listed
            .groups
            .iter()
            .any(|g| g.group_id == group_id && g.protocol_type.as_str() == "consumer")
    );
    let busy = forget_offset(&conn, &group, &topic).await;
    assert_eq!(busy.error_code, 0);
    assert_eq!(
        busy.topics[0].partitions[0].error_code,
        ResponseError::GroupSubscribedToTopic.code()
    );
    let leave = LeaveGroupRequest::default()
        .with_group_id(group_id)
        .with_members(vec![
            MemberIdentity::default().with_member_id(joined.member_id),
        ]);
    assert_eq!(
        conn.send(&leave, 3)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        0
    );
    let gone = forget_offset(&conn, &group, &topic).await;
    assert_eq!(gone.error_code, 0);
    assert_eq!(gone.topics[0].partitions[0].error_code, 0);
    assert_eq!(raw_offset(&conn, &group, &topic).await.committed_offset, -1);
}

pub async fn a_late_marker_cannot_replace_an_ordinary_commit(env: &Env, newest_commit_wins: bool) {
    use kafka_client::client::{Coordinator, Lane};

    let topic = env.unique("offset-order");
    let group = env.unique("offset-writer");
    let c = env.client().await;
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let mut p = producer(&c, &env.unique("marker"), 60).await.unwrap();
    p.stage_offsets(&group, &[offset(&topic, 10, "old")])
        .await
        .unwrap();
    let current = manual_commit(&group, &topic, 20);
    assert_eq!(
        conn.send(&current, 8).unwrap().recv().await.unwrap().topics[0].partitions[0].error_code,
        0
    );
    p.commit(&group, &[]).await.unwrap();
    let part = (topic.clone(), 0);
    let saved = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
    // Kafka keeps the later ordinary offset; Redpanda applies the pending transaction last.
    assert_eq!(
        saved[&part].offset,
        if newest_commit_wins { 20 } else { 10 }
    );
    p.stage_offsets(&group, &[offset(&topic, 30, "pending")])
        .await
        .unwrap();
    let gone = forget_offset(&conn, &group, &topic).await;
    assert_eq!(gone.error_code, 0);
    assert_eq!(gone.topics[0].partitions[0].error_code, 0);
    p.commit(&group, &[]).await.unwrap();
    let saved = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
    if newest_commit_wins {
        assert!(saved.is_empty());
    } else {
        // Redpanda keeps the previously staged value after deleting the visible commit.
        assert_eq!(saved[&part].offset, 30);
    }
}

async fn partition_count_can_grow(env: &Env) {
    use kafka_client::client::Lane;
    use kafka_protocol::messages::{
        CreatePartitionsRequest, create_partitions_request::CreatePartitionsTopic,
    };

    let topic: Arc<str> = env.unique("grow").into();
    let client = env.client().await;
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = Producer::idempotent(client.clone(), KafkaCompression::None)
        .await
        .unwrap();
    send(&mut p, &topic, 0, &["retained"]).await.unwrap();
    p.flush().await.unwrap();
    let conn = client.any_conn().await.unwrap();
    let cluster = conn
        .send(&MetadataRequest::default().with_topics(Some(vec![])), 9)
        .unwrap()
        .recv()
        .await
        .unwrap();
    let conn = client
        .conn(cluster.controller_id.0, Lane::Control)
        .await
        .unwrap();
    let before = named_topic(&conn, &topic, 10).await;
    let grow = CreatePartitionsRequest::default()
        .with_timeout_ms(10_000)
        .with_topics(vec![
            CreatePartitionsTopic::default()
                .with_name(StrBytes::from_string(topic.to_string()).into())
                .with_count(3)
                .with_assignments(None),
        ]);
    assert_eq!(
        conn.send(&grow.clone().with_validate_only(true), 3)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .results[0]
            .error_code,
        0
    );
    assert_eq!(named_topic(&conn, &topic, 10).await.partitions.len(), 1);
    assert_eq!(
        conn.send(&grow, 3).unwrap().recv().await.unwrap().results[0].error_code,
        0
    );
    let after = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let topic = named_topic(&conn, &topic, 10).await;
            if topic.partitions.len() == 3 {
                return topic;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(after.topic_id, before.topic_id);
    assert_eq!(
        client.list_offset(&topic, 0, LATEST, true).await.unwrap(),
        1
    );
}

async fn send(p: &mut Producer, topic: &Arc<str>, partition: i32, values: &[&str]) -> Result<()> {
    let mut b = BatchBuilder::default();
    for v in values {
        b.push(1_700_000_000_000, Some(b"key"), Some(v.as_bytes()));
    }
    p.send([(topic, partition, &mut b)]).await
}

async fn producer(client: &Client, id: &str, timeout: u64) -> Result<Producer> {
    let timeout = Duration::from_secs(timeout);
    Producer::transactional(client.clone(), id, timeout, KafkaCompression::Lz4).await
}

fn offset<'a>(topic: &'a str, offset: i64, metadata: &'a str) -> OffsetCommit<'a> {
    OffsetCommit {
        topic,
        partition: 0,
        offset,
        metadata,
    }
}

fn subscribe(client: &Client, topic: &str, read_committed: bool) -> PartitionStream {
    let config = FetchConfig {
        isolation_level: match read_committed {
            true => IsolationLevel::ReadCommitted,
            false => IsolationLevel::ReadUncommitted,
        },
        ..Default::default()
    };
    Fetcher::new(client.clone(), config).subscribe(topic, 0, 0)
}

/// Reads that many records, and makes sure that there are no more.
async fn read(stream: &mut PartitionStream, count: usize) -> Vec<String> {
    let (mut out, mut buf) = (Vec::new(), Vec::new());
    loop {
        let wait = Duration::from_secs(if out.len() < count { 30 } else { 1 });
        let Ok(f) = tokio::time::timeout(wait, stream.recv()).await else {
            return out;
        };
        for b in f.unwrap().batches().unwrap() {
            for r in b.records(&mut buf).unwrap() {
                out.push(String::from_utf8(r.unwrap().value.unwrap().to_vec()).unwrap());
            }
        }
    }
}

/// What readers rely on that do not wait for a commit (O-45): they get records of an open transaction, and an abort takes them
/// back before a new owner writes. An old one cannot write any more, also where it has not written before.
async fn aborts_take_back_early_records(env: &Env) {
    let c = env.client().await;
    let topic: Arc<str> = env.unique("early").into();
    let id = env.unique("producer");
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();
    let own = env.client().await;
    let mut early = subscribe(&own, &topic, false);
    let mut old = producer(&c, &id, 60).await.unwrap();
    send(&mut old, &topic, 0, &["a"]).await.unwrap();
    old.flush().await.unwrap();
    assert_eq!(all_of(&mut early, 1).await, ["a"]);

    let mut new = producer(&c, &id, 60).await.unwrap();
    assert_eq!(all_of(&mut early, 1).await, ["abort"]);
    for partition in [0, 1] {
        let sent = send(&mut old, &topic, partition, &["old"]).await;
        assert!(sent.is_err() || old.flush().await.is_err());
    }
    send(&mut new, &topic, 0, &["b"]).await.unwrap();
    new.commit(&env.unique("group"), &[]).await.unwrap();
    let sent = send(&mut old, &topic, 0, &["old"]).await;
    assert!(sent.is_err() || old.flush().await.is_err());
    assert_eq!(all_of(&mut early, 2).await, ["b", "commit"]);
    let mut committed = subscribe(&c, &topic, true);
    assert_eq!(read(&mut committed, 1).await, ["b"]);
}

/// Like `read`, with the markers.
async fn all_of(stream: &mut PartitionStream, count: usize) -> Vec<String> {
    let (mut out, mut buf) = (Vec::new(), Vec::new());
    while out.len() < count {
        let f = tokio::time::timeout(Duration::from_secs(30), stream.recv()).await;
        for b in f.expect("there is more").unwrap().with_markers().unwrap() {
            match b.marker().unwrap() {
                Some(commits) => out.push(if commits { "commit" } else { "abort" }.into()),
                None => {
                    for r in b.records(&mut buf).unwrap() {
                        let value = r.unwrap().value.unwrap().to_vec();
                        out.push(String::from_utf8(value).unwrap());
                    }
                }
            }
        }
    }
    out
}

/// A plaintext test proxy that loses replies after the broker has sent them.
struct Breaking {
    inner: Arc<dyn Network>,
    counts: Arc<LostReplies>,
}

#[derive(Default)]
struct LostReplies {
    produce: AtomicUsize,
    lost_produce: AtomicUsize,
    offsets: AtomicUsize,
}

impl LostReplies {
    fn drop_reply(&self, api: i16) -> bool {
        if api == ApiKey::TxnOffsetCommit as i16 {
            return self.offsets.fetch_add(1, Relaxed) == 0;
        }
        if api == ApiKey::Produce as i16 {
            let n = 1 + self.produce.fetch_add(1, Relaxed);
            if n <= 204 && n.is_multiple_of(17) {
                self.lost_produce.fetch_add(1, Relaxed);
                return true;
            }
        }
        false
    }
}

impl Network for Breaking {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let (mut from_broker, mut to_broker) = self.inner.connect(addr, socket).await?;
            let (writer, mut requests) = tokio::io::duplex(1 << 20);
            let (mut answers, reader) = tokio::io::duplex(1 << 20);
            let counts = self.counts.clone();
            tokio::spawn(async move {
                while let Ok(request) = read_fault_frame(&mut requests, 8).await {
                    let api = i16::from_be_bytes([request[4], request[5]]);
                    if to_broker.write_all(&request).await.is_err()
                        || to_broker.flush().await.is_err()
                    {
                        break;
                    }
                    let Ok(Ok(reply)) = tokio::time::timeout(
                        Duration::from_secs(60),
                        read_fault_frame(&mut from_broker, 4),
                    )
                    .await
                    else {
                        break;
                    };
                    if counts.drop_reply(api) || answers.write_all(&reply).await.is_err() {
                        break;
                    }
                }
            });
            Ok((Box::new(reader) as ReadHalf, Box::new(writer) as WriteHalf))
        })
    }

    fn resolve<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        self.inner.resolve(host)
    }

    fn random(&self) -> [u8; 24] {
        self.inner.random()
    }

    fn now_ms(&self) -> i64 {
        self.inner.now_ms()
    }
}

async fn read_fault_frame(
    reader: &mut (impl AsyncRead + Unpin),
    minimum: i32,
) -> io::Result<Vec<u8>> {
    let size = reader.read_i32().await?;
    if !(minimum..=1 << 20).contains(&size) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut frame = vec![0; 4 + size as usize];
    frame[..4].copy_from_slice(&size.to_be_bytes());
    reader.read_exact(&mut frame[4..]).await?;
    Ok(frame)
}

/// Batches are stored, and the producer does not hear of it and sends them again (V-A10, K-8).
async fn batches_that_come_again_are_recognized(env: &Env) {
    let network = Arc::new(Breaking {
        inner: env.network.clone(),
        counts: Arc::new(LostReplies::default()),
    });
    let flaky = Env {
        network: network.clone(),
        brokers: env.brokers.clone(),
        run: env.run.clone(),
    };
    let c = env.client().await;
    let topic: Arc<str> = env.unique("again").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let (id, group) = (env.unique("producer"), env.unique("group"));
    let mut p = producer(&flaky.client().await, &id, 60).await.unwrap();
    let mut want = Vec::new();
    for i in 0..300 {
        let value = i.to_string();
        send(&mut p, &topic, 0, &[&value]).await.unwrap();
        want.push(value);
        if i % 50 == 49 {
            p.commit(&group, &[offset(&topic, i, "")]).await.unwrap();
        }
    }
    assert_eq!(network.counts.lost_produce.load(Relaxed), 12);
    assert!(
        network.counts.offsets.load(Relaxed) > 1,
        "the lost offsets request was retried"
    );
    assert!(
        p.identity().1 > 0,
        "the lost coordinator reply requires a new epoch"
    );
    for read_committed in [true, false] {
        let mut stream = subscribe(&c, &topic, read_committed);
        assert_eq!(read(&mut stream, want.len()).await, want);
    }
}

/// The broker has the last batch. Lose its answer, not the record (K-28, K-8).
async fn a_lost_reply_allows_a_retry_before_sealing(env: &Env) {
    let counts = Arc::new(LostReplies::default());
    let c = Client::new(ClientConfig {
        network: Arc::new(Breaking {
            inner: env.network.clone(),
            counts: counts.clone(),
        }),
        patience: Some(Duration::from_secs(2)),
        ..ClientConfig::new(&env.brokers)
    })
    .unwrap();
    let reader = env.client().await;
    let topic: Arc<str> = env.unique("seal").into();
    reader.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = Producer::idempotent(c, KafkaCompression::None)
        .await
        .unwrap();
    let mut want = Vec::new();
    // Breaking drops the seventeenth Produce reply. Give even a slow broker time to retry.
    let until = Instant::now() + Duration::from_secs(30);
    for i in 0..17 {
        let value = i.to_string();
        let mut b = BatchBuilder::default();
        b.push(1_700_000_000_000, None, Some(value.as_bytes()));
        p.send_until([(&topic, 0, &mut b)], until).await.unwrap();
        want.push(value);
    }
    assert!(p.seal().is_err());
    p.flush().await.unwrap();
    p.seal().unwrap();
    assert_eq!(counts.lost_produce.load(Relaxed), 1);
    assert!(counts.produce.load(Relaxed) > want.len());
    assert!(send(&mut p, &topic, 0, &["late"]).await.is_err());
    assert_eq!(
        reader.list_offset(&topic, 0, LATEST, true).await.unwrap(),
        17
    );
    assert_eq!(read(&mut subscribe(&reader, &topic, true), 17).await, want);
}

/// The first request with offsets gets lost on its way, the second one works, and the transaction ends. Then the first
/// one arrives. Its offsets would be pending with nobody to end that, and the group could not be read any more (V-A11).
async fn offsets_that_come_late_do_no_harm(env: &Env) {
    let c = env.client().await;
    let topic: Arc<str> = env.unique("late").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let (id, group) = (env.unique("producer"), env.unique("group"));
    let mut p = producer(&c, &id, 60).await.unwrap();
    for (i, commit) in [(1, true), (2, false)] {
        send(&mut p, &topic, 0, &["a"]).await.unwrap();
        let offsets = [offset(&topic, i, "")];
        match commit {
            true => p.commit(&group, &offsets).await.unwrap(),
            false => {
                p.stage_offsets(&group, &offsets).await.unwrap();
                p.abort().await.unwrap();
            }
        }
        // Kafka 4.1 takes them, and Redpanda does not.
        let _ = p.send_offsets(&group, &offsets).await;
        let mut next = producer(&c, &id, 60).await.unwrap();
        next.clear_offsets(&group).await.unwrap();
        let found = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
        // From here on, nobody takes them.
        assert!(p.send_offsets(&group, &offsets).await.is_err());
        p = next;
        assert_eq!(found[&(topic.to_string(), 0)].offset, 1);
    }
}

async fn transactions(env: &Env) {
    let c = env.client().await;
    let topic: Arc<str> = env.unique("txn").into();
    let (id, group) = (env.unique("producer"), env.unique("group"));
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();

    let mut p = producer(&c, &id, 30).await.unwrap();
    send(&mut p, &topic, 0, &["a", "b"]).await.unwrap();
    send(&mut p, &topic, 0, &["c"]).await.unwrap();
    p.commit(&group, &[offset(&topic, 10, "first")])
        .await
        .unwrap();
    send(&mut p, &topic, 0, &["aborted"]).await.unwrap();
    p.abort().await.unwrap();
    send(&mut p, &topic, 0, &["d"]).await.unwrap();
    p.commit(&group, &[offset(&topic, 20, "second")])
        .await
        .unwrap();

    // This one never gets committed: the next producer with the same ID takes over.
    send(&mut p, &topic, 0, &["zombie"]).await.unwrap();
    p.flush().await.unwrap();
    let mut p2 = producer(&c, &id, 30).await.unwrap();
    let err = p
        .commit(&group, &[offset(&topic, 30, "zombie")])
        .await
        .unwrap_err();
    assert!(err.is_fenced(), "{err}");
    send(&mut p2, &topic, 0, &["e"]).await.unwrap();
    p2.commit(&group, &[]).await.unwrap();

    let committed = c
        .committed_offsets(&group, &[(&topic, 0), (&topic, 1)])
        .await
        .unwrap();
    assert_eq!(committed.len(), 1);
    let got = &committed[&(topic.to_string(), 0)];
    assert_eq!((got.offset, got.metadata.as_str()), (20, "second"));

    let mut stream = subscribe(&c, &topic, true);
    assert_eq!(read(&mut stream, 5).await, ["a", "b", "c", "d", "e"]);
    let mut stream = subscribe(&c, &topic, false);
    let all = ["a", "b", "c", "aborted", "d", "zombie", "e"];
    assert_eq!(read(&mut stream, 7).await, all);
    assert_eq!(c.list_offset(&topic, 0, EARLIEST, true).await.unwrap(), 0);
    assert!(c.list_offset(&topic, 0, LATEST, true).await.unwrap() >= 7);
}

/// The time poller sees the previous commit without waiting for EndTxn (V-A8).
async fn pending_offsets_are_not_visible(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("pending");
    let group = env.unique("group");
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();
    let partitions = [(topic.as_str(), 0), (topic.as_str(), 1)];
    let mut p = producer(&c, &env.unique("producer"), 60).await.unwrap();
    p.commit(&group, &[offset(&topic, 10, "old")])
        .await
        .unwrap();
    let before = c.committed_offsets(&group, &partitions).await.unwrap();
    assert_eq!(before.len(), 1);
    let old = &before[&(topic.clone(), 0)];
    assert_eq!((old.offset, old.metadata.as_str()), (10, "old"));

    // Only metadata changes on partition 0. Partition 1 has no prior commit.
    let first = OffsetCommit {
        partition: 1,
        ..offset(&topic, 20, "first")
    };
    p.stage_offsets(&group, &[offset(&topic, 10, "new"), first])
        .await
        .unwrap();
    let pending = c
        .latest_committed_offsets(&group, &partitions)
        .await
        .unwrap();
    assert_eq!(pending, before);
    p.commit(&group, &[]).await.unwrap();

    // Wait for the coordinator to finish applying the commit before comparing reads.
    let after = c.committed_offsets(&group, &partitions).await.unwrap();
    let new = &after[&(topic.clone(), 0)];
    assert_eq!((new.offset, new.metadata.as_str()), (10, "new"));
    let first = &after[&(topic.clone(), 1)];
    assert_eq!((first.offset, first.metadata.as_str()), (20, "first"));
    assert_eq!(
        c.latest_committed_offsets(&group, &partitions)
            .await
            .unwrap(),
        after
    );
    assert_eq!(c.all_committed_offsets(&group).await.unwrap(), after);
}

/// The poller needs the high watermark, not the last stable offset (T-4).
async fn ends_include_open_transactions(env: &Env) {
    let c = env.client().await;
    let a: Arc<str> = env.unique("ends").into();
    let b: Arc<str> = env.unique("other").into();
    c.create_topic(&a, 2, 1, &[]).await.unwrap();
    c.create_topic(&b, 1, 1, &[]).await.unwrap();
    let empty = c.list_offset(&a, 1, LATEST, false).await.unwrap();
    let mut p = producer(&c, &env.unique("producer"), 30).await.unwrap();
    send(&mut p, &a, 0, &["x", "y"]).await.unwrap();
    send(&mut p, &b, 0, &["z"]).await.unwrap();
    p.flush().await.unwrap();
    let partitions = [(a.as_ref(), 1), (b.as_ref(), 0), (a.as_ref(), 0)];
    let ends = c.end_offsets(&partitions).await.unwrap();
    assert_eq!(ends.len(), partitions.len());
    assert_eq!(ends[&(a.to_string(), 1)], empty);
    for (topic, partition) in partitions {
        let single = c
            .list_offset(topic, partition, LATEST, false)
            .await
            .unwrap();
        assert_eq!(ends[&(topic.to_string(), partition)], single);
    }

    // An end is an offset, not a record count. Redpanda writes a control record
    // at the start of a transaction. Read the actual offsets of the data records.
    for (topic, values) in [(&a, &["x", "y"][..]), (&b, &["z"][..])] {
        let stable = c.list_offset(topic, 0, LATEST, true).await.unwrap();
        let end = ends[&(topic.to_string(), 0)];
        let mut stream = subscribe(&c, topic, false);
        let mut expected = values.iter();
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut buf = Vec::new();
            while !expected.as_slice().is_empty() {
                for batch in stream.recv().await.unwrap().batches().unwrap() {
                    for record in batch.records(&mut buf).unwrap() {
                        let r = record.unwrap();
                        assert_eq!(r.value.unwrap(), expected.next().unwrap().as_bytes());
                        assert!(
                            stable <= r.offset && r.offset < end,
                            "{topic}: stable {stable}, record {}, end {end}",
                            r.offset
                        );
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    p.abort().await.unwrap();
}

/// An owner that was replaced fails at whatever it does next (V-A1).
async fn old_producers_cannot_do_anything(env: &Env) {
    let c = env.client().await;
    let topic: Arc<str> = env.unique("fence").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    for step in 0..4 {
        let (id, group) = (env.unique("producer"), env.unique("group"));
        let mut old = producer(&c, &id, 30).await.unwrap();
        if step >= 1 {
            send(&mut old, &topic, 0, &["old"]).await.unwrap();
        }
        if step >= 2 {
            old.flush().await.unwrap();
        }
        let mut new = producer(&c, &id, 30).await.unwrap();
        let result = async {
            if step != 3 {
                send(&mut old, &topic, 0, &["late"]).await?;
                old.flush().await?;
            }
            old.commit(&group, &[offset(&topic, 99, "")]).await
        };
        assert!(result.await.is_err(), "step {step}");
        new.commit(&group, &[offset(&topic, 1, "")]).await.unwrap();
        let committed = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
        assert_eq!(committed[&(topic.to_string(), 0)].offset, 1, "step {step}");
    }
    let mut p = producer(&c, &env.unique("producer"), 30).await.unwrap();
    send(&mut p, &topic, 0, &["end"]).await.unwrap();
    p.commit("unused", &[]).await.unwrap();
    assert_eq!(read(&mut subscribe(&c, &topic, true), 1).await, ["end"]);
}

/// Whoever sees committed offsets, and asks for the end of a partition after that, gets an offset behind all
/// records of that transaction (V-A2).
async fn offsets_are_visible_after_the_records(env: &Env) {
    let c = env.client().await;
    let reader = env.client().await;
    let topic: Arc<str> = env.unique("visible").into();
    let group = env.unique("group");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = producer(&c, &env.unique("producer"), 30).await.unwrap();
    for i in 1..=30 {
        // The offset in the group is the number of records that were sent.
        let commit = async {
            send(&mut p, &topic, 0, &["x"]).await.unwrap();
            p.commit(&group, &[offset(&topic, i, "")]).await.unwrap();
        };
        let watch = async {
            loop {
                let seen = reader
                    .committed_offsets(&group, &[(&topic, 0)])
                    .await
                    .unwrap();
                let seen = seen.get(&(topic.to_string(), 0)).map_or(0, |o| o.offset);
                let end = reader.list_offset(&topic, 0, LATEST, false).await.unwrap();
                // Each transaction before the last one has a marker as well.
                assert!(
                    end >= seen,
                    "{seen} committed, but the partition ends at {end}"
                );
                if seen == i {
                    assert!(
                        end >= 2 * i - 1,
                        "after transaction {i}, the partition ends at {end}"
                    );
                    return;
                }
            }
        };
        tokio::join!(commit, watch);
    }
}

/// If a record was acknowledged before a reader asks, it is not told that there is nothing new (V-A3).
async fn acknowledged_records_are_returned(env: &Env) {
    let c = env.client().await;
    let reader = env.client().await;
    let topic: Arc<str> = env.unique("ack").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    for i in 1..=30 {
        send(&mut p, &topic, 0, &["x"]).await.unwrap();
        p.flush().await.unwrap();
        assert_eq!(
            reader.list_offset(&topic, 0, LATEST, true).await.unwrap(),
            i
        );
    }
}

async fn forgotten_transactions_time_out(env: &Env) {
    let c = env.client().await;
    let topic: Arc<str> = env.unique("timeout").into();
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut forgotten = producer(&c, &env.unique("producer"), 2).await.unwrap();
    send(&mut forgotten, &topic, 0, &["forgotten"])
        .await
        .unwrap();
    forgotten.flush().await.unwrap();
    let mut p = producer(&c, &env.unique("producer"), 30).await.unwrap();
    send(&mut p, &topic, 0, &["behind"]).await.unwrap();
    p.commit("unused", &[]).await.unwrap();
    assert_eq!(read(&mut subscribe(&c, &topic, true), 1).await, ["behind"]);
    assert!(forgotten.commit("unused", &[]).await.is_err());
}

/// Gives each member its name and the number of members.
struct Names(String, mpsc::UnboundedSender<Option<Bytes>>);

impl Assignor for Names {
    fn metadata(&mut self) -> Bytes {
        self.0.clone().into()
    }

    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
        let n = members.len();
        let give = |m: &Bytes| format!("{} of {n}", str::from_utf8(m).unwrap()).into();
        members
            .iter()
            .map(|(id, m)| (id.clone(), give(m)))
            .collect()
    }

    fn assigned(&mut self, assignment: Option<Bytes>) {
        // Nobody listens any more at the end of a test.
        let _ = self.1.send(assignment);
    }
}

struct Members {
    env: Env,
    config: GroupConfig,
    tx: mpsc::UnboundedSender<Option<Bytes>>,
    rx: mpsc::UnboundedReceiver<Option<Bytes>>,
}

impl Members {
    async fn new(env: &Env) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let config = GroupConfig {
            group: env.unique("group"),
            protocol: "names".into(),
            instance_id: None,
            session_timeout: Duration::from_secs(6),
            rebalance_timeout: Duration::from_secs(10),
            check: Arc::default(),
        };
        Members {
            env: env.clone(),
            config,
            tx,
            rx,
        }
    }

    fn join(
        &self,
        name: &str,
        instance_id: Option<&str>,
    ) -> (watch::Sender<bool>, tokio::task::JoinHandle<Result<()>>) {
        let (stop, stopped) = watch::channel(false);
        let config = GroupConfig {
            instance_id: instance_id.map(str::to_string),
            ..self.config.clone()
        };
        let names = Names(name.into(), self.tx.clone());
        let env = self.env.clone();
        // Each member needs its own connection: Kafka answers a heartbeat only after a join before it.
        let run = async move { group::run(env.client().await, config, names, stopped).await };
        (stop, tokio::spawn(run))
    }

    /// Waits until all of these assignments were given out, and returns how many others there were.
    async fn wait_for(&mut self, want: &[&str]) -> usize {
        let mut want: Vec<_> = want.iter().map(|s| s.as_bytes()).collect();
        let mut others = 0;
        while !want.is_empty() {
            let next = tokio::time::timeout(Duration::from_secs(30), self.rx.recv()).await;
            let got = next.unwrap_or_else(|_| panic!("missing {want:?}")).unwrap();
            let before = want.len();
            want.retain(|w| Some(*w) != got.as_deref());
            others += usize::from(want.len() == before);
        }
        others
    }
}

async fn membership(env: &Env) {
    let mut m = Members::new(env).await;
    let _a = m.join("a", None);
    m.wait_for(&["a of 1"]).await;
    let (stop_b, b) = m.join("b", None);
    m.wait_for(&["a of 2", "b of 2"]).await;
    stop_b.send(true).unwrap();
    b.await.unwrap().unwrap();
    // It has said goodbye, so nobody has to wait until its session is over.
    let gone = Instant::now();
    m.wait_for(&["a of 1"]).await;
    assert!(gone.elapsed() < Duration::from_secs(5));
    // This one does not say goodbye.
    let (_stop, c) = m.join("c", None);
    m.wait_for(&["a of 2", "c of 2"]).await;
    c.abort();
    m.wait_for(&["a of 1"]).await;
}

/// Asking again would not help, so this is an error.
async fn a_group_can_refuse_a_member(env: &Env) {
    let mut m = Members::new(env).await;
    let _a = m.join("a", None);
    m.wait_for(&["a of 1"]).await;
    m.config.protocol = "others".into();
    let (_stop, b) = m.join("b", None);
    let ended = tokio::time::timeout(Duration::from_secs(10), b).await;
    let e = ended.expect("does not try again").unwrap().unwrap_err();
    assert_eq!(e.code(), Some(ResponseError::InconsistentGroupProtocol));

    let mut m = Members::new(env).await;
    m.config.session_timeout = Duration::from_millis(1);
    let (_stop, c) = m.join("c", None);
    let ended = tokio::time::timeout(Duration::from_secs(10), c).await;
    let e = ended.expect("does not try again").unwrap().unwrap_err();
    assert_eq!(e.code(), Some(ResponseError::InvalidSessionTimeout));
}

async fn static_members_come_back_without_a_rebalance(env: &Env) {
    let mut m = Members::new(env).await;
    let _a = m.join("a", Some("1"));
    m.wait_for(&["a of 1"]).await;
    let (stop, b) = m.join("b", Some("2"));
    m.wait_for(&["a of 2", "b of 2"]).await;
    stop.send(true).unwrap();
    b.await.unwrap().unwrap();
    let (_stop, b) = m.join("b", Some("2"));
    assert_eq!(m.wait_for(&["b of 2"]).await, 0, "others noticed it");
    // Two at the same time: the second one stays.
    let (_stop, _b) = m.join("b", Some("2"));
    m.wait_for(&["b of 2"]).await;
    let e = b.await.unwrap().unwrap_err();
    assert_eq!(e.code(), Some(ResponseError::FencedInstanceId));
}
