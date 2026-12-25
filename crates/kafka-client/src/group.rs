//! Consumer group membership (classic protocol) with a custom assignor.

use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    GroupId, HeartbeatRequest, JoinGroupRequest, LeaveGroupRequest, SyncGroupRequest,
};
use kafka_protocol::protocol::{Request, StrBytes};
use tokio::sync::watch;

use crate::client::{Client, Coordinator, Lane, request_timeout, str_bytes};
use crate::error::check;
use crate::{Error, Result};

#[derive(Debug, Clone)]
pub struct GroupConfig {
    pub group: String,
    /// Name of the assignment protocol. All members need the same one.
    pub protocol: String,
    /// Static membership: a restarted member with the same ID gets its assignment back without a
    /// rebalance.
    pub instance_id: Option<String>,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
}

pub trait Assignor: Send + 'static {
    /// Sent to the leader with every join.
    fn metadata(&mut self) -> Bytes;
    /// Runs on the leader: (member, metadata) in, (member, assignment) out.
    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)>;
    /// Called after each rebalance, or with `None` when this member has been removed from the group.
    fn assigned(&mut self, assignment: Option<Bytes>);
}

/// Stays in the group until `stop` becomes true, then leaves it. Ends with an error if somebody else has joined
/// with the same [`GroupConfig::instance_id`]: taking it back would go on forever.
pub async fn run(
    client: Client,
    config: GroupConfig,
    mut assignor: impl Assignor,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let mut member_id = String::new();
    let mut stopped = std::pin::pin!(async move {
        // An error means that the sender is gone, which is a stop as well.
        let _ = stop.wait_for(|s| *s).await;
    });
    loop {
        let session = session(&client, &config, &mut assignor, &mut member_id);
        let error = tokio::select! {
            r = session => r.expect_err("a session only ends with an error"),
            () = &mut stopped => break,
        };
        match error.code() {
            Some(ResponseError::RebalanceInProgress | ResponseError::MemberIdRequired) => continue,
            Some(ResponseError::FencedInstanceId) => {
                assignor.assigned(None);
                return Err(error);
            }
            Some(ResponseError::UnknownMemberId) => {
                member_id.clear();
                assignor.assigned(None);
            }
            _ => client.forget_coordinator(Coordinator::Group, &config.group),
        }
        tracing::warn!("group {}: rejoining after: {error}", config.group);
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
            () = &mut stopped => break,
        }
    }
    // Static members keep their assignment for when they come back.
    if config.instance_id.is_none() && !member_id.is_empty() {
        let req = LeaveGroupRequest::default()
            .with_group_id(GroupId(str_bytes(&config.group)))
            .with_members(vec![
                MemberIdentity::default().with_member_id(str_bytes(&member_id)),
            ]);
        if let Err(e) = send(&client, &config, &req, 3, Duration::from_secs(5)).await {
            tracing::debug!("leaving group {} failed: {e}", config.group);
        }
    }
    Ok(())
}

async fn send<R: Request>(
    client: &Client,
    config: &GroupConfig,
    req: &R,
    max_version: i16,
    timeout: Duration,
) -> Result<R::Response> {
    let broker = client
        .coordinator(Coordinator::Group, &config.group)
        .await?;
    let conn = client.conn(broker, Lane::Group).await?;
    request_timeout(&conn, req, max_version, timeout).await
}

/// Joins, syncs and sends heartbeats until something fails. A rebalance counts as a failure too.
async fn session(
    client: &Client,
    config: &GroupConfig,
    assignor: &mut impl Assignor,
    member_id: &mut String,
) -> Result<()> {
    let group = GroupId(str_bytes(&config.group));
    let instance_id = config.instance_id.as_deref().map(str_bytes);
    let protocol_type = StrBytes::from_static_str("kstreams");

    let req = JoinGroupRequest::default()
        .with_group_id(group.clone())
        .with_session_timeout_ms(config.session_timeout.as_millis() as i32)
        .with_rebalance_timeout_ms(config.rebalance_timeout.as_millis() as i32)
        .with_member_id(str_bytes(member_id))
        .with_group_instance_id(instance_id.clone())
        .with_protocol_type(protocol_type)
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(str_bytes(&config.protocol))
                .with_metadata(assignor.metadata()),
        ]);
    let timeout = config.rebalance_timeout + Duration::from_secs(10);
    let joined = send(client, config, &req, 5, timeout).await?;
    if !joined.member_id.is_empty() {
        *member_id = joined.member_id.to_string();
    }
    check("JoinGroup", joined.error_code)?;

    let mut assignments = Vec::new();
    if joined.leader == joined.member_id {
        let members: Vec<(String, Bytes)> = joined
            .members
            .iter()
            .map(|m| (m.member_id.to_string(), m.metadata.clone()))
            .collect();
        for (member, assignment) in assignor.assign(&members) {
            assignments.push(
                SyncGroupRequestAssignment::default()
                    .with_member_id(str_bytes(&member))
                    .with_assignment(assignment),
            );
        }
    }
    let req = SyncGroupRequest::default()
        .with_group_id(group.clone())
        .with_generation_id(joined.generation_id)
        .with_member_id(joined.member_id.clone())
        .with_group_instance_id(instance_id.clone())
        .with_assignments(assignments);
    let synced = send(client, config, &req, 3, timeout).await?;
    check("SyncGroup", synced.error_code)?;
    assignor.assigned(Some(synced.assignment));

    let req = HeartbeatRequest::default()
        .with_group_id(group)
        .with_generation_id(joined.generation_id)
        .with_member_id(joined.member_id)
        .with_group_instance_id(instance_id);
    let interval = config.session_timeout / 10;
    let mut last_ok = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(interval).await;
        match send(client, config, &req, 3, config.session_timeout / 3).await {
            Ok(resp) => {
                check("Heartbeat", resp.error_code)?;
                last_ok = tokio::time::Instant::now();
            }
            Err(e @ (Error::Io(_) | Error::Closed | Error::Timeout(_)))
                if last_ok.elapsed() < config.session_timeout =>
            {
                tracing::warn!("heartbeat failed, trying again: {e}");
                client.forget_coordinator(Coordinator::Group, &config.group);
            }
            Err(e) => return Err(e),
        }
    }
}
