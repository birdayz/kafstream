use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::api_versions_response::{
    ApiVersion, FinalizedFeatureKey, SupportedFeatureKey,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Message, Request, VersionRange};

/// The release whose supported request versions the cluster imitates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Era {
    Kafka2_1,
    Kafka2_8,
    Kafka3_9,
    #[default]
    Kafka4_1,
}

struct Versions {
    key: i16,
    codec: VersionRange,
    handled_max: i16,
    /// Versions in upstream releases 2.1.1, 2.8.2, 3.9.1, 4.1.1.
    releases: [(i16, i16); 4],
}

impl Versions {
    const fn new<R: Request>(handled_max: i16, releases: [(i16, i16); 4]) -> Self {
        Self {
            key: R::KEY,
            codec: <R as Message>::VERSIONS,
            handled_max,
            releases,
        }
    }

    fn for_era(&self, era: Era, transaction_v2: bool, redpanda: bool) -> Option<ApiVersion> {
        let (lo, hi) = if redpanda {
            redpanda_range(ApiKey::try_from(self.key).ok()?)?
        } else {
            self.releases[era as usize]
        };
        // Pre-4.0 requests that the codec no longer understands cannot be advertised.
        let lo = lo.max(self.codec.min);
        let hi = hi.min(self.codec.max).min(self.handled_max);
        let hi = if !transaction_v2
            && matches!(self.key, EndTxnRequest::KEY | TxnOffsetCommitRequest::KEY)
        {
            hi.min(4)
        } else {
            hi
        };
        (lo <= hi).then(|| {
            ApiVersion::default()
                .with_api_key(self.key)
                .with_min_version(lo)
                .with_max_version(hi)
        })
    }
}

// Release ranges include stable versions only. The first number is the newest version we handle.
const APIS: &[Versions] = &[
    Versions::new::<ProduceRequest>(13, [(0, 7), (0, 9), (0, 11), (3, 13)]),
    Versions::new::<FetchRequest>(18, [(0, 10), (0, 12), (0, 17), (4, 18)]),
    Versions::new::<ListOffsetsRequest>(10, [(0, 4), (0, 6), (0, 9), (1, 10)]),
    Versions::new::<MetadataRequest>(13, [(0, 7), (0, 11), (0, 12), (0, 13)]),
    Versions::new::<OffsetCommitRequest>(9, [(0, 6), (0, 8), (0, 9), (2, 9)]),
    Versions::new::<OffsetFetchRequest>(9, [(0, 5), (0, 7), (0, 9), (1, 9)]),
    Versions::new::<FindCoordinatorRequest>(6, [(0, 2), (0, 3), (0, 6), (0, 6)]),
    Versions::new::<JoinGroupRequest>(9, [(0, 3), (0, 7), (0, 9), (0, 9)]),
    Versions::new::<HeartbeatRequest>(4, [(0, 2), (0, 4), (0, 4), (0, 4)]),
    Versions::new::<LeaveGroupRequest>(5, [(0, 2), (0, 4), (0, 5), (0, 5)]),
    Versions::new::<SyncGroupRequest>(5, [(0, 2), (0, 5), (0, 5), (0, 5)]),
    Versions::new::<ConsumerGroupHeartbeatRequest>(1, [(1, 0), (1, 0), (1, 0), (0, 1)]),
    Versions::new::<ConsumerGroupDescribeRequest>(1, [(1, 0), (1, 0), (1, 0), (0, 1)]),
    Versions::new::<DescribeGroupsRequest>(6, [(0, 2), (0, 5), (0, 5), (0, 6)]),
    Versions::new::<ListGroupsRequest>(5, [(0, 2), (0, 4), (0, 5), (0, 5)]),
    Versions::new::<SaslHandshakeRequest>(1, [(0, 1); 4]),
    Versions::new::<ApiVersionsRequest>(4, [(0, 2), (0, 3), (0, 4), (0, 4)]),
    Versions::new::<CreateTopicsRequest>(7, [(0, 3), (0, 7), (0, 7), (2, 7)]),
    Versions::new::<DeleteTopicsRequest>(6, [(0, 3), (0, 6), (0, 6), (1, 6)]),
    Versions::new::<DeleteRecordsRequest>(2, [(0, 1), (0, 2), (0, 2), (0, 2)]),
    Versions::new::<InitProducerIdRequest>(5, [(0, 1), (0, 4), (0, 5), (0, 5)]),
    Versions::new::<OffsetForLeaderEpochRequest>(4, [(0, 2), (0, 4), (0, 4), (2, 4)]),
    Versions::new::<AddPartitionsToTxnRequest>(3, [(0, 1), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<AddOffsetsToTxnRequest>(4, [(0, 1), (0, 3), (0, 4), (0, 4)]),
    Versions::new::<EndTxnRequest>(5, [(0, 1), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<TxnOffsetCommitRequest>(5, [(0, 2), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<SaslAuthenticateRequest>(2, [(0, 0), (0, 2), (0, 2), (0, 2)]),
    Versions::new::<CreatePartitionsRequest>(3, [(0, 1), (0, 3), (0, 3), (0, 3)]),
    Versions::new::<DeleteGroupsRequest>(2, [(0, 1), (0, 2), (0, 2), (0, 2)]),
    Versions::new::<OffsetDeleteRequest>(0, [(1, 0), (0, 0), (0, 0), (0, 0)]),
];

// Captured from ApiVersions on Redpanda v26.3.2. Only the APIs with simulated handlers are listed.
fn redpanda_range(api: ApiKey) -> Option<(i16, i16)> {
    Some(match api {
        ApiKey::Produce => (0, 10),
        ApiKey::Fetch => (4, 16),
        ApiKey::ListOffsets => (0, 6),
        ApiKey::Metadata => (0, 13),
        ApiKey::OffsetCommit | ApiKey::OffsetFetch => (1, 10),
        ApiKey::FindCoordinator
        | ApiKey::Heartbeat
        | ApiKey::LeaveGroup
        | ApiKey::SyncGroup
        | ApiKey::DescribeGroups
        | ApiKey::ApiVersions
        | ApiKey::OffsetForLeaderEpoch => (0, 4),
        ApiKey::JoinGroup | ApiKey::DeleteTopics => (0, 6),
        ApiKey::ListGroups => (0, 5),
        ApiKey::SaslHandshake | ApiKey::AddOffsetsToTxn => (0, 1),
        ApiKey::CreateTopics => (0, 7),
        ApiKey::DeleteRecords | ApiKey::SaslAuthenticate | ApiKey::DeleteGroups => (0, 2),
        ApiKey::InitProducerId
        | ApiKey::AddPartitionsToTxn
        | ApiKey::EndTxn
        | ApiKey::TxnOffsetCommit
        | ApiKey::CreatePartitions => (0, 3),
        ApiKey::OffsetDelete => (0, 0),
        _ => return None,
    })
}

// ApiVersionsRequest.isValid in the Java client. A one-byte name can be both ends.
fn software_field(field: &str) -> bool {
    let bytes = field.as_bytes();
    bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
}

fn valid_software(request: &ApiVersionsRequest) -> bool {
    software_field(&request.client_software_name)
        && software_field(&request.client_software_version)
}

impl Era {
    fn range(self, key: ApiKey, transaction_v2: bool, redpanda: bool) -> Option<ApiVersion> {
        APIS.iter()
            .find(|r| r.key == key as i16)?
            .for_era(self, transaction_v2, redpanda)
    }

    pub(super) fn accepts(
        self,
        key: ApiKey,
        version: i16,
        transaction_v2: bool,
        redpanda: bool,
    ) -> bool {
        self.range(key, transaction_v2, redpanda)
            .is_some_and(|r| (r.min_version..=r.max_version).contains(&version))
    }

    pub(super) fn api_versions(
        self,
        version: i16,
        request: &ApiVersionsRequest,
        transaction_v2: bool,
        redpanda: bool,
    ) -> ApiVersionsResponse {
        if !redpanda && version >= 3 && !valid_software(request) {
            return ApiVersionsResponse::default()
                .with_error_code(ResponseError::InvalidRequest.code());
        }
        let mut reply = self.versions(transaction_v2, redpanda);
        if version == 3 {
            // Before v4 a supported range starting at zero was not readable (KAFKA-17011).
            reply.supported_features.retain(|f| f.min_version != 0);
        }
        reply
    }

    fn versions(self, transaction_v2: bool, redpanda: bool) -> ApiVersionsResponse {
        let response = ApiVersionsResponse::default().with_api_keys(
            APIS.iter()
                .filter_map(|r| r.for_era(self, transaction_v2, redpanda))
                .collect(),
        );
        let mut supported = Vec::new();
        let mut finalized = Vec::new();
        for (setting, level, enabled) in [
            ("group.version", 1, self == Self::Kafka4_1 && !redpanda),
            ("transaction.version", 2, transaction_v2),
        ] {
            if enabled {
                let name = super::text(setting);
                supported.push(
                    SupportedFeatureKey::default()
                        .with_name(name.clone())
                        .with_min_version(0)
                        .with_max_version(level),
                );
                finalized.push(
                    FinalizedFeatureKey::default()
                        .with_name(name)
                        .with_min_version_level(level)
                        .with_max_version_level(level),
                );
            }
        }
        if finalized.is_empty() {
            response
        } else {
            response
                .with_finalized_features_epoch(1)
                .with_supported_features(supported)
                .with_finalized_features(finalized)
        }
    }

    pub(super) fn unsupported(self, redpanda: bool) -> ApiVersionsResponse {
        let keys = if redpanda {
            self.versions(false, true).api_keys
        } else if self == Self::Kafka2_1 {
            vec![] // Before KIP-511.
        } else {
            self.range(ApiKey::ApiVersions, false, false)
                .into_iter()
                .collect()
        };
        ApiVersionsResponse::default()
            .with_error_code(ResponseError::UnsupportedVersion.code())
            .with_api_keys(keys)
    }
}
