use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::api_versions_response::ApiVersion;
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

    fn for_era(&self, era: Era) -> Option<ApiVersion> {
        let (lo, hi) = self.releases[era as usize];
        // Pre-4.0 requests that the codec no longer understands cannot be advertised.
        let lo = lo.max(self.codec.min);
        let hi = hi.min(self.codec.max).min(self.handled_max);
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
    Versions::new::<OffsetFetchRequest>(7, [(0, 5), (0, 7), (0, 9), (1, 9)]),
    Versions::new::<FindCoordinatorRequest>(3, [(0, 2), (0, 3), (0, 6), (0, 6)]),
    Versions::new::<JoinGroupRequest>(9, [(0, 3), (0, 7), (0, 9), (0, 9)]),
    Versions::new::<HeartbeatRequest>(4, [(0, 2), (0, 4), (0, 4), (0, 4)]),
    Versions::new::<LeaveGroupRequest>(5, [(0, 2), (0, 4), (0, 5), (0, 5)]),
    Versions::new::<SyncGroupRequest>(5, [(0, 2), (0, 5), (0, 5), (0, 5)]),
    Versions::new::<SaslHandshakeRequest>(1, [(0, 1); 4]),
    Versions::new::<ApiVersionsRequest>(4, [(0, 2), (0, 3), (0, 4), (0, 4)]),
    Versions::new::<CreateTopicsRequest>(7, [(0, 3), (0, 7), (0, 7), (2, 7)]),
    Versions::new::<DeleteTopicsRequest>(6, [(0, 3), (0, 6), (0, 6), (1, 6)]),
    Versions::new::<DeleteRecordsRequest>(2, [(0, 1), (0, 2), (0, 2), (0, 2)]),
    Versions::new::<InitProducerIdRequest>(5, [(0, 1), (0, 4), (0, 5), (0, 5)]),
    Versions::new::<OffsetForLeaderEpochRequest>(4, [(0, 2), (0, 4), (0, 4), (2, 4)]),
    Versions::new::<AddPartitionsToTxnRequest>(3, [(0, 1), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<AddOffsetsToTxnRequest>(4, [(0, 1), (0, 3), (0, 4), (0, 4)]),
    Versions::new::<EndTxnRequest>(4, [(0, 1), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<TxnOffsetCommitRequest>(4, [(0, 2), (0, 3), (0, 4), (0, 5)]),
    Versions::new::<SaslAuthenticateRequest>(2, [(0, 0), (0, 2), (0, 2), (0, 2)]),
];

impl Era {
    fn range(self, key: ApiKey) -> Option<ApiVersion> {
        APIS.iter().find(|r| r.key == key as i16)?.for_era(self)
    }

    pub(super) fn accepts(self, key: ApiKey, version: i16) -> bool {
        self.range(key)
            .is_some_and(|r| (r.min_version..=r.max_version).contains(&version))
    }

    pub(super) fn versions(self) -> ApiVersionsResponse {
        ApiVersionsResponse::default()
            .with_api_keys(APIS.iter().filter_map(|r| r.for_era(self)).collect())
    }

    pub(super) fn unsupported(self) -> ApiVersionsResponse {
        let keys = if self == Self::Kafka2_1 {
            vec![] // Before KIP-511.
        } else {
            self.range(ApiKey::ApiVersions).into_iter().collect()
        };
        ApiVersionsResponse::default()
            .with_error_code(ResponseError::UnsupportedVersion.code())
            .with_api_keys(keys)
    }
}
