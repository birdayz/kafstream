use std::sync::Arc;

use kafka_protocol::error::ResponseError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// What can go wrong. New kinds can come.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
// With a small tag, the compiler copies each `Result` with this error in pieces that are not aligned. That was a fifth of the
// time that it takes to send a record.
#[repr(u64)]
pub enum Error {
    #[error("io: {0}")]
    Io(Arc<std::io::Error>),
    /// The connection ended before the answer came. Nobody knows whether the request had an effect.
    #[error("connection closed")]
    Closed,
    /// One attempt took too long.
    #[error("timed out waiting for {0}")]
    Timeout(&'static str),
    /// Time or retries ran out. This is the last recorded failure.
    #[error("gave up: {0}")]
    GaveUp(Arc<Error>),
    /// The broker answered with an error code, and maybe with more about it.
    #[error("{context}: {error:?}{}", message.as_ref().map(|m| format!(" ({m})")).unwrap_or_default())]
    Broker {
        context: &'static str,
        error: ResponseError,
        message: Option<Arc<str>>,
    },
    /// A topic mutation exceeded its quota. On retry timeout the delay is what remains.
    #[error("{context}: ThrottlingQuotaExceeded{}", message.as_ref().map(|m| format!(" ({m})")).unwrap_or_default())]
    ThrottlingQuotaExceeded {
        context: &'static str,
        message: Option<Arc<str>>,
        throttle_time_ms: i32,
    },
    /// The broker is too old or too new for this.
    #[error("not supported by the broker: {0}")]
    UnsupportedVersion(String),
    /// A setting is wrong.
    #[error("configuration: {0}")]
    Config(String),
    /// The broker does not know us, or is not the one that it says.
    #[error("cannot log in: {0}")]
    Login(String),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error(transparent)]
    Consumer(#[from] crate::consumer::ConsumerError),
    /// The partition has no records at this offset: they were deleted, or there never were any.
    #[error("offset {offset} is out of range")]
    OffsetOutOfRange { offset: i64 },
    /// The partition has lost records that were read already, because a replica without them has become the leader. What
    /// is there now is the same up to `diverged`, if the broker knows that.
    #[error(
        "the log was truncated, and offset {offset} is not in it any more (it diverges at {diverged:?})"
    )]
    LogTruncated {
        offset: i64,
        diverged: Option<crate::fetcher::Position>,
    },
    /// Something did not happen in the time that the settings of a producer allow for it.
    #[error("{0}")]
    Expired(String),
    /// A record is larger than the settings allow.
    #[error("{0}")]
    TooLarge(String),
    /// A call that is not possible now, for example a commit without a transaction.
    #[error("{0}")]
    State(String),
    /// The transaction of these records was aborted before they were sent.
    #[error("the transaction was aborted")]
    Aborted,
    /// The transaction cannot be committed any more. After an abort, the producer can go on.
    #[error("the transaction has to be aborted: {0}")]
    Abortable(Box<Error>),
    /// The broker has refused other records of the same batch, and none of it is written. This one may well be good.
    #[error("not written, because other records of the same batch are invalid")]
    OtherRecords,
    /// Something else has failed before, so this was not even tried.
    #[error("not possible after an earlier error: {0}")]
    Earlier(Box<Error>),
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(Arc::new(e))
    }
}

impl Error {
    pub fn protocol(msg: impl std::fmt::Display) -> Self {
        Error::Protocol(msg.to_string())
    }

    pub fn broker(context: &'static str, error: ResponseError) -> Self {
        Error::Broker {
            context,
            error,
            message: None,
        }
    }

    /// The broker's error, if that is what this is.
    pub fn code(&self) -> Option<ResponseError> {
        match self {
            Error::Broker { error, .. } => Some(*error),
            Error::ThrottlingQuotaExceeded { .. } => Some(ResponseError::ThrottlingQuotaExceeded),
            Error::Consumer(crate::consumer::ConsumerError::TopicAuthorization(_)) => {
                Some(ResponseError::TopicAuthorizationFailed)
            }
            Error::GaveUp(last) => last.code(),
            Error::Abortable(e) | Error::Earlier(e) => e.code(),
            _ => None,
        }
    }

    /// Another producer with the same transactional ID has taken over.
    pub fn is_fenced(&self) -> bool {
        matches!(
            self.code(),
            Some(
                ResponseError::ProducerFenced
                    | ResponseError::InvalidProducerEpoch
                    | ResponseError::InvalidProducerIdMapping
            )
        )
    }

    /// Worth another attempt, after refreshing metadata.
    pub fn is_retriable(&self) -> bool {
        match self {
            Error::Io(_)
            | Error::Closed
            | Error::Timeout(_)
            | Error::GaveUp(_)
            | Error::Expired(_) => true,
            Error::ThrottlingQuotaExceeded { .. } => {
                ResponseError::ThrottlingQuotaExceeded.is_retriable()
            }
            Error::Broker { error, .. } => {
                error.is_retriable() || *error == ResponseError::ConcurrentTransactions
            }
            Error::UnsupportedVersion(_)
            | Error::Config(_)
            | Error::Login(_)
            | Error::Protocol(_)
            | Error::Consumer(_)
            | Error::OffsetOutOfRange { .. }
            | Error::LogTruncated { .. }
            | Error::TooLarge(_)
            | Error::State(_)
            | Error::Aborted
            | Error::Abortable(_)
            | Error::OtherRecords
            | Error::Earlier(_) => false,
        }
    }

    /// A local timeout, including exhaustion of the retry budget.
    pub fn is_timeout(&self) -> bool {
        matches!(self, Error::Timeout(_) | Error::GaveUp(_))
    }

    /// There is no connection, or no answer on it. A request that was sent may or may not have had an effect.
    pub fn is_disconnect(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Closed | Error::Timeout(_))
    }

    /// What we know about the cluster is out of date. (`InvalidMetadataException` in Java.)
    pub fn is_stale_metadata(&self) -> bool {
        use ResponseError::*;
        let stale = |e| {
            matches!(
                e,
                UnknownTopicOrPartition
                    | LeaderNotAvailable
                    | NotLeaderOrFollower
                    | ReplicaNotAvailable
                    | NetworkException
                    | KafkaStorageError
                    | ListenerNotFound
                    | FencedLeaderEpoch
                    | PreferredLeaderNotAvailable
                    | EligibleLeadersNotAvailable
                    | ElectionNotNeeded
                    | UnknownTopicId
                    | InconsistentTopicId
            )
        };
        self.is_disconnect() || self.code().is_some_and(stale)
    }
}

/// Turns the error code of an answer into a `Result`.
pub fn check(context: &'static str, code: i16) -> Result<()> {
    match ResponseError::try_from_code(code) {
        None => Ok(()),
        Some(error) => Err(Error::broker(context, error)),
    }
}

/// The same, with what the broker says about it.
pub fn check_with(context: &'static str, code: i16, message: Option<&str>) -> Result<()> {
    let message = message.filter(|m| !m.is_empty()).map(Arc::from);
    match ResponseError::try_from_code(code) {
        None => Ok(()),
        Some(error) => Err(Error::Broker {
            context,
            error,
            message,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: ErrorsTest.testUniqueErrorCodes
    #[test]
    fn kafka_4_1_1_error_codes() {
        // Every code in Errors.java. The flags follow each exception's superclass chain.
        const RETRIABLE: &[i16] = &[
            2, 3, 5, 6, 7, 9, 13, 14, 15, 16, 19, 20, 41, 51, 56, 70, 71, 72, 74, 75, 78, 80, 83,
            84, 88, 89, 100, 103, 106, 122, 123, 133,
        ];
        for code in (-1..=133).filter(|&code| code != 0) {
            let err = check("test", code).unwrap_err();
            let decoded = err.code().unwrap();
            assert!(!matches!(decoded, ResponseError::Unknown(_)), "{code}");
            assert_eq!(decoded.code(), code);
            assert_eq!(err.is_retriable(), RETRIABLE.contains(&code), "{decoded:?}");
        }
        // Like Java's UNKNOWN_SERVER_ERROR, unknown codes are not retriable.
        // Keep the original value for diagnostics.
        let err = check("test", i16::MAX).unwrap_err();
        assert_eq!(err.code(), Some(ResponseError::Unknown(i16::MAX)));
        assert!(!err.is_retriable());
    }

    /// Java: ErrorsTest.testNoneException
    #[test]
    fn zero_is_success() {
        assert!(check("test", 0).is_ok());
    }
}
