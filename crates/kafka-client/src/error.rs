use kafka_protocol::error::ResponseError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("connection closed")]
    Closed,
    #[error("timed out waiting for {0}")]
    Timeout(&'static str),
    /// The broker answered with an error code.
    #[error("{context}: {error:?}")]
    Broker {
        context: &'static str,
        error: ResponseError,
    },
    /// The broker does not know us, or is not the one that it says.
    #[error("cannot log in: {0}")]
    Login(String),
    #[error("protocol: {0}")]
    Protocol(String),
}

impl Error {
    pub fn protocol(msg: impl std::fmt::Display) -> Self {
        Error::Protocol(msg.to_string())
    }

    /// The broker's error, if that is what this is.
    pub fn code(&self) -> Option<ResponseError> {
        match self {
            Error::Broker { error, .. } => Some(*error),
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
            Error::Io(_) | Error::Closed | Error::Timeout(_) => true,
            Error::Broker { error, .. } => {
                error.is_retriable() || *error == ResponseError::ConcurrentTransactions
            }
            Error::Protocol(_) | Error::Login(_) => false,
        }
    }
}

/// Turns a response error code into a `Result`.
pub(crate) fn check(context: &'static str, code: i16) -> Result<()> {
    match ResponseError::try_from_code(code) {
        None => Ok(()),
        Some(error) => Err(Error::Broker { context, error }),
    }
}
