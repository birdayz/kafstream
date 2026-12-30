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
