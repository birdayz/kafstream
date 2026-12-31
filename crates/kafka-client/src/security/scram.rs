//! SCRAM (RFC 5802): both sides show that they know the password, and nobody sends it.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use hmac::digest::KeyInit;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;

use crate::{Error, Result};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Hash {
    Sha256,
    Sha512,
}

macro_rules! with {
    ($hash:expr, $t:ident => $body:expr) => {
        match $hash {
            Hash::Sha256 => {
                type $t = Sha256;
                $body
            }
            Hash::Sha512 => {
                type $t = Sha512;
                $body
            }
        }
    };
}

impl Hash {
    fn hash(self, data: &[u8]) -> Vec<u8> {
        with!(self, T => T::digest(data).to_vec())
    }

    fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        with!(self, T => {
            let mut mac = <Hmac<T> as KeyInit>::new_from_slice(key).expect("any length");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        })
    }

    fn salted(self, password: &str, salt: &[u8], rounds: u32) -> Vec<u8> {
        with!(self, T => {
            let mut out = vec![0; T::output_size()];
            pbkdf2::pbkdf2::<Hmac<T>>(password.as_bytes(), salt, rounds, &mut out).expect("any length");
            out
        })
    }
}

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Login(format!("SCRAM: {what}"))
}

/// The messages of the client, without the network.
pub(super) struct Scram {
    hash: Hash,
    nonce: String,
    /// The first message without its header.
    bare: String,
}

impl Scram {
    /// `token`: the user and the password are the ID and the HMAC of a delegation token.
    pub fn new(hash: Hash, user: &str, nonce: &str, token: bool) -> Self {
        let user = user.replace('=', "=3D").replace(',', "=2C");
        let token = if token { ",tokenauth=true" } else { "" };
        Scram {
            hash,
            nonce: nonce.into(),
            bare: format!("n={user},r={nonce}{token}"),
        }
    }

    pub fn message(&self) -> Bytes {
        format!("n,,{}", self.bare).into()
    }

    /// The last message, and what the broker has to answer if it knows the password.
    pub fn answer(&self, password: &str, server: &[u8]) -> Result<(Bytes, Expected)> {
        let hash = self.hash;
        let server = str::from_utf8(server).map_err(|_| wrong("the answer is not text"))?;
        // In this order. Something reserved can come before, and extensions after them.
        let mut parts = server.split(',').peekable();
        parts.next_if(|p| p.strip_prefix("m=").is_some_and(is_value));
        let mut part = |name: &str| parts.next().and_then(|p| p.strip_prefix(name));
        let nonce = part("r=").ok_or_else(|| wrong("no nonce"))?;
        let is_ours = nonce.starts_with(&self.nonce) && nonce.len() > self.nonce.len();
        if !is_ours || !nonce.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(wrong("the nonce is not ours"));
        }
        let salt = part("s=").and_then(|s| BASE64.decode(s).ok());
        let salt = salt.ok_or_else(|| wrong("no salt"))?;
        let rounds = part("i=").filter(|i| i.bytes().all(|b| b.is_ascii_digit()));
        let rounds = rounds.and_then(|i| i.parse::<u32>().ok());
        // Fewer would make it easy to guess the password from the proof, and more would keep us busy forever.
        let rounds = rounds.filter(|i| (4096..=1_000_000).contains(i));
        let rounds = rounds.ok_or_else(|| wrong("not 4096 to 1000000 iterations"))?;
        if !parts.all(is_extension) {
            return Err(wrong("something that is no extension"));
        }
        let salted = hash.salted(password, &salt, rounds);
        let client_key = hash.hmac(&salted, b"Client Key");
        let stored_key = hash.hash(&client_key);
        // `biws` is the header `n,,`.
        let last = format!("c=biws,r={nonce}");
        let all = format!("{},{server},{last}", self.bare);
        let signature = hash.hmac(&stored_key, all.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&signature)
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = hash.hmac(&salted, b"Server Key");
        let expected = hash.hmac(&server_key, all.as_bytes());
        Ok((
            format!("{last},p={}", BASE64.encode(proof)).into(),
            Expected(expected),
        ))
    }
}

fn is_extension(part: &str) -> bool {
    part.split_once('=').is_some_and(|(name, value)| {
        let named = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphabetic());
        named && is_value(value)
    })
}

fn is_value(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| matches!(b, 1..=0x7f) && b != b',')
}

/// The signature of a broker that knows the password.
#[derive(Debug, PartialEq)]
pub(super) struct Expected(Vec<u8>);

impl Expected {
    pub fn check(&self, server: &[u8]) -> Result<()> {
        let server = str::from_utf8(server).map_err(|_| wrong("the answer is not text"))?;
        let mut parts = server.split(',');
        let first = parts.next().unwrap_or_default();
        if let Some(why) = first.strip_prefix("e=")
            && is_value(why)
            && !why.contains('=')
            && parts.clone().next().is_none()
        {
            return Err(wrong(format!("the broker says {why}")));
        }
        let signature = first.strip_prefix("v=").and_then(|v| BASE64.decode(v).ok());
        match signature {
            Some(signature) if bool::from(self.0.ct_eq(&signature)) && parts.all(is_extension) => {
                Ok(())
            }
            // Otherwise it does not know the password either, and is somebody else.
            _ => Err(wrong(
                "the broker could not show that it knows the password",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of RFC 7677. Parts come from Apache Kafka, see `tests/java/LICENSE-kafka`.
    ///
    /// Java: ScramFormatterTest.rfc7677Example
    #[test]
    fn scram_messages_are_those_of_the_rfc() {
        let first = Scram::new(Hash::Sha256, "user", "rOprNGfwEbeRWgbNEkqO", false);
        assert_eq!(first.message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let (last, expected) = first.answer("pencil", server.as_bytes()).unwrap();
        assert_eq!(
            last,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        expected
            .check(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
    }

    #[test]
    fn a_broker_cannot_make_it_easy_for_itself() {
        let first = Scram::new(Hash::Sha512, "a,b=c", "abc", false);
        assert_eq!(first.message(), "n,,n=a=2Cb=3Dc,r=abc");
        for (server, why) in [
            ("r=abcd,s=AAAA,i=1", "4096"),
            ("r=abcd,s=AAAA,i=4000000000", "4096"),
            ("r=xyz,s=AAAA,i=4096", "not ours"),
            ("r=abc,s=AAAA,i=4096", "not ours"),
            ("r=abcd,i=4096", "salt"),
        ] {
            let e = first.answer("x", server.as_bytes()).unwrap_err();
            assert!(e.to_string().contains(why), "{e}");
        }
    }

    const EXTENSIONS: [&str; 3] = [
        "ext=val1",
        "anotherext=name1=value1 name2=another test value \"'!$[]()",
        "first=val1,second=name1 = value ,third=123",
    ];
    const NO_EXTENSIONS: [&str; 7] = [
        "ext1=value",
        "ext",
        "ext=value1,value2",
        "ext=,",
        "ext =value",
        "ext=bad\0value",
        "ext=réservé",
    ];

    /// Java: ScramMessagesTest.validServerFirstMessage, ScramMessagesTest.invalidServerFirstMessage
    #[test]
    fn first_messages_of_a_broker() {
        let first = Scram::new(Hash::Sha256, "user", "abc", false);
        let read = |server: &str| first.answer("x", server.as_bytes()).is_ok();
        assert!(read("r=abcd,s=AAAA,i=4096"));
        for extensions in EXTENSIONS {
            assert!(read(&format!("r=abcd,s=AAAA,i=8192,{extensions}")));
        }
        for reserved in ["m=reserved-value", "m=name1=value1 name2=another"] {
            assert!(read(&format!("{reserved},r=abcd,s=AAAA,i=4096")));
        }
        for wrong in NO_EXTENSIONS {
            assert!(!read(&format!("r=abcd,s=AAAA,i=8192,{wrong}")), "{wrong}");
        }
        for server in [
            "m,r=abcd,s=AAAA,i=4096",
            "m=,r=abcd,s=AAAA,i=4096",
            "m=bad\0value,r=abcd,s=AAAA,i=4096",
            "m=name,value,r=abcd,s=AAAA,i=4096",
            "r=abcd,invalid,s=AAAA,i=4096",
            "r=abcd,s==123,i=4096",
            "r=abcd,s=AAAA,i=0",
            "r=abcd,s=AAAA,i=+4096",
            "r=abc d,s=AAAA,i=4096",
            "r=abcd,s=AAAA,i=4096.5",
            "r=abcd,s=AAAA",
            "r=abcd,s=!,i=4096",
            "s=AAAA,i=4096",
            "n,,n=abc,r=abcd",
            "",
        ] {
            assert!(!read(server), "{server}");
        }
    }

    /// Java: ScramMessagesTest.validServerFinalMessage, ScramMessagesTest.invalidServerFinalMessage
    #[test]
    fn last_messages_of_a_broker() {
        let expected = Expected(b"signature".to_vec());
        let check = |server: &str| expected.check(server.as_bytes());
        check("v=c2lnbmF0dXJl").unwrap();
        for extensions in EXTENSIONS {
            check(&format!("v=c2lnbmF0dXJl,{extensions}")).unwrap();
        }
        for wrong in NO_EXTENSIONS {
            assert!(check(&format!("v=c2lnbmF0dXJl,{wrong}")).is_err());
            assert!(check(&format!("e=unknown-user,{wrong}")).is_err());
        }
        let e = check("e=invalid-encoding").unwrap_err().to_string();
        assert!(e.contains("invalid-encoding"), "{e}");
        for server in [
            "",
            "v=",
            "v=c2ln",
            "v=c2lnbmF0dXJk",
            "v=1=23",
            "e=error1,error2",
            "error=x,v=c2lnbmF0dXJl",
        ] {
            assert!(check(server).is_err(), "{server}");
        }
    }

    /// Java: ScramFormatterTest.saslName, ScramMessagesTest.validClientFirstMessage
    #[test]
    fn names_of_users() {
        for (user, sent) in [
            ("user1", "user1"),
            ("123", "123"),
            ("1,2", "1=2C2"),
            ("user=A", "user=3DA"),
            ("user==B", "user=3D=3DB"),
            ("user,1", "user=2C1"),
            ("user 1", "user 1"),
            (",", "=2C"),
            ("=", "=3D"),
        ] {
            let first = Scram::new(Hash::Sha256, user, "abc", false).message();
            assert_eq!(first, format!("n,,n={sent},r=abc"));
        }
        let token = Scram::new(Hash::Sha256, "id", "abc", true).message();
        assert_eq!(token, "n,,n=id,r=abc,tokenauth=true");
    }
}
