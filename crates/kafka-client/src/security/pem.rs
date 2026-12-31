//! Certificates and private keys in PEM format.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockDecryptMut, KeyIvInit};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use sha1::{Digest, Sha1};
use x509_cert::der::asn1::{ObjectIdentifier, OctetStringRef};
use x509_cert::der::{self, Decode, Reader, SliceReader};
use x509_cert::spki::AlgorithmIdentifierRef;

use crate::{Error, Result};

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Config(what.to_string())
}

/// What is between `-----BEGIN X-----` and `-----END X-----`, with that name. The text around it does not count.
fn sections(pem: &[u8]) -> Result<Vec<(String, Vec<u8>)>> {
    // A text with a certificate can have a comment in any encoding.
    let text = String::from_utf8_lossy(pem);
    let mut all = Vec::new();
    let mut rest = &*text;
    while let Some((_, after)) = rest.split_once("-----BEGIN ") {
        let parts = after.split_once("-----").and_then(|(name, body)| {
            let (body, rest) = body.split_once(&format!("-----END {name}-----"))?;
            Some((name, body, rest))
        });
        let (name, body, after) =
            parts.ok_or_else(|| wrong("PEM: there is a BEGIN without its END"))?;
        rest = after;
        if body.contains("Proc-Type:") {
            return Err(wrong(format!(
                "PEM: the {name} is encrypted in the old way of OpenSSL. `openssl pkcs8 -topk8` converts it"
            )));
        }
        let base64: String = body.split_whitespace().collect();
        let der = BASE64.decode(base64);
        let der = der.map_err(|e| wrong(format!("PEM: the {name} is not in base64: {e}")))?;
        all.push((name.to_string(), der));
    }
    Ok(all)
}

pub(super) fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let all = sections(pem)?.into_iter();
    let all: Vec<_> = all
        .filter(|(name, _)| name == "CERTIFICATE")
        .map(|(_, der)| CertificateDer::from(der))
        .collect();
    match all.is_empty() {
        true => Err(wrong("there is no certificate in PEM format")),
        false => Ok(all),
    }
}

pub(super) fn private_key(pem: &[u8], password: Option<&str>) -> Result<PrivateKeyDer<'static>> {
    let mut keys = sections(pem)?;
    keys.retain(|(name, _)| name.ends_with("PRIVATE KEY"));
    let [(name, der)] = &mut keys[..] else {
        return Err(wrong(match keys.len() {
            0 => "there is no private key in PEM format".to_string(),
            n => format!("there are {n} private keys, and not one"),
        }));
    };
    let der = std::mem::take(der);
    if name != "ENCRYPTED PRIVATE KEY" && password.is_some() {
        return Err(wrong(
            "there is a password for the private key, but the key is not encrypted",
        ));
    }
    match (name.as_str(), password) {
        ("PRIVATE KEY", _) => Ok(PrivatePkcs8KeyDer::from(der).into()),
        ("RSA PRIVATE KEY", _) => Ok(PrivateKeyDer::Pkcs1(der.into())),
        ("EC PRIVATE KEY", _) => Ok(PrivateKeyDer::Sec1(der.into())),
        ("ENCRYPTED PRIVATE KEY", None) => Err(wrong(
            "the private key is encrypted, and there is no password for it",
        )),
        ("ENCRYPTED PRIVATE KEY", Some(password)) => {
            Ok(PrivatePkcs8KeyDer::from(decrypt(&der, password)?).into())
        }
        (name, _) => Err(wrong(format!("a {name} is not supported"))),
    }
}

/// What old versions of OpenSSL and Java use.
const SHA1_AND_3DES: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.12.1.3");

/// `EncryptedPrivateKeyInfo` of PKCS#8.
fn decrypt(der: &[u8], password: &str) -> Result<Vec<u8>> {
    let invalid = |e: der::Error| wrong(format!("the encrypted private key is invalid: {e}"));
    let (algorithm, data) =
        both::<AlgorithmIdentifierRef<'_>, OctetStringRef<'_>>(der).map_err(invalid)?;
    let refused = || wrong("the password of the private key is wrong, or the key is damaged");
    if algorithm.oid == SHA1_AND_3DES {
        let parameters = algorithm.parameters.ok_or_else(refused)?;
        let parameters = der::Encode::to_der(&parameters).map_err(invalid)?;
        let (salt, rounds) = both::<OctetStringRef<'_>, u32>(&parameters).map_err(invalid)?;
        // Each character has two bytes, and there is a zero at the end.
        let password: Vec<u8> = password
            .encode_utf16()
            .chain([0])
            .flat_map(u16::to_be_bytes)
            .collect();
        let key = derive::<24>(1, &password, salt.as_bytes(), rounds);
        let iv = derive::<8>(2, &password, salt.as_bytes(), rounds);
        return cbc::Decryptor::<des::TdesEde3>::new(&key.into(), &iv.into())
            .decrypt_padded_vec_mut::<Pkcs7>(data.as_bytes())
            .map_err(|_| refused());
    }
    let scheme = pkcs5::EncryptionScheme::try_from(algorithm).map_err(|_| {
        wrong(format!(
            "the private key is encrypted with {}, which is not supported. `openssl pkcs8 -topk8 -v2 aes-256-cbc` converts it",
            algorithm.oid
        ))
    })?;
    scheme
        .decrypt(password, data.as_bytes())
        .map_err(|_| refused())
}

/// A sequence of two values.
fn both<'a, A: Decode<'a>, B: Decode<'a>>(der: &'a [u8]) -> der::Result<(A, B)> {
    let mut reader = SliceReader::new(der)?;
    let both = reader.sequence(|r| Ok((r.decode()?, r.decode()?)))?;
    reader.finish(both)
}

/// The keys of PKCS#12 (RFC 7292, appendix B.2) with SHA-1.
fn derive<const N: usize>(id: u8, password: &[u8], salt: &[u8], rounds: u32) -> [u8; N] {
    const BLOCK: usize = 64;
    let fill = |data: &[u8]| -> Vec<u8> {
        let len = data.len().div_ceil(BLOCK) * BLOCK;
        data.iter().copied().cycle().take(len).collect()
    };
    let mut input = [fill(salt), fill(password)].concat();
    let mut out = [0; N];
    for part in out.chunks_mut(20) {
        let mut hash = Sha1::new()
            .chain_update([id; BLOCK])
            .chain_update(&input)
            .finalize();
        for _ in 1..rounds {
            hash = Sha1::digest(hash);
        }
        part.copy_from_slice(&hash[..part.len()]);
        // Adds the hash and one to each block, as big numbers.
        for block in input.chunks_mut(BLOCK) {
            let mut carry = 1;
            for (i, byte) in block.iter_mut().enumerate().rev() {
                carry += u16::from(*byte) + u16::from(hash[i % 20]);
                *byte = carry as u8;
                carry >>= 8;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// From the tests of OpenSSL and others for this function.
    #[test]
    fn keys_of_pkcs12() {
        let password: Vec<u8> = "smeg\0".encode_utf16().flat_map(u16::to_be_bytes).collect();
        let salt = [0x0a, 0x58, 0xcf, 0x64, 0x53, 0x0d, 0x82, 0x3f];
        let key = derive::<24>(1, &password, &salt, 1);
        assert_eq!(
            hex(&key),
            "8aaae6297b6cb04642ab5b077851284eb7128f1a2a7fbca3"
        );
        let iv = derive::<8>(2, &password, &salt, 1);
        assert_eq!(hex(&iv), "79993dfe048d3b76");
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn broken_files_are_errors() {
        for (pem, why) in [
            ("", "no private key"),
            ("-----BEGIN PRIVATE KEY-----\nAAAA", "without its END"),
            (
                "-----BEGIN PRIVATE KEY-----\n!\n-----END PRIVATE KEY-----",
                "base64",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n\nAAAA\n-----END RSA PRIVATE KEY-----",
                "openssl pkcs8",
            ),
        ] {
            let e = private_key(pem.as_bytes(), None).unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        }
        for der in [&[][..], &[0x30, 0x80], &[0x30, 2, 5, 0]] {
            assert!(decrypt(der, "x").is_err());
        }
    }
}
