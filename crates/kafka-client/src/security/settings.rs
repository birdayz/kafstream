//! `security.protocol`, `ssl.*` and `sasl.*` as names and values (K-22).

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::time::Duration;

use serde_json::Value;

use super::oauth::{self, Refresh};
use super::{Login, Security, Tls, TlsConfig, TlsVersion, Token};
use crate::settings::Settings;
use crate::{Error, Result};

const KNOWN: &[&str] = &[
    "security.protocol",
    "ssl.protocol",
    "ssl.enabled.protocols",
    "ssl.cipher.suites",
    "ssl.keystore.type",
    "ssl.keystore.location",
    "ssl.keystore.password",
    "ssl.keystore.key",
    "ssl.keystore.certificate.chain",
    "ssl.key.password",
    "ssl.truststore.type",
    "ssl.truststore.location",
    "ssl.truststore.password",
    "ssl.truststore.certificates",
    "ssl.endpoint.identification.algorithm",
    "sasl.mechanism",
    "sasl.jaas.config",
    "sasl.login.refresh.window.factor",
    "sasl.login.refresh.window.jitter",
    "sasl.login.refresh.min.period.seconds",
    "sasl.login.refresh.buffer.seconds",
    "sasl.login.connect.timeout.ms",
    "sasl.login.read.timeout.ms",
    "sasl.login.retry.backoff.ms",
    "sasl.login.retry.backoff.max.ms",
    "sasl.oauthbearer.token.endpoint.url",
    "sasl.oauthbearer.client.credentials.client.id",
    "sasl.oauthbearer.client.credentials.client.secret",
    "sasl.oauthbearer.scope",
    "sasl.oauthbearer.header.urlencode",
    // As in librdkafka.
    "sasl.username",
    "sasl.password",
    "ssl.ca.location",
];

/// They are for brokers or for Kerberos, or change nothing for us.
const WITHOUT_EFFECT: &[&str] = &[
    "sasl.kerberos.service.name",
    "sasl.kerberos.kinit.cmd",
    "sasl.kerberos.ticket.renew.window.factor",
    "sasl.kerberos.ticket.renew.jitter",
    "sasl.kerberos.min.time.before.relogin",
    "sasl.oauthbearer.scope.claim.name",
    "sasl.oauthbearer.sub.claim.name",
    "sasl.oauthbearer.jwks.endpoint.url",
    "sasl.oauthbearer.jwks.endpoint.refresh.ms",
    "sasl.oauthbearer.jwks.endpoint.retry.backoff.ms",
    "sasl.oauthbearer.jwks.endpoint.retry.backoff.max.ms",
    "sasl.oauthbearer.clock.skew.seconds",
    "sasl.oauthbearer.expected.audience",
    "sasl.oauthbearer.expected.issuer",
];

/// For tokens that a provider gives for something that we have signed (KIP-1139).
const ASSERTION: &[&str] = &[
    "sasl.oauthbearer.assertion.algorithm",
    "sasl.oauthbearer.assertion.claim.aud",
    "sasl.oauthbearer.assertion.claim.exp.seconds",
    "sasl.oauthbearer.assertion.claim.iss",
    "sasl.oauthbearer.assertion.claim.jti.include",
    "sasl.oauthbearer.assertion.claim.nbf.seconds",
    "sasl.oauthbearer.assertion.claim.sub",
    "sasl.oauthbearer.assertion.file",
    "sasl.oauthbearer.assertion.private.key.file",
    "sasl.oauthbearer.assertion.private.key.passphrase",
    "sasl.oauthbearer.assertion.template.file",
];

/// Classes of Java, with those that do what we do anyway.
const CLASSES: &[(&str, &[&str])] = &[
    ("ssl.provider", &[]),
    ("ssl.keymanager.algorithm", &[]),
    ("ssl.trustmanager.algorithm", &[]),
    ("ssl.secure.random.implementation", &[]),
    (
        "ssl.engine.factory.class",
        &["org.apache.kafka.common.security.ssl.DefaultSslEngineFactory"],
    ),
    ("sasl.login.class", &[]),
    ("sasl.client.callback.handler.class", &[]),
    (
        "sasl.login.callback.handler.class",
        &[
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
            "org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler",
        ],
    ),
    (
        "sasl.oauthbearer.jwt.retriever.class",
        &[
            "org.apache.kafka.common.security.oauthbearer.DefaultJwtRetriever",
            "org.apache.kafka.common.security.oauthbearer.ClientCredentialsJwtRetriever",
            "org.apache.kafka.common.security.oauthbearer.FileJwtRetriever",
        ],
    ),
    (
        "sasl.oauthbearer.jwt.validator.class",
        &[
            "org.apache.kafka.common.security.oauthbearer.DefaultJwtValidator",
            "org.apache.kafka.common.security.oauthbearer.ClientJwtValidator",
        ],
    ),
];

/// See [`Security::from_settings`].
#[derive(Default)]
pub(super) struct SecuritySettings(BTreeMap<&'static str, String>);

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Config(what.to_string())
}

impl SecuritySettings {
    pub(super) fn take(all: &mut Settings) -> Result<Self> {
        let mut ours = Self::default();
        let classes = CLASSES.iter().map(|(name, _)| name);
        let names = KNOWN.iter().chain(WITHOUT_EFFECT).chain(ASSERTION);
        for name in names.chain(classes) {
            if let Some(value) = all.exact(name) {
                ours.set(name, &value)?;
            }
        }
        Ok(ours)
    }

    pub(super) fn security(&self) -> Result<Security> {
        Ok(Security {
            tls: self.tls()?,
            login: self.login()?,
        })
    }

    /// Returns whether there is such a setting.
    fn set(&mut self, name: &str, value: &str) -> Result<bool> {
        if let Some(known) = KNOWN.iter().find(|k| **k == name) {
            self.0.insert(known, value.to_string());
            return Ok(true);
        }
        if let Some((_, same)) = CLASSES.iter().find(|(n, _)| *n == name) {
            return match value.trim().is_empty() || same.contains(&value.trim()) {
                true => Ok(true),
                false => Err(wrong(format!(
                    "{name} is {value:?}, and this client cannot load classes of Java. For tokens there is \
                     `Login::oauth_bearer`, and for TLS `Tls::custom`"
                ))),
            };
        }
        if ASSERTION.contains(&name) {
            return Err(wrong(format!(
                "{name}: tokens for a signed assertion are not supported. `Login::oauth_bearer` takes a function for them"
            )));
        }
        Ok(WITHOUT_EFFECT.contains(&name))
    }

    pub(super) fn from_variables(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut all = Self::default();
        for name in KNOWN {
            if let Some(value) = get(&variable(name)) {
                all.set(name, &value)?;
            }
        }
        Ok(all)
    }

    /// `None` if it is not there or empty.
    fn text(&self, name: &str) -> Option<&str> {
        let value = self.0.get(name)?.trim();
        (!value.is_empty()).then_some(value)
    }

    fn list(&self, name: &str) -> Vec<&str> {
        let all = self.text(name).unwrap_or_default().split(',');
        all.map(str::trim).filter(|v| !v.is_empty()).collect()
    }

    fn number<T>(&self, name: &str, allowed: RangeInclusive<T>, default: T) -> Result<T>
    where
        T: std::str::FromStr + PartialOrd + std::fmt::Display,
    {
        let Some(text) = self.text(name) else {
            return Ok(default);
        };
        let number = text.parse().ok().filter(|n| allowed.contains(n));
        number.ok_or_else(|| {
            let (from, to) = allowed.into_inner();
            wrong(format!(
                "{name} is {text:?}, and not a number from {from} to {to}"
            ))
        })
    }

    /// Whether there is TLS, and a login.
    fn protocol(&self) -> Result<(bool, bool)> {
        let name = self.text("security.protocol").unwrap_or("PLAINTEXT");
        match name.to_ascii_uppercase().as_str() {
            "PLAINTEXT" => Ok((false, false)),
            "SSL" => Ok((true, false)),
            "SASL_PLAINTEXT" => Ok((false, true)),
            "SASL_SSL" => Ok((true, true)),
            _ => Err(wrong(format!(
                "security.protocol is {name:?}, and not PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL"
            ))),
        }
    }

    fn tls(&self) -> Result<Option<Tls>> {
        match self.protocol()?.0 {
            true => Tls::new(&self.tls_config()?).map(Some),
            false => Ok(None),
        }
    }

    fn tls_config(&self) -> Result<TlsConfig> {
        let mut config = TlsConfig::default();
        let inline = |name: &str| self.text(name).map(|pem| pem.as_bytes().to_vec());
        let file = |name: &str| self.text(name).map(|path| read_pem(name, path)).transpose();
        for store in ["ssl.keystore", "ssl.truststore"] {
            if let Some(format) = self.text(&format!("{store}.type"))
                && !format.eq_ignore_ascii_case("PEM")
            {
                return Err(wrong(format!(
                    "{store}.type is {format}, and only PEM is supported. {CONVERT}"
                )));
            }
            if self.text(&format!("{store}.password")).is_some() {
                return Err(wrong(format!(
                    "{store}.password is not for PEM, only ssl.key.password is"
                )));
            }
        }

        let chain = inline("ssl.keystore.certificate.chain");
        let (key, both) = (inline("ssl.keystore.key"), file("ssl.keystore.location")?);
        (config.certificate, config.key) = match (chain, key, both) {
            (None, None, both) => (both.clone(), both),
            (Some(_), Some(_), Some(_)) | (None, Some(_), Some(_)) | (Some(_), None, Some(_)) => {
                return Err(wrong(
                    "there are both ssl.keystore.location and ssl.keystore.key or ssl.keystore.certificate.chain",
                ));
            }
            (Some(chain), Some(key), None) => (Some(chain), Some(key)),
            (None, Some(_), None) => {
                return Err(wrong(
                    "ssl.keystore.key is set, but not ssl.keystore.certificate.chain",
                ));
            }
            (Some(_), None, None) => {
                return Err(wrong(
                    "ssl.keystore.certificate.chain is set, but not ssl.keystore.key",
                ));
            }
        };
        // The space around it can be a part of it.
        let password = self.0.get("ssl.key.password");
        config.key_password = password.filter(|p| !p.is_empty()).cloned();

        let trusted = [
            inline("ssl.truststore.certificates"),
            file("ssl.truststore.location")?,
            file("ssl.ca.location")?,
        ];
        let mut trusted = trusted.into_iter().flatten();
        config.trusted = trusted.next();
        if trusted.next().is_some() {
            return Err(wrong(
                "there is more than one of ssl.truststore.certificates, ssl.truststore.location and ssl.ca.location",
            ));
        }

        // Without a value it is switched off, which is something else than not being there.
        if let Some(algorithm) = self.0.get("ssl.endpoint.identification.algorithm") {
            config.check_name = match algorithm.trim().to_ascii_lowercase().as_str() {
                "https" => true,
                "" => false,
                _ => {
                    return Err(wrong(format!(
                        "ssl.endpoint.identification.algorithm is {algorithm:?}, and not https or empty"
                    )));
                }
            };
        }
        config.versions = self.tls_versions()?;
        let suites = self.list("ssl.cipher.suites").into_iter();
        config.cipher_suites = suites.map(String::from).collect();
        Ok(config)
    }

    fn tls_versions(&self) -> Result<Vec<TlsVersion>> {
        let read = |name: &str, version: &str| match version {
            "TLSv1.2" => Ok(Some(TlsVersion::V1_2)),
            "TLSv1.3" => Ok(Some(TlsVersion::V1_3)),
            // Java knows them as well, and does not use them any more.
            "TLSv1.1" | "TLSv1" | "SSLv3" | "SSLv2Hello" => Ok(None),
            _ => Err(wrong(format!(
                "{name} has {version:?}, and not TLSv1.2 or TLSv1.3"
            ))),
        };
        // Nothing newer than this.
        let newest = match self.text("ssl.protocol").unwrap_or("TLSv1.3") {
            // Java means the newest one with that.
            "TLS" => Some(TlsVersion::V1_3),
            version => read("ssl.protocol", version)?,
        };
        let mut versions = Vec::new();
        for version in match &self.list("ssl.enabled.protocols")[..] {
            [] => &["TLSv1.2", "TLSv1.3"],
            some => some,
        } {
            let version = read("ssl.enabled.protocols", version)?;
            if let (Some(version), Some(newest)) = (version, newest)
                && (version == TlsVersion::V1_2 || newest == TlsVersion::V1_3)
            {
                versions.push(version);
            }
        }
        match versions.is_empty() {
            false => Ok(versions),
            true => Err(wrong(
                "ssl.protocol and ssl.enabled.protocols leave no version of TLS. There are TLSv1.2 and TLSv1.3",
            )),
        }
    }

    fn login(&self) -> Result<Option<Login>> {
        if !self.protocol()?.1 {
            return Ok(None);
        }
        let missing = |name: &str| wrong(format!("{name} ({}) is not set", variable(name)));
        let mechanism = self
            .text("sasl.mechanism")
            .ok_or_else(|| missing("sasl.mechanism"))?;
        let options = match self.text("sasl.jaas.config") {
            Some(jaas) => jaas_options(jaas)?,
            None => BTreeMap::new(),
        };
        let user = |name: &str, option: &str| {
            let value = self.0.get(name).or_else(|| options.get(option));
            value.cloned().ok_or_else(|| match options.is_empty() {
                true => missing(name),
                false => wrong(format!("sasl.jaas.config has no {option}")),
            })
        };
        let password = || {
            Ok::<_, Error>((
                user("sasl.username", "username")?,
                user("sasl.password", "password")?,
            ))
        };
        let scram = |hash| {
            let (user, password) = password()?;
            let token = options.get("tokenauth");
            let token = token.is_some_and(|t| t.eq_ignore_ascii_case("true"));
            Ok::<_, Error>(Login::scram(hash, &user, &password, token))
        };
        let login = match mechanism.to_ascii_uppercase().as_str() {
            "PLAIN" => {
                let (user, password) = password()?;
                Login::plain(&user, &password)
            }
            "SCRAM-SHA-256" => scram(super::Hash::Sha256)?,
            "SCRAM-SHA-512" => scram(super::Hash::Sha512)?,
            "OAUTHBEARER" => self.oauth(&options)?.refresh(Refresh {
                window: self.number("sasl.login.refresh.window.factor", 0.5..=1.0, 0.8)?,
                jitter: self.number("sasl.login.refresh.window.jitter", 0.0..=0.25, 0.05)?,
                min_period: Duration::from_secs(self.number(
                    "sasl.login.refresh.min.period.seconds",
                    0..=900,
                    60,
                )?),
                buffer: Duration::from_secs(self.number(
                    "sasl.login.refresh.buffer.seconds",
                    0..=3600,
                    300,
                )?),
            })?,
            "GSSAPI" => {
                return Err(wrong(
                    "sasl.mechanism is GSSAPI, and Kerberos is not supported",
                ));
            }
            "AWS_MSK_IAM" => {
                return Err(wrong(
                    "sasl.mechanism is AWS_MSK_IAM, which only the Java client has. MSK also takes OAUTHBEARER with a token \
                     for it, see `Login::oauth_bearer`",
                ));
            }
            _ => {
                return Err(wrong(format!(
                    "sasl.mechanism is {mechanism:?}, and not PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER"
                )));
            }
        };
        login.check()?;
        Ok(Some(login))
    }

    fn oauth(&self, options: &BTreeMap<String, String>) -> Result<Login> {
        const ENDPOINT: &str = "sasl.oauthbearer.token.endpoint.url";
        let Some(endpoint) = self.text(ENDPOINT) else {
            return unsecured(options);
        };
        let extensions = extensions(options, "extension_")?;
        let (protocol, rest) = endpoint
            .split_once("://")
            .ok_or_else(|| wrong(format!("{ENDPOINT} is {endpoint:?}, which has no protocol")))?;
        match protocol.to_ascii_lowercase().as_str() {
            "file" => {
                let path = rest.to_string();
                Ok(Login::oauth_bearer(move || {
                    // A small local file, at the times when a token is needed.
                    let token = std::fs::read_to_string(&path);
                    let token = token.map_err(|e| wrong(format!("{ENDPOINT} {path}: {e}")));
                    let extensions = extensions.clone().into_iter();
                    let token = token.and_then(Token::jwt).map(|token| {
                        extensions.fold(token, |t, (name, value)| t.extension(name, value))
                    });
                    async move { token }
                }))
            }
            "http" | "https" => self.client_credentials(endpoint, options, extensions),
            _ => Err(wrong(format!(
                "{ENDPOINT} is {endpoint:?}, and not with http, https or file"
            ))),
        }
    }

    #[cfg(not(feature = "oidc"))]
    fn client_credentials(
        &self,
        _: &str,
        _: &BTreeMap<String, String>,
        _: BTreeMap<String, String>,
    ) -> Result<Login> {
        Err(wrong(
            "sasl.oauthbearer.token.endpoint.url needs the feature `oidc` of the crate `kafka-client`",
        ))
    }

    #[cfg(feature = "oidc")]
    fn client_credentials(
        &self,
        endpoint: &str,
        options: &BTreeMap<String, String>,
        extensions: BTreeMap<String, String>,
    ) -> Result<Login> {
        let either = |name: &str, option: &str| {
            let value = self.text(name).or(options.get(option).map(String::as_str));
            value.map(String::from)
        };
        let need = |name: &str, option: &str| {
            either(name, option).ok_or_else(|| wrong(format!("{name} is not set")))
        };
        let mut c = super::ClientCredentials::new(
            endpoint,
            need("sasl.oauthbearer.client.credentials.client.id", "clientId")?,
            need(
                "sasl.oauthbearer.client.credentials.client.secret",
                "clientSecret",
            )?,
        );
        c.scope = either("sasl.oauthbearer.scope", "scope");
        c.extensions = extensions;
        c.url_encode_header = match self.text("sasl.oauthbearer.header.urlencode") {
            None => false,
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            Some(v) => {
                return Err(wrong(format!(
                    "sasl.oauthbearer.header.urlencode is {v:?}, and not true or false"
                )));
            }
        };
        let millis = |name: &str, default: Duration| {
            let ms = self.number(name, 0..=u64::from(u32::MAX), default.as_millis() as u64);
            ms.map(Duration::from_millis)
        };
        c.connect_timeout = millis("sasl.login.connect.timeout.ms", c.connect_timeout)?;
        c.read_timeout = millis("sasl.login.read.timeout.ms", c.read_timeout)?;
        c.retry_backoff = millis("sasl.login.retry.backoff.ms", c.retry_backoff)?;
        c.retry_backoff_max = millis("sasl.login.retry.backoff.max.ms", c.retry_backoff_max)?;
        // The provider can have a certificate from somebody else than the brokers.
        let mut tls = SecuritySettings::default();
        for (name, value) in options.iter().filter(|(n, _)| n.starts_with("ssl.")) {
            if !tls.set(name, value)? {
                return Err(wrong(format!(
                    "sasl.jaas.config has an unknown option {name}"
                )));
            }
        }
        if !tls.0.is_empty() {
            c.tls = Some(Tls::new(&tls.tls_config()?)?);
        }
        Login::client_credentials(c)
    }
}

fn variable(name: &str) -> String {
    format!("KAFKA_{}", name.replace('.', "_").to_ascii_uppercase())
}

const CONVERT: &str = "`keytool -importkeystore -deststoretype PKCS12` and `openssl pkcs12 -nodes` convert other stores";

fn read_pem(name: &str, path: &str) -> Result<Vec<u8>> {
    let data = std::fs::read(path).map_err(|e| wrong(format!("{name} {path}: {e}")))?;
    // JKS, and PKCS#12 or a single certificate in DER.
    if data.starts_with(&[0xfe, 0xed, 0xfe, 0xed]) || data.starts_with(&[0x30, 0x82]) {
        return Err(wrong(format!(
            "{name} {path} is not in PEM format. {CONVERT}"
        )));
    }
    Ok(data)
}

fn extensions(
    options: &BTreeMap<String, String>,
    prefix: &str,
) -> Result<BTreeMap<String, String>> {
    let named = |(name, value): (&String, &String)| {
        Some((name.strip_prefix(prefix)?.to_string(), value.clone()))
    };
    let all = options.iter().filter_map(named).collect();
    oauth::check_extensions(&all)?;
    Ok(all)
}

/// Claims from the options of `OAuthBearerLoginModule`, for brokers for development.
fn unsecured(options: &BTreeMap<String, String>) -> Result<Login> {
    let extensions = extensions(options, "unsecuredLoginExtension_")?;
    if options.len() == extensions.len() {
        return Err(wrong(
            "OAUTHBEARER needs sasl.oauthbearer.token.endpoint.url or `Login::oauth_bearer`. For development, \
             sasl.jaas.config can have unsecuredLoginStringClaim_sub",
        ));
    }
    let mut claims = Vec::new();
    for (option, value) in options {
        let named = |prefix: &str| option.strip_prefix(prefix).filter(|n| !n.is_empty());
        let (name, value) = if let Some(name) = named("unsecuredLoginStringClaim_") {
            (name, Value::from(value.as_str()))
        } else if let Some(name) = named("unsecuredLoginNumberClaim_") {
            let number = value.trim().parse::<f64>().ok().filter(|n| n.is_finite());
            let number =
                number.ok_or_else(|| wrong(format!("{option} is {value:?}, and not a number")))?;
            (name, number.into())
        } else if let Some(name) = named("unsecuredLoginListClaim_") {
            // The first character is what is between them.
            let mut rest = value.chars();
            let list: Vec<&str> = match rest.next() {
                Some(between) if !rest.as_str().is_empty() => {
                    rest.as_str().split(between).collect()
                }
                _ => Vec::new(),
            };
            (name, list.into())
        } else {
            continue;
        };
        if name == "iat" || name == "exp" {
            return Err(wrong(format!("{option}: this claim cannot be set")));
        }
        claims.push((name.to_string(), value));
    }
    let option = |name: &str, default: &str| {
        let value = options.get(name).map(|v| v.trim());
        value
            .filter(|v| !v.is_empty())
            .unwrap_or(default)
            .to_string()
    };
    let principal = option("unsecuredLoginPrincipalClaimName", "sub");
    let user = claims.iter().find(|(name, _)| *name == principal);
    if user.is_none_or(|(_, v)| v.as_str().is_none_or(|v| v.trim().is_empty())) {
        return Err(wrong(format!(
            "sasl.jaas.config needs unsecuredLoginStringClaim_{principal}, which says who we are"
        )));
    }
    let lifetime = option("unsecuredLoginLifetimeSeconds", "3600");
    let lifetime = lifetime.parse::<u32>().map_err(|_| {
        wrong(format!(
            "unsecuredLoginLifetimeSeconds is {lifetime:?}, and not a number of seconds"
        ))
    })?;
    let lifetime = Duration::from_secs(lifetime.into());
    Ok(Login::unsecured_with(claims, lifetime, extensions))
}

/// `org.example.SomeLoginModule required name="value" ..;`
fn jaas_options(text: &str) -> Result<BTreeMap<String, String>> {
    // Never with the text in it, because there are passwords.
    let wrong = |what: &str| wrong(format!("sasl.jaas.config: {what}"));
    let mut words = JaasWords(text);
    let Some(Word::Text(class)) = words.next()? else {
        return Err(wrong("there is no login module"));
    };
    match words.next()? {
        Some(Word::Text(flag))
            if ["required", "requisite", "sufficient", "optional"]
                .contains(&flag.to_ascii_lowercase().as_str()) => {}
        _ => return Err(wrong("after the login module comes `required`")),
    }
    let known = [
        "PlainLoginModule",
        "ScramLoginModule",
        "OAuthBearerLoginModule",
    ];
    if !known.contains(&class.rsplit('.').next().unwrap_or_default()) {
        return Err(wrong(&format!(
            "{class} is a class of Java. Those of PLAIN, SCRAM and OAUTHBEARER are known, and `Login::oauth_bearer` \
             takes a function for tokens"
        )));
    }
    let mut options = BTreeMap::new();
    loop {
        let name = match words.next()? {
            Some(Word::End) => break,
            Some(Word::Text(name)) => name,
            _ => return Err(wrong("there is no `;` at the end")),
        };
        let (Some(Word::Equals), Some(Word::Text(value))) = (words.next()?, words.next()?) else {
            return Err(wrong(&format!("{name} has no value")));
        };
        options.insert(name, value);
    }
    match words.next()? {
        None => Ok(options),
        Some(_) => Err(wrong("there is more than one login module")),
    }
}

#[derive(PartialEq)]
enum Word {
    Text(String),
    Equals,
    End,
}

/// The words as `java.io.StreamTokenizer` sees them.
struct JaasWords<'a>(&'a str);

impl JaasWords<'_> {
    fn next(&mut self) -> Result<Option<Word>> {
        loop {
            self.0 = self.0.trim_start();
            // A comment.
            if self.0.starts_with("//") {
                self.0 = self.0.split_once('\n').map_or("", |(_, rest)| rest);
            } else if let Some(comment) = self.0.strip_prefix("/*") {
                self.0 = comment.split_once("*/").map_or("", |(_, rest)| rest);
            } else {
                break;
            }
        }
        let mut chars = self.0.chars();
        let Some(first) = chars.next() else {
            return Ok(None);
        };
        let word = match first {
            '=' => Word::Equals,
            ';' => Word::End,
            '"' | '\'' => {
                let mut value = String::new();
                loop {
                    match chars.next() {
                        Some(c) if c == first => break Word::Text(value),
                        Some('\\') => value.extend(chars.next().map(|c| match c {
                            'n' => '\n',
                            'r' => '\r',
                            't' => '\t',
                            c => c,
                        })),
                        Some(c) => value.push(c),
                        None => {
                            return Err(wrong("sasl.jaas.config: a value has no quote at its end"));
                        }
                    }
                }
            }
            _ => {
                let ends = |c: char| c.is_whitespace() || "=;\"'".contains(c);
                let end = self.0.find(ends).unwrap_or(self.0.len());
                let (word, rest) = self.0.split_at(end);
                self.0 = rest;
                return Ok(Some(Word::Text(word.into())));
            }
        };
        self.0 = chars.as_str();
        Ok(Some(word))
    }
}

#[cfg(test)]
mod tests {
    //! Many of these come from Apache Kafka 4.1.1, see `tests/java/LICENSE-kafka`.

    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use futures::FutureExt;

    use super::super::Kind;
    use super::*;
    use crate::network::{Network, Tcp};

    /// Java: ConsumerConfigTest.testCaseInsensitiveSecurityProtocol, ConsumerConfigTest.testInvalidSecurityProtocol
    /// Java: ProducerConfigTest.testCaseInsensitiveSecurityProtocol, ProducerConfigTest.testInvalidSecurityProtocol
    #[test]
    fn security_protocol_checks_ignore_case_but_keep_the_original() {
        let name = "security.protocol";
        let mut settings = SecuritySettings::default();
        assert!(settings.set(name, "sasl_ssl").unwrap());
        assert_eq!(settings.protocol().unwrap(), (true, true));
        assert_eq!(settings.text(name), Some("sasl_ssl"));
        assert!(settings.set(name, "abc").unwrap());
        assert!(
            matches!(settings.protocol(), Err(Error::Config(message)) if message.contains(name))
        );
    }

    fn login(all: &[(&str, &str)]) -> Result<Login> {
        let mut settings = SecuritySettings::default();
        settings.set("security.protocol", "SASL_PLAINTEXT")?;
        for (name, value) in all {
            assert!(settings.set(name, value)?, "{name}");
        }
        Ok(settings.login()?.expect("there is one"))
    }

    #[track_caller]
    fn wrong(all: &[(&str, &str)], why: &str) {
        match login(all) {
            Err(Error::Config(e)) if e.contains(why) => {}
            Err(e) => panic!("not because of {why:?}: {e}"),
            Ok(_) => panic!("it was accepted"),
        }
    }

    const OAUTH: (&str, &str) = ("sasl.mechanism", "OAUTHBEARER");

    /// The first token, and claims in it.
    fn token(options: &str) -> Result<(String, Value)> {
        let jaas = format!(
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required {options};"
        );
        let Kind::OAuth { source, .. } = login(&[OAUTH, ("sasl.jaas.config", &jaas)])?.0 else {
            unreachable!()
        };
        let token = source(std::sync::Arc::new(Tcp)).now_or_never().unwrap()?;
        let message = String::from_utf8(token.message()?.to_vec()).unwrap();
        let claims = message.split('.').nth(1).unwrap();
        let claims = URL_SAFE_NO_PAD.decode(claims).unwrap();
        Ok((message, serde_json::from_slice(&claims).unwrap()))
    }

    /// Java: OAuthBearerUnsecuredLoginCallbackHandlerTest.minimalToken
    #[test]
    fn a_token_that_nobody_has_signed() {
        let before = Tcp.now_ms();
        let (message, claims) = token("unsecuredLoginStringClaim_sub=user").unwrap();
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#);
        assert!(message.starts_with(&format!("n,,\u{1}auth=Bearer {header}.")));
        assert!(message.ends_with(".\u{1}\u{1}"));
        assert_eq!(claims["sub"], "user");
        assert_eq!(claims.as_object().unwrap().len(), 3);
        let (iat, exp) = (
            claims["iat"].as_f64().unwrap(),
            claims["exp"].as_f64().unwrap(),
        );
        assert!((exp - iat - 3600.0).abs() < 0.001);
        assert!((iat * 1000.0).round() as i64 >= before);
    }

    /// Java: OAuthBearerUnsecuredLoginCallbackHandlerTest.validOptionsWithExplicitOptionValues
    #[test]
    fn all_claims_of_an_unsecured_token() {
        let (_, claims) = token(
            "unsecuredLoginStringClaim_principal=user unsecuredLoginListClaim_list=\",1,2,\" \
             unsecuredLoginListClaim_emptyList1=\"\" unsecuredLoginListClaim_emptyList2=\",\" \
             unsecuredLoginNumberClaim_number=\"1\" unsecuredLoginLifetimeSeconds=\"10000\" \
             unsecuredLoginPrincipalClaimName=principal unsecuredLoginScopeClaimName=putScopeInHere \
             unsecuredLoginListClaim_putScopeInHere=\"|scope1|scope2\"",
        )
        .unwrap();
        assert_eq!(claims["principal"], "user");
        assert_eq!(claims["list"], serde_json::json!(["1", "2", ""]));
        assert_eq!(claims["emptyList1"], serde_json::json!([]));
        assert_eq!(claims["emptyList2"], serde_json::json!([]));
        assert_eq!(claims["number"], 1.0);
        assert_eq!(
            claims["putScopeInHere"],
            serde_json::json!(["scope1", "scope2"])
        );
        let lifetime = claims["exp"].as_f64().unwrap() - claims["iat"].as_f64().unwrap();
        assert!((lifetime - 10_000.0).abs() < 0.001);
        assert_eq!(claims.as_object().unwrap().len(), 8);
    }

    /// Java: OAuthBearerUnsecuredLoginCallbackHandlerTest.addsExtensions, OAuthBearerUnsecuredLoginCallbackHandlerTest.throwsErrorOnInvalidExtensionName, OAuthBearerUnsecuredLoginCallbackHandlerTest.throwsErrorOnInvalidExtensionValue, OAuthBearerUnsecuredJwsTest.missingPrincipal, OAuthBearerUnsecuredJwsTest.blankPrincipalName
    #[test]
    fn extensions_and_wrong_options_of_an_unsecured_token() {
        let user = "unsecuredLoginStringClaim_sub=user";
        let (message, _) = token(&format!("{user} unsecuredLoginExtension_testId=\"1\"")).unwrap();
        assert!(message.ends_with("\u{1}testId=1\u{1}\u{1}"));
        for (options, why) in [
            (
                format!("{user} unsecuredLoginExtension_test.Id=\"1\""),
                "test.Id",
            ),
            (
                format!("{user} unsecuredLoginExtension_testId=\"Çalifornia\""),
                "testId",
            ),
            // Without a token.
            (
                "unsecuredLoginExtension_testId=\"1\"".into(),
                "token.endpoint",
            ),
            (String::new(), "token.endpoint"),
            (
                "unsecuredLoginNumberClaim_a=\"1\"".into(),
                "unsecuredLoginStringClaim_sub",
            ),
            (
                "unsecuredLoginStringClaim_sub=\"   \"".into(),
                "unsecuredLoginStringClaim_sub",
            ),
            (format!("{user} unsecuredLoginStringClaim_exp=x"), "exp"),
            (format!("{user} unsecuredLoginNumberClaim_a=x"), "number"),
            (
                format!("{user} unsecuredLoginLifetimeSeconds=x"),
                "unsecuredLoginLifetimeSeconds",
            ),
        ] {
            match token(&options) {
                Err(Error::Config(e)) if e.contains(why) => {}
                other => panic!("{options}: {other:?}"),
            }
        }
    }

    /// Java: OAuthBearerLoginCallbackHandlerTest.testHandleSaslExtensionsCallback, OAuthBearerLoginCallbackHandlerTest.testHandleSaslExtensionsCallbackWithInvalidExtension
    #[test]
    fn extensions_for_tokens_of_a_provider() {
        let read = |options: &[(&str, &str)]| {
            let all = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
            extensions(&all.collect(), "extension_")
        };
        let all = [
            ("extension_foo", "1"),
            ("extension_bar", "2"),
            ("EXTENSION_baz", "3"),
            ("clientId", "me"),
        ];
        let found = read(&all).unwrap();
        let found: Vec<_> = found.iter().map(|(k, v)| (&**k, &**v)).collect();
        assert_eq!(found, [("bar", "2"), ("foo", "1")]);
        assert!(read(&[("extension_foo", "\u{1}")]).is_err());
        assert!(read(&[("extension_auth", "this key isn't allowed")]).is_err());
    }

    /// Java: ExpiringCredentialRefreshConfigTest.fromGoodConfig
    #[test]
    fn when_to_get_a_new_token() {
        let user = "a.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=user;";
        let refresh = |all: &[(&str, &str)]| {
            let all = [&[OAUTH, ("sasl.jaas.config", user)], all].concat();
            match login(&all).map(|l| l.0) {
                Ok(Kind::OAuth { refresh, .. }) => Ok(refresh),
                Err(e) => Err(e.to_string()),
                _ => unreachable!(),
            }
        };
        let java = Refresh {
            window: 0.8,
            jitter: 0.05,
            min_period: Duration::from_secs(60),
            buffer: Duration::from_secs(300),
        };
        assert_eq!(refresh(&[]).unwrap(), java);
        assert_eq!(Refresh::default(), java);
        let other = refresh(&[
            ("sasl.login.refresh.window.factor", "0.5"),
            ("sasl.login.refresh.window.jitter", "0.25"),
            ("sasl.login.refresh.min.period.seconds", "900"),
            ("sasl.login.refresh.buffer.seconds", "3600"),
        ]);
        assert_eq!(
            other.unwrap(),
            Refresh {
                window: 0.5,
                jitter: 0.25,
                min_period: Duration::from_secs(900),
                buffer: Duration::from_secs(3600),
            }
        );
        for (name, value) in [
            ("sasl.login.refresh.window.factor", "0.4"),
            ("sasl.login.refresh.window.factor", "1.1"),
            ("sasl.login.refresh.window.jitter", "0.26"),
            ("sasl.login.refresh.min.period.seconds", "901"),
            ("sasl.login.refresh.buffer.seconds", "3601"),
            ("sasl.login.refresh.buffer.seconds", "-1"),
            ("sasl.login.refresh.window.factor", "NaN"),
        ] {
            let e = refresh(&[(name, value)]).unwrap_err();
            assert!(e.contains(name), "{e}");
        }
    }

    /// Those of `JaasContextTest`, as far as a client needs them.
    #[test]
    fn jaas_as_java_reads_it() {
        let read = |text: &str| jaas_options(text);
        for (text, options) in [
            ("a.PlainLoginModule required;", &[][..]),
            ("PlainLoginModule REQUIRED ;", &[]),
            (
                "a.PlainLoginModule required username=\"ann\" password='x y';",
                &[("username", "ann"), ("password", "x y")],
            ),
            (
                "a.ScramLoginModule\n  required\n username=ann // a comment\n /* one more */ password=\"a\\\"b\\\\c;=\";",
                &[("username", "ann"), ("password", "a\"b\\c;=")],
            ),
            (
                "a.PlainLoginModule required k-e_y$1=v-a.l_u$e;",
                &[("k-e_y$1", "v-a.l_u$e")],
            ),
        ] {
            let expected = options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            assert_eq!(read(text).unwrap(), expected, "{text}");
        }
        for (text, why) in [
            ("", "no login module"),
            (";", "no login module"),
            ("a.PlainLoginModule", "required"),
            ("a.PlainLoginModule username=ann;", "required"),
            ("a.PlainLoginModule required", "`;`"),
            ("a.PlainLoginModule required username=\"ann\"", "`;`"),
            (
                "a.PlainLoginModule required username;",
                "username has no value",
            ),
            (
                "a.PlainLoginModule required username=;",
                "username has no value",
            ),
            ("a.PlainLoginModule required password=\"secret;", "no quote"),
            (
                "a.PlainLoginModule required; b.PlainLoginModule required;",
                "more than one",
            ),
            (
                "com.sun.security.auth.module.Krb5LoginModule required;",
                "class of Java",
            ),
        ] {
            let e = read(text).unwrap_err().to_string();
            assert!(e.contains(why), "{text}: {e}");
            assert!(!e.contains("secret"));
        }
    }

    #[test]
    fn wrong_logins_are_explained() {
        let plain = ("sasl.mechanism", "PLAIN");
        wrong(&[], "sasl.mechanism (KAFKA_SASL_MECHANISM) is not set");
        wrong(&[("sasl.mechanism", "GSSAPI")], "Kerberos");
        wrong(&[("sasl.mechanism", "AWS_MSK_IAM")], "Login::oauth_bearer");
        wrong(&[("sasl.mechanism", "INVALID")], "INVALID");
        wrong(&[plain, ("sasl.username", "a")], "sasl.password");
        wrong(
            &[plain, ("sasl.username", ""), ("sasl.password", "x")],
            "there is no user",
        );
        wrong(
            &[("sasl.login.callback.handler.class", "com.example.Handler")],
            "Login::oauth_bearer",
        );
        wrong(&[("sasl.oauthbearer.assertion.file", "x")], "assertion");
        for (url, why) in [
            ("www.example.com", "no protocol"),
            ("ftp://ftp.example.com", "http, https or file"),
        ] {
            wrong(&[OAUTH, ("sasl.oauthbearer.token.endpoint.url", url)], why);
        }
        // Java needs this class for its token endpoint, and we do the same without it.
        let handler =
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler";
        login(&[
            plain,
            ("sasl.username", "a"),
            ("sasl.password", "b"),
            ("sasl.login.callback.handler.class", handler),
            ("sasl.kerberos.service.name", "kafka"),
        ])
        .unwrap();
        let mut settings = SecuritySettings::default();
        assert!(!settings.set("sasl.mechanisms", "PLAIN").unwrap());
    }
}
