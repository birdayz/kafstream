//! The files that configure Redpanda.

use std::{
    collections::BTreeMap,
    fmt::{Display, Write},
    net::SocketAddr,
};

use testcontainers::TestcontainersError;

use super::{
    Redpanda, Sasl, Tls, ADMIN_API_PORT, HTTP_PROXY_PORT, KAFKA_PORT, SCHEMA_REGISTRY_PORT,
};

/// Where the entrypoint puts the files of [`files`].
const CONFIG_DIR: &str = "/etc/redpanda/testcontainers";

/// Kafka listener for clients in the container: rpk, the schema registry and the HTTP proxy. They cannot use the
/// others, whose advertised addresses are not reachable from there.
const INTERNAL_KAFKA_PORT: u16 = 9192;
/// Admin API without TLS, for rpk in the container.
const INTERNAL_ADMIN_API_PORT: u16 = 9744;
const RPC_PORT: u16 = 33145;

/// What `rpk redpanda start --mode=dev-container` sets, except for the creation of topics. Redpanda ignores what rpk
/// sets if there is a `.bootstrap.yaml`.
const DEV_CONTAINER_PROPERTIES: [(&str, &str); 7] = [
    ("fetch_reads_debounce_timeout", "10"),
    ("group_initial_rebalance_delay", "0"),
    ("group_topic_partitions", "3"),
    ("log_segment_size_min", "1"),
    ("storage_min_free_bytes", "10485760"),
    ("topic_partitions_per_shard", "1000"),
    ("write_caching_default", "true"),
];

/// The files that the entrypoint waits for, with their names.
pub(super) fn files(
    redpanda: &Redpanda,
    advertised: SocketAddr,
    ready_message: &str,
) -> Result<Vec<(&'static str, String)>, TestcontainersError> {
    validate(redpanda).map_err(TestcontainersError::other)?;
    let lines = |lines: &[&str]| lines.iter().map(|l| format!("{l}\n")).collect::<String>();

    let ports = [
        INTERNAL_KAFKA_PORT,
        SCHEMA_REGISTRY_PORT.as_u16(),
        HTTP_PROXY_PORT.as_u16(),
    ];
    let hosts: Vec<_> = redpanda.listeners.iter().map(|(h, _)| h.as_str()).collect();
    let users: Vec<_> = redpanda
        .sasl
        .iter()
        .flat_map(|sasl| sasl.users.iter().map(move |u| (sasl, u)))
        .flat_map(|(sasl, u)| [u.name.as_str(), &u.password, sasl.mechanism.name()])
        .collect();

    let mut files = vec![
        ("redpanda.yaml", node_config(redpanda, advertised)),
        (".bootstrap.yaml", bootstrap_config(redpanda)),
        ("ports", ports.map(|p| format!("{p}\n")).concat()),
        ("listener-hosts", lines(&hosts)),
        ("users", lines(&users)),
        ("ready-message", lines(&[ready_message])),
    ];
    if let Some(tls) = &redpanda.tls {
        files.push(("cert.pem", tls.cert.clone()));
        files.push(("key.pem", tls.key.clone()));
    }
    Ok(files)
}

fn validate(redpanda: &Redpanda) -> Result<(), String> {
    let mut ports = vec![
        KAFKA_PORT.as_u16(),
        ADMIN_API_PORT.as_u16(),
        SCHEMA_REGISTRY_PORT.as_u16(),
        HTTP_PROXY_PORT.as_u16(),
        INTERNAL_KAFKA_PORT,
        INTERNAL_ADMIN_API_PORT,
        RPC_PORT,
    ];
    for (host, port) in &redpanda.listeners {
        if host.is_empty() || host.contains(|c: char| c.is_whitespace() || c.is_control()) {
            return Err(format!(
                "{host:?} is not a valid host for a network listener"
            ));
        }
        if *port == 0 || ports.contains(port) {
            return Err(format!(
                "the network listener {host}:{port} needs another port, these are in use: {ports:?}"
            ));
        }
        ports.push(*port);
    }

    if let Some(sasl) = &redpanda.sasl {
        validate_sasl(sasl)?;
    }

    if let Some(Tls { cert, key }) = &redpanda.tls {
        if !cert.contains("-----BEGIN CERTIFICATE-----") {
            return Err("the TLS certificate is not a certificate in PEM format".into());
        }
        if !key.contains("PRIVATE KEY-----") {
            return Err("the TLS key is not a private key in PEM format".into());
        }
    }

    for (name, value) in &redpanda.cluster_properties {
        if name.contains(['\n', ':']) || value.contains('\n') {
            return Err(format!(
                "the cluster property {name:?} has to be a name and a value on a single line"
            ));
        }
    }
    Ok(())
}

fn validate_sasl(sasl: &Sasl) -> Result<(), String> {
    // RP_BOOTSTRAP_USER separates the parts with colons.
    if sasl.superuser.name.contains(':') || sasl.superuser.password.contains(':') {
        return Err("the first superuser cannot have a colon in its name or password".into());
    }
    let mut names = Vec::new();
    for user in std::iter::once(&sasl.superuser).chain(&sasl.users) {
        let name = &user.name;
        if name.is_empty() || user.password.is_empty() {
            return Err(format!("the user {name:?} needs a name and a password"));
        }
        if name.contains(char::is_control) || user.password.contains(char::is_control) {
            return Err(format!(
                "the user {name:?} has control characters in its name or password"
            ));
        }
        if names.contains(&name) {
            return Err(format!("there are two users with the name {name:?}"));
        }
        names.push(name);
    }
    Ok(())
}

/// `redpanda.yaml`, the configuration of the node.
fn node_config(redpanda: &Redpanda, advertised: SocketAddr) -> String {
    let sasl = redpanda.sasl.as_ref();
    let kafka_auth = if sasl.is_some() { "sasl" } else { "none" };
    let http_auth = |on: fn(&Sasl) -> bool| match sasl {
        Some(sasl) if on(sasl) => "http_basic",
        _ => "none",
    };

    let mut kafka_api = format!(
        "    - {{name: internal, address: 127.0.0.1, port: {INTERNAL_KAFKA_PORT}, authentication_method: {kafka_auth}}}\n"
    );
    let mut advertised_kafka_api =
        format!("    - {{name: internal, address: 127.0.0.1, port: {INTERNAL_KAFKA_PORT}}}\n");
    let mut kafka_api_tls = String::new();
    let mut add_listener = |name: &str, port: u16, host: &str, advertised_port: u16| {
        kafka_api += &format!(
            "    - {{name: {name}, address: 0.0.0.0, port: {port}, authentication_method: {kafka_auth}}}\n"
        );
        advertised_kafka_api += &format!(
            "    - {{name: {name}, address: {}, port: {advertised_port}}}\n",
            quoted(host)
        );
        kafka_api_tls += &tls_entry(name);
    };
    add_listener(
        "external",
        KAFKA_PORT.as_u16(),
        &advertised.ip().to_string(),
        advertised.port(),
    );
    for (host, port) in &redpanda.listeners {
        add_listener(&format!("network-{port}"), *port, host, *port);
    }

    let admin_port = ADMIN_API_PORT.as_u16();
    let mut yaml = format!(
        "redpanda:
  data_directory: /var/lib/redpanda/data
  seed_servers: []
  rpc_server: {{address: 0.0.0.0, port: {RPC_PORT}}}
  advertised_rpc_api: {{address: 127.0.0.1, port: {RPC_PORT}}}
  admin:
    - {{name: internal, address: 127.0.0.1, port: {INTERNAL_ADMIN_API_PORT}}}
    - {{name: external, address: 0.0.0.0, port: {admin_port}}}
  kafka_api:
{kafka_api}  advertised_kafka_api:
{advertised_kafka_api}"
    );
    if redpanda.tls.is_some() {
        let admin_api_tls = tls_entry("external");
        yaml += &format!("  admin_api_tls:\n{admin_api_tls}  kafka_api_tls:\n{kafka_api_tls}");
    }

    for (section, port, auth) in [
        (
            "schema_registry",
            SCHEMA_REGISTRY_PORT,
            http_auth(|sasl| sasl.schema_registry_auth),
        ),
        (
            "pandaproxy",
            HTTP_PROXY_PORT,
            http_auth(|sasl| sasl.http_proxy_auth),
        ),
    ] {
        let port = port.as_u16();
        yaml += &format!(
            "{section}:
  {section}_api:
    - {{name: external, address: 0.0.0.0, port: {port}, authentication_method: {auth}}}
"
        );
        if redpanda.tls.is_some() {
            yaml += &format!("  {section}_api_tls:\n{}", tls_entry("external"));
        }
        yaml += &format!(
            "{section}_client:\n  brokers: [{{address: 127.0.0.1, port: {INTERNAL_KAFKA_PORT}}}]\n"
        );
    }

    // Makes rpk work in the container without any flags.
    yaml += &format!(
        "rpk:
  admin_api: {{addresses: [\"127.0.0.1:{INTERNAL_ADMIN_API_PORT}\"]}}
  kafka_api:
    brokers: [\"127.0.0.1:{INTERNAL_KAFKA_PORT}\"]
"
    );
    if let Some(sasl) = sasl {
        yaml += &format!(
            "    sasl: {{user: {}, password: {}, mechanism: {}}}\n",
            quoted(&sasl.superuser.name),
            quoted(&sasl.superuser.password),
            sasl.mechanism.name()
        );
    }
    yaml
}

/// `.bootstrap.yaml`, the cluster properties for the first start.
fn bootstrap_config(redpanda: &Redpanda) -> String {
    let mut properties: BTreeMap<&str, String> = DEV_CONTAINER_PROPERTIES
        .into_iter()
        .map(|(name, value)| (name, value.to_owned()))
        .collect();
    let mut set = |name, value: &dyn Display| properties.insert(name, value.to_string());

    set("auto_create_topics_enabled", &redpanda.auto_create_topics);
    set("data_transforms_enabled", &redpanda.data_transforms);
    if let Some(sasl) = &redpanda.sasl {
        let superusers: Vec<_> = std::iter::once(&sasl.superuser)
            .chain(sasl.users.iter().filter(|u| u.superuser))
            .map(|u| quoted(&u.name))
            .collect();
        set("superusers", &format!("[{}]", superusers.join(", ")));
        set("kafka_enable_authorization", &sasl.authorization);
        set("admin_api_require_auth", &sasl.admin_api_auth);
    }
    for (name, value) in &redpanda.cluster_properties {
        set(name, value);
    }

    properties
        .iter()
        .map(|(name, value)| format!("{name}: {value}\n"))
        .collect()
}

fn tls_entry(listener: &str) -> String {
    format!(
        "    - {{name: {listener}, enabled: true, cert_file: {CONFIG_DIR}/cert.pem, key_file: {CONFIG_DIR}/key.pem}}\n"
    )
}

/// A YAML string.
fn quoted(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if c.is_control() => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
