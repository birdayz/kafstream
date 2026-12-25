use std::{
    borrow::Cow,
    fmt::Display,
    future::Future,
    hash::{BuildHasher, RandomState},
    net::SocketAddr,
};

#[cfg(feature = "blocking")]
use testcontainers::Container;
use testcontainers::{
    core::{ContainerPort, ContainerState, ExecCommand, ImageSelection, WaitFor},
    ContainerAsync, CopyTargetOptions, CopyToContainer, Image, TestcontainersError,
};

mod config;
#[cfg(test)]
mod tests;

const NAME: &str = "redpandadata/redpanda";
const TAG: &str = "v26.3.2";
const DIGEST: &str = "sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd";

const ENTRYPOINT: &str = "/testcontainers-entrypoint.sh";

/// Delivers the configuration to the entrypoint. The arguments are pairs of a file name and its content. The
/// entrypoint waits for the directory, so it gets its name when it is complete.
const DELIVER_CONFIG: &str = r#"
umask 077
dir=$(mktemp -d /etc/redpanda/testcontainers.XXXXXX) || exit
while [ $# -gt 0 ]; do
    printf '%s' "$2" >"$dir/$1" || exit
    shift 2
done
mv "$dir" /etc/redpanda/testcontainers.new
"#;

/// Port of the Kafka API in the container.
/// [`RedpandaAsyncExt::bootstrap_servers`] returns the address for clients outside of it.
pub const KAFKA_PORT: ContainerPort = ContainerPort::Tcp(9092);
/// Port of the [Admin API] in the container.
/// [`RedpandaAsyncExt::admin_api_url`] returns the URL for clients outside of it.
///
/// [Admin API]: https://docs.redpanda.com/api/doc/admin/
pub const ADMIN_API_PORT: ContainerPort = ContainerPort::Tcp(9644);
/// Port of the [Schema Registry] in the container.
/// [`RedpandaAsyncExt::schema_registry_url`] returns the URL for clients outside of it.
///
/// [Schema Registry]: https://docs.redpanda.com/current/manage/schema-reg/schema-reg-overview/
pub const SCHEMA_REGISTRY_PORT: ContainerPort = ContainerPort::Tcp(8081);
/// Port of the [HTTP Proxy] in the container.
/// [`RedpandaAsyncExt::http_proxy_url`] returns the URL for clients outside of it.
///
/// [HTTP Proxy]: https://docs.redpanda.com/current/develop/http-proxy/
pub const HTTP_PROXY_PORT: ContainerPort = ContainerPort::Tcp(8082);

/// Module to work with [`Redpanda`] inside of tests.
///
/// Starts a broker with the Kafka API, the Admin API, the Schema Registry and the HTTP Proxy, based on the official
/// [`Redpanda docker image`]. When `start()` returns, the broker answers Kafka requests, and all users exist.
///
/// [`RedpandaAsyncExt`] and [`RedpandaSyncExt`] add methods for the addresses to the started container. Docker chooses
/// the ports on the host, so any number of containers can run at the same time.
///
/// # Example
/// ```
/// use testcontainers_modules::{
///     redpanda::{Redpanda, RedpandaSyncExt},
///     testcontainers::runners::SyncRunner,
/// };
///
/// let redpanda = Redpanda::default().start().unwrap();
///
/// let bootstrap_servers = redpanda.bootstrap_servers().unwrap();
/// let schema_registry = redpanda.schema_registry_url().unwrap();
/// // Use your Kafka client with {bootstrap_servers}, for example 127.0.0.1:55001
/// ```
///
/// # Users and permissions
/// ```
/// use testcontainers_modules::redpanda::{Redpanda, Sasl};
///
/// let redpanda = Redpanda::default().with_sasl(
///     Sasl::new("admin", "admin-secret") // a superuser
///         .with_user("app", "app-secret") // can do what ACLs allow
///         .with_schema_registry_auth(),
/// );
/// ```
///
/// # Access from other containers
///
/// The address of [`bootstrap_servers`](RedpandaAsyncExt::bootstrap_servers) is for clients on the host. Containers
/// need a listener with a host name that they can resolve:
/// ```
/// use testcontainers_modules::{redpanda::Redpanda, testcontainers::ImageExt};
///
/// let redpanda = Redpanda::default()
///     .with_network_listener("redpanda", 29092)
///     .with_network(("my-network", ["redpanda"])); // the network and the aliases in it
/// // Containers in my-network use redpanda:29092, and http://redpanda:8081 for the schema registry
/// ```
///
/// # rpk
///
/// [`rpk`] works in the container without flags, also with SASL and TLS. It is the superuser then.
/// ```
/// use testcontainers_modules::{
///     redpanda::Redpanda,
///     testcontainers::{
///         core::{CmdWaitFor, ExecCommand},
///         runners::SyncRunner,
///     },
/// };
///
/// let redpanda = Redpanda::default().start().unwrap();
/// redpanda
///     .exec(
///         ExecCommand::new(["rpk", "topic", "create", "orders", "--partitions", "3"])
///             .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
///     )
///     .unwrap();
/// ```
///
/// # Settings
///
/// Redpanda runs with one core, 1 GB of memory and `--mode=dev-container`, which makes it fast, but not safe against
/// crashes of the machine. [`ImageExt::with_cmd`](testcontainers::ImageExt::with_cmd) replaces these arguments:
/// ```
/// use testcontainers_modules::{redpanda::Redpanda, testcontainers::ImageExt};
///
/// let redpanda = Redpanda::default().with_cmd([
///     "redpanda",
///     "start",
///     "--mode=dev-container",
///     "--smp=2",
///     "--memory=2G",
/// ]);
/// ```
///
/// A stopped container can be started again with `start()`. Its data stays, but its ports on the host can change, so
/// ask for the addresses again. A container for reuse has to be running: `testcontainers` starts a stopped one without
/// telling the module, and then it waits for its configuration.
///
/// [`Redpanda`]: https://www.redpanda.com/
/// [`Redpanda docker image`]: https://hub.docker.com/r/redpandadata/redpanda
/// [`rpk`]: https://docs.redpanda.com/current/get-started/rpk/
#[derive(Debug, Clone)]
pub struct Redpanda {
    sasl: Option<Sasl>,
    tls: Option<Tls>,
    listeners: Vec<(String, u16)>,
    auto_create_topics: bool,
    data_transforms: bool,
    cluster_properties: Vec<(String, String)>,
    entrypoint: CopyToContainer,
}

impl Default for Redpanda {
    fn default() -> Self {
        Self {
            sasl: None,
            tls: None,
            listeners: Vec::new(),
            auto_create_topics: false,
            data_transforms: false,
            cluster_properties: Vec::new(),
            entrypoint: CopyToContainer::new(
                include_bytes!("entrypoint.sh").to_vec(),
                CopyTargetOptions::new(ENTRYPOINT).with_mode(0o755),
            ),
        }
    }
}

impl Redpanda {
    /// Requires clients of the Kafka API to authenticate with SASL/SCRAM, on all listeners.
    /// See [`Sasl`] for the users and their permissions.
    pub fn with_sasl(mut self, sasl: Sasl) -> Self {
        self.sasl = Some(sasl);
        self
    }

    /// Requires TLS for the Kafka API on all listeners, the Admin API, the Schema Registry and the HTTP Proxy.
    ///
    /// Takes the certificate, or a chain that starts with it, and its private key in PEM format. The certificate has to
    /// be valid for the address that the helpers return, which is the IP address `127.0.0.1` with a local Docker, and
    /// for the hosts of the [network listeners](Self::with_network_listener).
    pub fn with_tls(
        mut self,
        certificate_pem: impl Into<String>,
        key_pem: impl Into<String>,
    ) -> Self {
        self.tls = Some(Tls {
            cert: certificate_pem.into(),
            key: key_pem.into(),
        });
        self
    }

    /// Adds a Kafka listener for clients in other containers, which use `host:port` as their bootstrap server.
    ///
    /// `host` has to be an alias or the name of the container in a network, which
    /// [`ImageExt::with_network`](testcontainers::ImageExt::with_network) and
    /// [`ImageExt::with_container_name`](testcontainers::ImageExt::with_container_name) set. Otherwise the start fails.
    /// Can be called several times, each with another port.
    pub fn with_network_listener(mut self, host: impl Into<String>, port: u16) -> Self {
        self.listeners.push((host.into(), port));
        self
    }

    /// Creates topics when clients use them for the first time.
    pub fn with_auto_create_topics(mut self) -> Self {
        self.auto_create_topics = true;
        self
    }

    /// Enables [data transforms], which run WebAssembly in the broker.
    ///
    /// [data transforms]: https://docs.redpanda.com/current/develop/data-transforms/how-transforms-work/
    pub fn with_data_transforms(mut self) -> Self {
        self.data_transforms = true;
        self
    }

    /// Sets a [cluster property] before the first start, so also those work that otherwise need a restart. Wins over
    /// what this module sets.
    ///
    /// The value is written to `.bootstrap.yaml` as it is, so it can be any YAML on a single line. Redpanda ignores
    /// properties that it does not know, with a warning in its log.
    ///
    /// ```
    /// use testcontainers_modules::redpanda::Redpanda;
    ///
    /// let redpanda = Redpanda::default()
    ///     .with_cluster_property("default_topic_partitions", 3)
    ///     .with_cluster_property("log_compression_type", "zstd")
    ///     .with_cluster_property("sasl_mechanisms", "[SCRAM, PLAIN]");
    /// ```
    ///
    /// [cluster property]: https://docs.redpanda.com/current/reference/properties/cluster-properties/
    pub fn with_cluster_property(mut self, name: impl Into<String>, value: impl Display) -> Self {
        self.cluster_properties
            .push((name.into(), value.to_string()));
        self
    }

    fn url(&self, endpoint: SocketAddr) -> String {
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        format!("{scheme}://{endpoint}")
    }
}

/// Users for [`Redpanda::with_sasl`], and what they are needed for.
///
/// There is always a superuser, because nobody could give permissions to the other users without one.
#[derive(Debug, Clone)]
pub struct Sasl {
    superuser: User,
    users: Vec<User>,
    mechanism: ScramMechanism,
    authorization: bool,
    admin_api_auth: bool,
    schema_registry_auth: bool,
    http_proxy_auth: bool,
}

impl Sasl {
    /// Creates the configuration with a superuser, who may do everything.
    /// Its name and password cannot contain a colon.
    pub fn new(superuser: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            superuser: User {
                name: superuser.into(),
                password: password.into(),
                superuser: true,
            },
            users: Vec::new(),
            mechanism: ScramMechanism::Sha256,
            authorization: true,
            admin_api_auth: false,
            schema_registry_auth: false,
            http_proxy_auth: false,
        }
    }

    /// Adds a user, who may do nothing until a superuser creates ACLs for it, unless there is
    /// [no authorization](Self::without_authorization).
    pub fn with_user(mut self, name: impl Into<String>, password: impl Into<String>) -> Self {
        self.users.push(User {
            name: name.into(),
            password: password.into(),
            superuser: false,
        });
        self
    }

    /// Adds another superuser.
    pub fn with_superuser(mut self, name: impl Into<String>, password: impl Into<String>) -> Self {
        self.users.push(User {
            name: name.into(),
            password: password.into(),
            superuser: true,
        });
        self
    }

    /// Sets the mechanism for all users. The default is SCRAM-SHA-256.
    pub fn with_mechanism(mut self, mechanism: ScramMechanism) -> Self {
        self.mechanism = mechanism;
        self
    }

    /// Lets all users do everything in the Kafka API, without ACLs.
    pub fn without_authorization(mut self) -> Self {
        self.authorization = false;
        self
    }

    /// Requires HTTP basic authentication with one of the users for the Admin API.
    pub fn with_admin_api_auth(mut self) -> Self {
        self.admin_api_auth = true;
        self
    }

    /// Requires HTTP basic authentication with one of the users for the Schema Registry.
    pub fn with_schema_registry_auth(mut self) -> Self {
        self.schema_registry_auth = true;
        self
    }

    /// Requires HTTP basic authentication with one of the users for the HTTP Proxy.
    pub fn with_http_proxy_auth(mut self) -> Self {
        self.http_proxy_auth = true;
        self
    }
}

/// The SASL mechanism of the users.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScramMechanism {
    /// SCRAM-SHA-256
    Sha256,
    /// SCRAM-SHA-512
    Sha512,
}

impl ScramMechanism {
    fn name(self) -> &'static str {
        match self {
            Self::Sha256 => "SCRAM-SHA-256",
            Self::Sha512 => "SCRAM-SHA-512",
        }
    }
}

#[derive(Debug, Clone)]
struct User {
    name: String,
    password: String,
    superuser: bool,
}

#[derive(Debug, Clone)]
struct Tls {
    cert: String,
    key: String,
}

impl Image for Redpanda {
    fn name(&self) -> &str {
        NAME
    }

    fn image_selection(&self) -> ImageSelection {
        ImageSelection::TagAndDigest {
            tag: TAG.into(),
            digest: DIGEST.into(),
        }
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        // The entrypoint waits for the configuration, which `exec_after_start_async` delivers. So that waits.
        vec![]
    }

    fn entrypoint(&self) -> Option<&str> {
        Some(ENTRYPOINT)
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "redpanda",
            "start",
            "--mode=dev-container",
            "--smp=1",
            "--memory=1G",
        ]
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        // Redpanda creates this user before it accepts connections.
        self.sasl.as_ref().map(|sasl| {
            let User { name, password, .. } = &sasl.superuser;
            let mechanism = sasl.mechanism.name();
            (
                "RP_BOOTSTRAP_USER",
                format!("{name}:{password}:{mechanism}"),
            )
        })
    }

    fn copy_to_sources(&self) -> impl IntoIterator<Item = &CopyToContainer> {
        [&self.entrypoint]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &[
            KAFKA_PORT,
            ADMIN_API_PORT,
            SCHEMA_REGISTRY_PORT,
            HTTP_PROXY_PORT,
        ]
    }

    async fn exec_after_start_async(
        &self,
        cs: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersError> {
        let advertised = cs
            .endpoint(KAFKA_PORT)
            .await
            .map_err(TestcontainersError::other)?;
        // The log still has the message of the previous start if a stopped container starts again.
        let start_id = RandomState::new().hash_one(());
        let ready_message = format!("testcontainers: Redpanda is ready ({start_id:016x})");

        let mut cmd: Vec<String> = vec![
            "bash".into(),
            "-c".into(),
            DELIVER_CONFIG.into(),
            "bash".into(),
        ];
        for (name, content) in config::files(self, advertised, &ready_message)? {
            cmd.extend([name.into(), content]);
        }
        // With both streams, the error has the whole log if Redpanda does not start.
        let ready = WaitFor::message_on_either_std(ready_message);
        Ok(vec![
            ExecCommand::new(cmd).with_container_ready_conditions(vec![ready])
        ])
    }
}

/// The addresses of a [`Redpanda`] container that was started with
/// [`AsyncRunner`](testcontainers::runners::AsyncRunner).
///
/// # Example
/// ```
/// use testcontainers_modules::{
///     redpanda::{Redpanda, RedpandaAsyncExt},
///     testcontainers::{runners::AsyncRunner, TestcontainersError},
/// };
///
/// # async fn example() -> Result<(), TestcontainersError> {
/// let redpanda = Redpanda::default().start().await?;
/// let bootstrap_servers = redpanda.bootstrap_servers().await?;
/// # Ok(())
/// # }
/// ```
pub trait RedpandaAsyncExt {
    /// The address of the Kafka API as `ip:port`, which is also the address that the broker advertises.
    fn bootstrap_servers(&self)
        -> impl Future<Output = Result<String, TestcontainersError>> + Send;
    /// The URL of the Schema Registry, without a slash at the end.
    fn schema_registry_url(
        &self,
    ) -> impl Future<Output = Result<String, TestcontainersError>> + Send;
    /// The URL of the Admin API, without a slash at the end.
    fn admin_api_url(&self) -> impl Future<Output = Result<String, TestcontainersError>> + Send;
    /// The URL of the HTTP Proxy, without a slash at the end.
    fn http_proxy_url(&self) -> impl Future<Output = Result<String, TestcontainersError>> + Send;
}

impl RedpandaAsyncExt for ContainerAsync<Redpanda> {
    async fn bootstrap_servers(&self) -> Result<String, TestcontainersError> {
        Ok(endpoint(self, KAFKA_PORT).await?.to_string())
    }

    async fn schema_registry_url(&self) -> Result<String, TestcontainersError> {
        Ok(self
            .image()
            .url(endpoint(self, SCHEMA_REGISTRY_PORT).await?))
    }

    async fn admin_api_url(&self) -> Result<String, TestcontainersError> {
        Ok(self.image().url(endpoint(self, ADMIN_API_PORT).await?))
    }

    async fn http_proxy_url(&self) -> Result<String, TestcontainersError> {
        Ok(self.image().url(endpoint(self, HTTP_PROXY_PORT).await?))
    }
}

async fn endpoint(
    container: &ContainerAsync<Redpanda>,
    port: ContainerPort,
) -> Result<SocketAddr, TestcontainersError> {
    container
        .get_endpoint(port)
        .await
        .map_err(TestcontainersError::other)
}

/// The addresses of a [`Redpanda`] container that was started with
/// [`SyncRunner`](testcontainers::runners::SyncRunner).
#[cfg(feature = "blocking")]
#[cfg_attr(docsrs, doc(cfg(feature = "blocking")))]
pub trait RedpandaSyncExt {
    /// The address of the Kafka API as `ip:port`, which is also the address that the broker advertises.
    fn bootstrap_servers(&self) -> Result<String, TestcontainersError>;
    /// The URL of the Schema Registry, without a slash at the end.
    fn schema_registry_url(&self) -> Result<String, TestcontainersError>;
    /// The URL of the Admin API, without a slash at the end.
    fn admin_api_url(&self) -> Result<String, TestcontainersError>;
    /// The URL of the HTTP Proxy, without a slash at the end.
    fn http_proxy_url(&self) -> Result<String, TestcontainersError>;
}

#[cfg(feature = "blocking")]
impl RedpandaSyncExt for Container<Redpanda> {
    fn bootstrap_servers(&self) -> Result<String, TestcontainersError> {
        Ok(endpoint_sync(self, KAFKA_PORT)?.to_string())
    }

    fn schema_registry_url(&self) -> Result<String, TestcontainersError> {
        Ok(self.image().url(endpoint_sync(self, SCHEMA_REGISTRY_PORT)?))
    }

    fn admin_api_url(&self) -> Result<String, TestcontainersError> {
        Ok(self.image().url(endpoint_sync(self, ADMIN_API_PORT)?))
    }

    fn http_proxy_url(&self) -> Result<String, TestcontainersError> {
        Ok(self.image().url(endpoint_sync(self, HTTP_PROXY_PORT)?))
    }
}

#[cfg(feature = "blocking")]
fn endpoint_sync(
    container: &Container<Redpanda>,
    port: ContainerPort,
) -> Result<SocketAddr, TestcontainersError> {
    container
        .get_endpoint(port)
        .map_err(TestcontainersError::other)
}
