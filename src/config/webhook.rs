use std::{
    fmt, fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use reqwest::Client;
use rustls::{
    RootCertStore,
    crypto::ring::sign::any_supported_type,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde::{Serialize, Serializer};

use super::{Validation, serialize_duration, yaml::Node};

const REDACTED: &str = "<secret>";

#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl Serialize for Secret {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(REDACTED)
    }
}

#[derive(Debug, Serialize)]
pub struct WebhookConfig {
    #[serde(flatten)]
    url: SecretSource,
    pub send_resolved: bool,
    pub max_alerts: usize,
    #[serde(serialize_with = "serialize_duration")]
    pub timeout: Duration,
    pub http_config: HttpConfig,
    #[serde(skip)]
    pub(crate) client: Client,
    #[serde(skip)]
    pub(crate) integration: String,
    #[serde(skip)]
    pub(crate) previous_integration: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct HttpConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization: Option<Authorization>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub basic_auth: Option<BasicAuth>,
    pub tls_config: TlsConfig,
}

#[derive(Debug, Serialize)]
pub struct Authorization {
    #[serde(rename = "type")]
    pub scheme: String,
    #[serde(flatten)]
    credentials: SecretSource,
}

#[derive(Debug, Serialize)]
pub struct BasicAuth {
    pub username: String,
    #[serde(flatten)]
    password: SecretSource,
}

#[derive(Default, Serialize)]
pub struct TlsConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    ca_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cert_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_file: Option<String>,
    pub insecure_skip_verify: bool,
    #[serde(skip)]
    pub ca_certificates: Vec<CertificateDer<'static>>,
    #[serde(skip)]
    pub(crate) identity: Option<reqwest::Identity>,
    #[serde(skip)]
    pub(super) identity_digest: [u8; 32],
}

impl TlsConfig {
    pub(crate) fn use_builtin_roots(&self) -> bool {
        self.ca_file.is_none()
    }
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConfig")
            .field("ca_file", &self.ca_file)
            .field("cert_file", &self.cert_file)
            .field("key_file", &self.key_file)
            .field("insecure_skip_verify", &self.insecure_skip_verify)
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WebhookValueError {
    #[error("cannot read webhook secret file: {0}")]
    Read(std::io::ErrorKind),
    #[error("expected an absolute HTTP or HTTPS URL")]
    InvalidUrl,
    #[error("invalid webhook authorization header")]
    InvalidHeader,
}

impl Authorization {
    pub(crate) fn header(
        &self,
        credentials: &str,
    ) -> Result<reqwest::header::HeaderValue, WebhookValueError> {
        use reqwest::header::{HeaderName, HeaderValue};
        HeaderName::from_bytes(self.scheme.as_bytes())
            .map_err(|_| WebhookValueError::InvalidHeader)?;
        if credentials.is_empty() && self.inline_credentials().is_none() {
            return Err(WebhookValueError::InvalidHeader);
        }
        let mut header = HeaderValue::from_str(&format!("{} {credentials}", self.scheme))
            .map_err(|_| WebhookValueError::InvalidHeader)?;
        header.set_sensitive(true);
        Ok(header)
    }

    pub(crate) fn inline_credentials(&self) -> Option<&str> {
        match &self.credentials.value {
            SecretValue::Inline(value) => Some(value.expose()),
            SecretValue::File { .. } => None,
        }
    }
}

impl WebhookConfig {
    // Identify a file by its configured path so it can rotate independently of
    // the other webhooks. Never put plaintext URLs or paths in history keys.
    pub(crate) fn inline_url(&self) -> Option<&str> {
        match &self.url.value {
            SecretValue::Inline(secret) => Some(secret.expose()),
            SecretValue::File { .. } => None,
        }
    }

    /// Returns the current URL, rereading its file when configured.
    pub fn read_url(&self) -> Result<Secret, WebhookValueError> {
        let url = self.url.read()?;
        validate_url(url.expose())?;
        Ok(url)
    }

    /// Returns the current authorization credentials, if configured.
    pub fn read_credentials(&self) -> Result<Option<Secret>, WebhookValueError> {
        self.http_config
            .authorization
            .as_ref()
            .map(|auth| auth.credentials.read())
            .transpose()
    }

    /// Returns the current basic authentication password, if configured.
    pub fn read_password(&self) -> Result<Option<Secret>, WebhookValueError> {
        self.http_config
            .basic_auth
            .as_ref()
            .map(|auth| auth.password.read())
            .transpose()
    }
}

#[derive(Debug)]
struct SecretSource {
    key: &'static str,
    file_key: &'static str,
    value: SecretValue,
}

#[derive(Debug)]
enum SecretValue {
    Inline(Secret),
    File {
        configured: String,
        resolved: PathBuf,
    },
}

type Counts = std::collections::BTreeMap<[u8; 32], usize>;

#[derive(Default)]
pub(super) struct IntegrationIds {
    normalized: Counts,
    original: Counts,
}

impl IntegrationIds {
    fn next(counts: &mut Counts, digest: [u8; 32]) -> String {
        let ordinal = counts.entry(digest).or_default();
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        let id = format!("webhook/{hex}/{ordinal}");
        *ordinal += 1;
        id
    }

    fn assign(&mut self, source: &SecretSource) -> (String, Option<String>) {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        let mut previous = None;
        match &source.value {
            SecretValue::Inline(url) => {
                hash.update(b"url:");
                hash.update(url.expose());
            }
            SecretValue::File { resolved, .. } => {
                hash.update(b"file:");
                // Older team configurations hashed the exact joined path. Keep
                // that identity readable when upgrading with unchanged files.
                let raw = resolved.as_os_str().as_encoded_bytes();
                let path = std::path::absolute(resolved).unwrap_or_else(|_| resolved.clone());
                let normalized: PathBuf = path.components().collect();
                let bytes = normalized.as_os_str().as_encoded_bytes();
                if raw != bytes {
                    previous = Some(Self::next(
                        &mut self.original,
                        hash.clone().chain_update(raw).finalize().into(),
                    ));
                }
                hash.update(bytes);
            }
        }
        (
            Self::next(&mut self.normalized, hash.finalize().into()),
            previous,
        )
    }
}

impl SecretSource {
    fn read(&self) -> Result<Secret, WebhookValueError> {
        match &self.value {
            SecretValue::Inline(secret) => Ok(secret.clone()),
            SecretValue::File { resolved, .. } => fs::read_to_string(resolved)
                .map(|content| Secret::new(content.trim()))
                .map_err(|error| WebhookValueError::Read(error.kind())),
        }
    }
}

impl Serialize for SecretSource {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(1))?;
        match &self.value {
            SecretValue::Inline(secret) => map.serialize_entry(self.key, secret)?,
            SecretValue::File { configured, .. } => {
                map.serialize_entry(self.file_key, configured)?
            }
        }
        map.end()
    }
}

fn secret_source(
    node: &Node<'_>,
    key: &'static str,
    file_key: &'static str,
    base: &Path,
    validation: &mut Validation,
) -> Option<SecretSource> {
    let value = match (node.text(key), node.text(file_key)) {
        (Some(text), None) => SecretValue::Inline(Secret::new(text)),
        (None, Some(path)) => SecretValue::File {
            configured: path.to_owned(),
            resolved: base.join(path),
        },
        _ => {
            validation.problem(
                node.field(key),
                format!("specify exactly one of {key} and {file_key}"),
            );
            return None;
        }
    };
    Some(SecretSource {
        key,
        file_key,
        value,
    })
}

fn validate_url(text: &str) -> Result<(), WebhookValueError> {
    super::parse_http_url(text)
        .map(drop)
        .ok_or(WebhookValueError::InvalidUrl)
}

pub(super) fn compile(
    node: &Node<'_>,
    base: &Path,
    validation: &mut Validation,
    ids: &mut IntegrationIds,
) -> Option<WebhookConfig> {
    let url = secret_source(node, "url", "url_file", base, validation);
    if let Some(text) = node.text("url")
        && let Err(error) = validate_url(text)
    {
        validation.problem(node.field("url"), error.to_string());
    }
    let send_resolved = node.boolean("send_resolved", true);
    let max_alerts = node
        .get("max_alerts")
        .and_then(|field| field.unsigned())
        .map_or(0, |limit| match usize::try_from(limit) {
            Ok(limit) => limit,
            Err(_) => {
                validation.problem(
                    node.field("max_alerts"),
                    "value exceeds supported alert limit",
                );
                0
            }
        });
    let timeout = validation.duration(node, "timeout", Duration::from_secs(10), false);
    let http_config = node
        .get("http_config")
        .map_or_else(HttpConfig::default, |node| {
            compile_http(&node, base, validation)
        });
    let tls = &http_config.tls_config;
    let client = crate::webhook::build_client(
        timeout,
        (!tls.use_builtin_roots()).then_some(tls.ca_certificates.as_slice()),
        tls.identity.as_ref(),
        tls.insecure_skip_verify,
    )
    .map_err(|e| {
        validation.problem(
            &node.path,
            format!("cannot construct HTTP client: {}", e.without_url()),
        )
    })
    .ok()?;
    let url = url?;
    let (integration, previous_integration) = ids.assign(&url);
    Some(WebhookConfig {
        client,
        integration,
        previous_integration,
        url,
        send_resolved,
        max_alerts,
        timeout,
        http_config,
    })
}

fn compile_http(node: &Node<'_>, base: &Path, validation: &mut Validation) -> HttpConfig {
    let auth = node.get("authorization");
    let basic = node.get("basic_auth");
    if auth.is_some() && basic.is_some() {
        validation.problem(
            &node.path,
            "authorization and basic_auth are mutually exclusive",
        );
    }
    let authorization = auth.and_then(|node| {
        let credentials =
            secret_source(&node, "credentials", "credentials_file", base, validation)?;
        let auth = Authorization {
            scheme: node.text("type").unwrap_or("Bearer").to_owned(),
            credentials,
        };
        if auth
            .header(auth.inline_credentials().unwrap_or("placeholder"))
            .is_err()
        {
            validation.problem(&node.path, "invalid webhook authorization header");
        }
        Some(auth)
    });
    let basic_auth = basic.and_then(|node| {
        let password = secret_source(&node, "password", "password_file", base, validation);
        let username = node.text("username").unwrap_or_default().to_owned();
        Some(BasicAuth {
            username,
            password: password?,
        })
    });
    let tls_config = node
        .get("tls_config")
        .map_or_else(TlsConfig::default, |node| {
            compile_tls(&node, base, validation)
        });
    HttpConfig {
        authorization,
        basic_auth,
        tls_config,
    }
}

fn compile_tls(node: &Node<'_>, base: &Path, validation: &mut Validation) -> TlsConfig {
    let ca_file = node.text("ca_file");
    let cert_file = node.text("cert_file");
    let key_file = node.text("key_file");
    if cert_file.is_some() != key_file.is_some() {
        let missing = if cert_file.is_none() {
            "cert_file"
        } else {
            "key_file"
        };
        validation.problem(
            node.field(missing),
            "cert_file and key_file must be configured together",
        );
    }
    let ca_certificates =
        load_tls_file(node, "ca_file", base, certificates, validation).unwrap_or_default();
    let cert = load_tls_file(
        node,
        "cert_file",
        base,
        |pem| Some((certificates(pem)?, pem.to_vec())),
        validation,
    );
    let key = load_tls_file(
        node,
        "key_file",
        base,
        |pem| Some((private_key(pem)?, pem.to_vec())),
        validation,
    );
    let mut identity_digest = [0; 32];
    let identity = cert
        .zip(key)
        .and_then(|((chain, mut cert_pem), (key, key_pem))| {
            // Keep the original PEM for reqwest. The parser above also accepts a
            // combined certificate and private key file in either order.
            if rustls::sign::CertifiedKey::new(chain, key)
                .keys_match()
                .is_err()
            {
                validation.problem(
                    node.field("key_file"),
                    "client certificate and key do not match",
                );
                return None;
            }
            if cert_pem != key_pem {
                cert_pem.push(b'\n');
                cert_pem.extend(key_pem);
            }
            use sha2::{Digest, Sha256};
            identity_digest = Sha256::digest(&cert_pem).into();
            reqwest::Identity::from_pem(&cert_pem)
                .map_err(|_| {
                    validation.problem(node.field("cert_file"), "invalid client identity");
                })
                .ok()
        });
    TlsConfig {
        ca_file: ca_file.map(str::to_owned),
        cert_file: cert_file.map(str::to_owned),
        key_file: key_file.map(str::to_owned),
        ca_certificates,
        identity,
        identity_digest,
        insecure_skip_verify: node.boolean("insecure_skip_verify", false),
    }
}

fn load_tls_file<T>(
    node: &Node<'_>,
    field: &str,
    base: &Path,
    parse: impl FnOnce(&[u8]) -> Option<T>,
    validation: &mut Validation,
) -> Option<T> {
    let file = match fs::read(base.join(node.text(field)?)) {
        Ok(file) => file,
        Err(error) => {
            validation.problem(
                node.field(field),
                format!("cannot read TLS file: {}", error.kind()),
            );
            return None;
        }
    };
    let result = parse(&file);
    if result.is_none() {
        validation.problem(node.field(field), "cannot parse TLS file");
    }
    result
}

fn certificates(bytes: &[u8]) -> Option<Vec<CertificateDer<'static>>> {
    let mut certificates = Vec::new();
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(bytes) {
        let cert = cert.ok()?;
        roots.add(cert.clone()).ok()?;
        certificates.push(cert);
    }
    (!certificates.is_empty()).then_some(certificates)
}

fn private_key(bytes: &[u8]) -> Option<Arc<dyn rustls::sign::SigningKey>> {
    let mut first_key = None;
    for key in PrivateKeyDer::pem_slice_iter(bytes) {
        let key = key.ok()?;
        if first_key.is_some() {
            return None;
        }
        first_key = Some(any_supported_type(&key).ok()?);
    }
    first_key
}
