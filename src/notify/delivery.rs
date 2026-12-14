use std::sync::Arc;

use base64::{Engine, prelude::BASE64_STANDARD};
use reqwest::{
    Certificate, Client, RequestBuilder, StatusCode,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
    redirect, retry,
};
use sha2::{Digest, Sha256};

use crate::{
    config::{Secret, WebhookConfig, WebhookValueError},
    metrics,
};

use super::message::WebhookMessage;

pub(super) fn client(webhook: &WebhookConfig) -> Result<Client, reqwest::Error> {
    let tls = &webhook.http_config.tls_config;
    // reqwest discovers proxies from the environment by default.
    let mut builder = Client::builder()
        .use_rustls_tls()
        // A configured CA bundle is the complete trust store for this endpoint.
        .tls_built_in_root_certs(tls.use_builtin_roots())
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .timeout(webhook.timeout)
        .user_agent(concat!("alertmanager-rs/", env!("CARGO_PKG_VERSION")))
        .danger_accept_invalid_certs(tls.insecure_skip_verify);
    for certificate in &tls.ca_certificates {
        builder = builder.add_root_certificate(Certificate::from_der(certificate.as_ref())?);
    }
    if let Some(identity) = &tls.identity {
        builder = builder.identity(identity.clone());
    }
    builder.build()
}

pub(super) struct AttemptFailure {
    pub retry: bool,
    pub status: Option<StatusCode>,
    pub reason: String,
}

impl AttemptFailure {
    fn local(retry: bool, reason: impl Into<String>) -> Self {
        Self {
            retry,
            status: None,
            reason: reason.into(),
        }
    }
}

impl From<WebhookValueError> for AttemptFailure {
    fn from(error: WebhookValueError) -> Self {
        Self::local(true, error.to_string())
    }
}

pub(super) fn destination(url: &str) -> [u8; 32] {
    Sha256::digest(url.as_bytes()).into()
}

pub(super) struct Webhook {
    pub integration: String,
    pub config: Arc<WebhookConfig>,
    client: Client,
}

impl Webhook {
    pub fn new(config: &Arc<WebhookConfig>, integration: String) -> Result<Self, String> {
        let client = client(config).map_err(|err| err.without_url().to_string())?;
        Ok(Self {
            integration,
            config: config.clone(),
            client,
        })
    }

    pub async fn url(&self) -> Result<Secret, AttemptFailure> {
        if let Some(url) = self.config.inline_url() {
            return Ok(Secret::new(url));
        }
        let config = self.config.clone();
        tokio::task::spawn_blocking(move || config.read_url())
            .await
            .map_err(|_| AttemptFailure::local(false, "cannot read webhook destination"))?
            .map_err(Into::into)
    }

    pub async fn send(
        &self,
        url: Secret,
        message: &WebhookMessage<'_>,
        delivery: Option<&metrics::Delivery>,
    ) -> Result<(), AttemptFailure> {
        let config = self.config.clone();
        let client = self.client.clone();
        let request = tokio::task::spawn_blocking(move || prepare(&client, &config, url.expose()))
            .await
            .map_err(|_| AttemptFailure::local(false, "webhook request preparation failed"))??;
        attempt(&self.client, request, message, delivery).await
    }
}

fn prepare(
    client: &Client,
    webhook: &WebhookConfig,
    url: &str,
) -> Result<RequestBuilder, AttemptFailure> {
    let request = client.post(url);
    let value = if let Some(auth) = &webhook.http_config.authorization
        && let Some(credentials) = webhook.read_credentials()?
    {
        auth.header(credentials.expose())?
    } else if let Some(auth) = &webhook.http_config.basic_auth
        && let Some(password) = webhook.read_password()?
    {
        let credentials =
            BASE64_STANDARD.encode(format!("{}:{}", auth.username, password.expose()));
        let mut value = HeaderValue::from_str(&format!("Basic {credentials}"))
            .expect("base64 is valid header text");
        value.set_sensitive(true);
        value
    } else {
        return Ok(request);
    };
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, value);
    // Explicit credentials replace any header reqwest created from URL userinfo.
    Ok(request.headers(headers))
}

async fn attempt(
    client: &Client,
    request: RequestBuilder,
    message: &WebhookMessage<'_>,
    delivery: Option<&metrics::Delivery>,
) -> Result<(), AttemptFailure> {
    let request = request
        .json(message)
        .build()
        .map_err(|error| AttemptFailure::local(false, error.without_url().to_string()))?;
    let timer = delivery.map(metrics::Delivery::time_http_attempt);
    let response = client.execute(request).await;
    drop(timer);
    let response = response.map_err(|error| {
        let error = error.without_url();
        let reason = if error.is_timeout() {
            "webhook request timed out"
        } else if error.is_connect() {
            "webhook connection failed"
        } else {
            "webhook transport failed"
        };
        AttemptFailure::local(true, reason)
    })?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        // The remote body can echo the destination and credentials.
        Err(AttemptFailure {
            retry: status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error(),
            status: Some(status),
            reason: format!("HTTP {status}"),
        })
    }
}
