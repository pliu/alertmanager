use std::env;
use std::time::Duration;

use alertmanager::api::model::{AlertRequest, SilenceRequest, SilenceResult};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder, Response, Url};
use serde::de::DeserializeOwned;

use super::{Error, Result};

pub(super) struct Api {
    base: Url,
    read_client: Client,
    write_client: Client,
}

impl Api {
    pub fn new(url: Option<String>, timeout: Duration) -> Result<Self> {
        let address = match (url, env::var("ALERTMANAGER_URL")) {
            (Some(url), _) | (None, Ok(url)) => url,
            (None, Err(env::VarError::NotPresent)) => "http://localhost:9093".into(),
            (None, Err(env::VarError::NotUnicode(_))) => {
                return Err(Error::Usage("ALERTMANAGER_URL is not valid Unicode".into()));
            }
        };
        let mut base = Url::parse(&address)
            .ok()
            .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
            .ok_or_else(|| {
                Error::Usage("expected an HTTP or HTTPS server URL with a host".into())
            })?;
        base.set_query(None);
        base.set_fragment(None);
        base.path_segments_mut()
            .expect("HTTP URL has path segments")
            .pop_if_empty()
            .extend(["api", "v2"]);

        let read_client = Client::builder().timeout(timeout).build()?;
        // Redirects can rewrite a write to a GET and discard its body.
        let write_client = Client::builder()
            .timeout(timeout)
            .redirect(Policy::none())
            .build()?;
        Ok(Self {
            base,
            read_client,
            write_client,
        })
    }

    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, &str)],
    ) -> Result<T> {
        let request = self.read_client.get(self.url(path)).query(query);
        json(send(request).await?).await
    }

    pub async fn post_alerts(&self, body: &[AlertRequest<String>]) -> Result {
        let request = self.write_client.post(self.url(&["alerts"])).json(&body);
        send(request).await?;
        Ok(())
    }

    pub async fn post_silence(&self, body: SilenceRequest<String>) -> Result<SilenceResult> {
        let request = self.write_client.post(self.url(&["silences"])).json(&body);
        let response = json(send(request).await?).await?;
        serde_json::from_value(response)
            .map_err(|_| Error::Failed("missing or invalid silenceID in server response".into()))
    }

    pub async fn expire(&self, id: &str) -> Result {
        let request = self.write_client.delete(self.url(&["silence", id]));
        send(request).await?;
        Ok(())
    }

    fn url(&self, path: &[&str]) -> Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("HTTP URL has path segments")
            .extend(path.iter().copied());
        url
    }
}

async fn send(request: RequestBuilder) -> Result<Response> {
    let response = request.send().await?;
    let status = response.status();
    if status.is_redirection() {
        return Err(Error::Failed(format!("server returned HTTP {status}")));
    }
    if !status.is_success() {
        let body = response.bytes().await?;
        let message = serde_json::from_slice::<String>(&body)
            .unwrap_or_else(|_| format!("server returned HTTP {status}"));
        return Err(Error::Failed(message));
    }
    Ok(response)
}

async fn json<T: DeserializeOwned>(response: Response) -> Result<T> {
    let status = response.status();
    let body = response.bytes().await?;
    serde_json::from_slice(&body)
        .map_err(|_| Error::Failed(format!("expected JSON from server (HTTP {status})")))
}
