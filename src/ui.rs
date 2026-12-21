use axum::Router;
use axum::extract::{OriginalUri, Path};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::map_response;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use rust_embed::RustEmbed;

const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; frame-ancestors 'none'";

#[derive(RustEmbed)]
#[folder = "ui/"]
struct Assets;

pub(crate) fn router() -> Router {
    Router::new()
        .route(
            "/",
            get(|OriginalUri(uri): OriginalUri| async move {
                if !uri.path().ends_with('/') {
                    let mut target = format!("{}/", uri.path());
                    if let Some(query) = uri.query() {
                        target.push('?');
                        target.push_str(query);
                    }
                    return axum::response::Redirect::permanent(&target).into_response();
                }
                file("index.html")
            }),
        )
        .route("/ui/", get(|| async { StatusCode::NOT_FOUND }))
        .route(
            "/ui/{*path}",
            get(|Path(path): Path<String>| async move { file(&path) }),
        )
        .layer(map_response(|mut response: Response| async move {
            response.headers_mut().insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(CONTENT_SECURITY_POLICY),
            );
            response
        }))
}

fn file(path: &str) -> Response {
    let Some(asset) = Assets::get(path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let content_type = match path.rsplit_once('.').map(|(_, extension)| extension) {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        _ => "text/plain; charset=utf-8",
    };
    ([(header::CONTENT_TYPE, content_type)], asset.data).into_response()
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request};
    use regex::Regex;
    use tower::ServiceExt;
    use url::Url;

    use super::*;

    async fn request(method: Method, path: &str) -> Response {
        let response = router()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.headers()[header::CONTENT_SECURITY_POLICY],
            "default-src 'self'; frame-ancestors 'none'",
            "{path}",
        );
        response
    }

    #[tokio::test]
    async fn serves_page_and_embedded_files_with_types_and_policy() {
        let urls = Assets::iter().map(|name| format!("/ui/{name}"));
        for url in std::iter::once("/".to_string()).chain(urls) {
            let name = url.strip_prefix("/ui/").unwrap_or("index.html");
            let content_type = match name.rsplit_once('.').map(|(_, ext)| ext) {
                Some("html") => "text/html",
                Some("css") => "text/css",
                Some("js") => "text/javascript",
                _ if name.starts_with("vendor/LICENSE-") => "text/plain",
                _ => panic!("unexpected UI asset: {name}"),
            };
            let response = request(Method::GET, &url).await;
            assert_eq!(response.status(), StatusCode::OK, "{url}");
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                format!("{content_type}; charset=utf-8"),
                "{url}",
            );
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert_eq!(&body[..], Assets::get(name).unwrap().data.as_ref(), "{url}");
        }
    }

    #[tokio::test]
    async fn missing_assets_and_unsupported_methods_preserve_policy() {
        for path in ["/ui/", "/ui/views/missing.js", "/ui/%2e%2e/Cargo.toml"] {
            assert_eq!(
                request(Method::GET, path).await.status(),
                StatusCode::NOT_FOUND
            );
        }
        assert_eq!(
            request(Method::POST, "/").await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
    }

    #[test]
    fn local_references_resolve_to_embedded_files_behind_a_proxy() {
        let mount = Url::parse("https://example.test/monitoring/").unwrap();
        let links = Regex::new(r#"\b(?:href|src)=["']([^"'#][^"']*)["']"#).unwrap();
        let imports = Regex::new(r#"\b(?:from|import)\s+["']([^"']+)["']"#).unwrap();
        let css_urls = Regex::new(r#"url\(\s*["']?([^"'\s)]+)"#).unwrap();
        let mut checked = 0;
        for name in Assets::iter() {
            let base = if name == "index.html" {
                mount.clone()
            } else {
                mount.join(&format!("ui/{name}")).unwrap()
            };
            let asset = Assets::get(&name).unwrap();
            let source = std::str::from_utf8(&asset.data).unwrap();
            let references: &[_] = match name.rsplit_once('.').map(|(_, extension)| extension) {
                Some("html") => &[&links],
                Some("js") => &[&imports, &links],
                Some("css") => &[&css_urls],
                _ => &[],
            };
            for reference in references
                .iter()
                .flat_map(|regex| regex.captures_iter(source))
            {
                let href = &reference[1];
                let target = base.join(href).unwrap();
                assert_eq!(target.origin(), mount.origin(), "{name}: {href}");
                let path = target.path().strip_prefix("/monitoring/ui/").unwrap();
                assert!(Assets::get(path).is_some(), "{name}: {href}");
                checked += 1;
            }
        }
        assert!(checked >= 2);
    }
}
