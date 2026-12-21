use alertmanager::{config, pipeline::App, queue, server, store::Store, time::SystemClock};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use std::{fs, sync::Arc, time::Duration};
use tower::ServiceExt;

const GENERAL: &str =
    "teams_dir: teams\nadmin_groups: [admins]\nroute: {name: fallback, group_wait: 1h}";
const OPS: &str = "owner_groups: [operators]\nroute: {name: root, routes: [{name: page, selector: 'true', receivers: {pager: ops}}]}";
const WEB: &str = "owner_groups: [developers]\nroute: {name: root, routes: [{name: email, selector: 'true', receivers: {email: public}}]}";

struct Site {
    files: tempfile::TempDir,
    app: Arc<App>,
    router: Router,
}
impl Site {
    fn new() -> Self {
        let files = tempfile::tempdir().unwrap();
        let path = files.path().join("alertmanager.yml");
        fs::write(&path, GENERAL).unwrap();
        for (name, yaml) in [("ops", OPS), ("web", WEB)] {
            let dir = files.path().join("teams").join(name);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("alertmanager.yml"), yaml).unwrap();
        }
        let (queue, _) = queue::in_memory(32.try_into().unwrap());
        let app = Arc::new(App::new(
            path.clone(),
            config::load(&path).unwrap(),
            Arc::new(Store::in_memory()),
            Arc::new(SystemClock),
            "http://localhost:9093/alertmanager/".parse().unwrap(),
            Duration::from_secs(3600),
            queue,
        ));
        let router = server::proxy_routes(app.clone(), "/alertmanager/");
        Self { files, app, router }
    }

    async fn ask(
        &self,
        groups: Option<&str>,
        method: &str,
        path: &str,
        body: Value,
        expected: u16,
    ) -> Value {
        let mut req = Request::builder()
            .method(method)
            .uri(format!("/alertmanager{path}"))
            .header("content-type", "application/json");
        if let Some(groups) = groups {
            req = req
                .header("x-forwarded-email", "alice")
                .header("x-forwarded-groups", groups);
        }
        let res = self
            .router
            .clone()
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            status.as_u16(),
            expected,
            "{path} {}",
            String::from_utf8_lossy(&bytes)
        );
        if status == StatusCode::OK && !bytes.is_empty() {
            serde_json::from_slice(&bytes).unwrap()
        } else {
            Value::Null
        }
    }

    async fn read(&self, path: &str) -> Value {
        self.ask(None, "GET", &format!("/api/v2/{path}"), Value::Null, 200)
            .await
    }

    async fn access(&self, groups: &str) -> Value {
        self.ask(Some(groups), "GET", "/api/v2/access", Value::Null, 200)
            .await
    }
}

#[tokio::test]
async fn anonymous_reads_include_every_matching_team_but_reload_requires_admin() {
    let site = Site::new();
    let alerts = json!([{"labels":{"alertname":"Both"}}]);
    site.ask(None, "POST", "/api/v2/alerts", alerts.clone(), 200)
        .await;
    assert_eq!(site.read("alerts").await.as_array().unwrap().len(), 1);
    assert_eq!(
        site.read("alerts/groups").await.as_array().unwrap().len(),
        2
    );
    assert_eq!(site.read("teams").await, json!(["ops", "web"]));
    assert_eq!(
        site.read("routes").await,
        json!(["shared/fallback", "ops/page", "web/email"])
    );
    assert_eq!(site.read("receivers").await.as_array().unwrap().len(), 2);
    let status = site.read("status?team=ops").await;
    assert!(
        status["config"]["original"]
            .as_str()
            .unwrap()
            .contains("operators")
    );
    let preview = site
        .ask(None, "POST", "/api/v2/alerts/dry-run", alerts, 200)
        .await;
    assert_eq!(preview[0]["groups"].as_array().unwrap().len(), 2);
    assert_eq!(site.access("guests").await["writable"], json!([]));
    assert_eq!(
        site.access("developers, operators").await["writable"],
        json!(["ops", "web"])
    );
    assert_eq!(
        site.access("admins").await["writable"],
        json!(["shared", "ops", "web"])
    );
    for (who, code) in [(None, 401), (Some("operators"), 403), (Some("admins"), 200)] {
        site.ask(who, "POST", "/-/reload", Value::Null, code).await;
    }
}

#[tokio::test]
async fn public_silences_can_only_be_changed_by_their_owner_or_admin() {
    let site = Site::new();
    let mut input = json!({"team":"ops","selector":"labels.alertname == 'Both'","createdBy":"other","endsAt":"2099-01-01T00:00:00Z","comment":"test"});
    let path = "/api/v2/silences";
    site.ask(None, "POST", path, input.clone(), 401).await;
    site.ask(Some("developers"), "POST", path, input.clone(), 403)
        .await;
    let result = site
        .ask(Some("operators"), "POST", path, input.clone(), 200)
        .await;
    let id = result["silenceID"].as_str().unwrap();
    let item = format!("/api/v2/silence/{id}");
    assert_eq!(site.read("silences").await[0]["createdBy"], "alice");
    assert_eq!(site.read(&format!("silence/{id}")).await["comment"], "test");
    site.ask(None, "DELETE", &item, Value::Null, 401).await;
    site.ask(Some("developers"), "DELETE", &item, Value::Null, 403)
        .await;
    input["id"] = json!(id);
    input["team"] = json!("web");
    site.ask(Some("developers"), "POST", path, input.clone(), 403)
        .await;
    input["team"] = json!("ops");
    input["comment"] = json!("updated");
    site.ask(Some("operators"), "POST", path, input, 200).await;
    let file = site.files.path().join("teams/ops/alertmanager.yml");
    fs::write(&file, OPS.replace("[operators]", "[bad, bad]")).unwrap();
    fs::write(
        site.files.path().join("alertmanager.yml"),
        format!("{GENERAL}\nowner_groups: [admins]"),
    )
    .unwrap();
    assert!(site.app.reload().await.unwrap().is_partial());
    assert_eq!(site.access("operators").await["writable"], json!(["ops"]));
    assert_eq!(site.access("bad").await["writable"], json!([]));
    fs::remove_dir_all(file.parent().unwrap()).unwrap();
    site.app.reload().await.unwrap();
    assert_eq!(site.read("silences").await[0]["comment"], "updated");
    site.ask(Some("operators"), "DELETE", &item, Value::Null, 403)
        .await;
    site.ask(Some("admins"), "DELETE", &item, Value::Null, 200)
        .await;
}
