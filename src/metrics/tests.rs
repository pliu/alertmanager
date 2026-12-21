use super::*;
use crate::{config, notification_event::Notification};

#[test]
fn retired_routes_do_not_reappear_on_completion_or_retry() {
    let metrics = Metrics::new();
    let load = |node| {
        let yaml = format!("route: {{name: {node}, receivers: {{}}}}");
        metrics.config_loaded(
            &config::general_fixture(&yaml).unwrap(),
            chrono::DateTime::UNIX_EPOCH,
        );
    };
    let scrape = || {
        String::from_utf8(
            metrics
                .encode(MetricsSnapshot {
                    now: chrono::DateTime::UNIX_EPOCH,
                    ..Default::default()
                })
                .unwrap(),
        )
        .unwrap()
    };
    load("fallback");
    let mut event = Notification::example();
    event.team = None;
    event.node = "fallback".into();
    let pending = Publication::start(&metrics.publications, &event);
    assert!(
        scrape().contains(r#"alertmanager_notifications_total{node="fallback",team="shared"} 1"#)
    );
    load("renamed");
    pending.finish(Ok(()));
    drop(Publication::start(&metrics.publications, &event));
    let after = scrape();
    assert!(!after.contains(r#"node="fallback""#));
    assert!(after.contains(
        r#"alertmanager_notifications_too_large_total{node="_retired",team="_retired"} 0"#
    ));
    for counter in [
        "notifications_total",
        "notifications_acknowledged_total",
        "notifications_failed_total",
    ] {
        assert!(after.contains(&format!(
            r#"alertmanager_{counter}{{node="_retired",team="_retired"}} 1"#
        )));
        assert!(after.contains(&format!(
            r#"alertmanager_{counter}{{node="renamed",team="shared"}} 0"#
        )));
    }
}
