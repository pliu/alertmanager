use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::selector::EvalError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SelectorKind {
    Route,
    Silence,
    InhibitRule,
}

impl SelectorKind {
    pub(crate) const ALL: [Self; 3] = [Self::Route, Self::Silence, Self::InhibitRule];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Route => "route",
            Self::Silence => "silence",
            Self::InhibitRule => "inhibit_rule",
        }
    }
}

type Reports = HashMap<(SelectorKind, String), Instant>;

const REPORT_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub(crate) struct Reporter {
    reports: Arc<Mutex<Reports>>,
    errors: Option<prometheus::IntCounterVec>,
}

impl Reporter {
    pub(crate) fn new(errors: prometheus::IntCounterVec) -> Self {
        Self {
            errors: Some(errors),
            ..Self::default()
        }
    }

    pub(crate) fn report(&self, kind: SelectorKind, id: &str, error: &EvalError) {
        if let Some(errors) = &self.errors {
            errors.with_label_values(&[kind.as_str()]).inc();
        }
        let should_log = {
            let mut reports = self
                .reports
                .lock()
                .expect("selector diagnostics lock poisoned");
            let now = Instant::now();
            reports.retain(|_, reported| now.duration_since(*reported) < REPORT_INTERVAL);

            if let Entry::Vacant(report) = reports.entry((kind, id.to_owned())) {
                report.insert(now);
                true
            } else {
                false
            }
        };
        if should_log {
            tracing::warn!(kind = kind.as_str(), id, error = %error, "selector evaluation failed");
        }
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Log {
        pub(crate) fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    pub(crate) fn capture_logs() -> (Log, tracing::subscriber::DefaultGuard) {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .without_time()
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (log, guard)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::capture_logs;
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn reports_at_most_once_a_minute_per_kind_and_id() {
        let (log, _guard) = capture_logs();
        let reporter = Reporter::default();
        let error = EvalError {
            message: "conversion failed".into(),
        };
        reporter.report(SelectorKind::Route, "a", &error);
        assert_eq!(log.text().lines().count(), 1);

        tokio::time::advance(Duration::from_secs(59)).await;
        reporter.report(SelectorKind::Route, "a", &error);
        assert_eq!(log.text().lines().count(), 1);
        reporter.report(SelectorKind::Route, "b", &error);
        reporter.report(SelectorKind::Silence, "a", &error);
        reporter.report(SelectorKind::InhibitRule, "a", &error);
        assert_eq!(log.text().lines().count(), 4);

        tokio::time::advance(Duration::from_secs(1)).await;
        reporter.report(SelectorKind::Route, "a", &error);
        let captured = log.text();
        assert_eq!(captured.lines().count(), 5);
        assert!(captured.lines().all(|line| line.contains("WARN")));
        assert_eq!(captured.matches(r#"kind="route" id="a""#).count(), 2);
        assert!(captured.contains(r#"kind="inhibit_rule" id="a""#));

        tokio::time::advance(Duration::from_secs(61)).await;
        reporter.report(SelectorKind::Silence, "c", &error);
        let reports = reporter.reports.lock().unwrap();
        assert_eq!(reports.len(), 1);
        assert!(reports.contains_key(&(SelectorKind::Silence, "c".into())));
    }
}
