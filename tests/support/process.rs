use std::process::{Child, ExitStatus};

#[cfg(unix)]
use std::{process::Command, time::Duration};
#[cfg(unix)]
use tokio::time::{sleep, timeout};

pub struct ServerProcess(pub Child);

impl ServerProcess {
    pub fn try_wait(&mut self) -> Option<ExitStatus> {
        self.0.try_wait().unwrap()
    }

    #[cfg(unix)]
    pub fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args(["-s", signal, &self.0.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success(), "could not send SIG{signal}");
    }

    #[cfg(unix)]
    pub async fn wait(&mut self, limit: Duration) -> ExitStatus {
        timeout(limit, async {
            loop {
                if let Some(status) = self.try_wait() {
                    return status;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("server process did not stop")
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
