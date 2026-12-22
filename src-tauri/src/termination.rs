//! SIGTERM and SIGINT quit the app the way its menu does. A session
//! manager stopping it at logout, `kill`, or Ctrl-C in a terminal
//! otherwise ended the process on the spot, leaving on-demand drives
//! mounted with nobody behind them.

use tokio::signal::unix::{signal, Signal, SignalKind};

pub struct TerminationSignals {
    terminate: Signal,
    interrupt: Signal,
}

impl TerminationSignals {
    /// Takes both signals over from their default action (immediate death).
    pub fn install() -> std::io::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    /// Waits for the next one; its name, for the log.
    pub async fn next(&mut self) -> &'static str {
        tokio::select! {
            _ = self.terminate.recv() => "SIGTERM",
            _ = self.interrupt.recv() => "SIGINT",
        }
    }
}

/// Quits through `quit` on the first signal; a second one, sent because
/// the clean shutdown takes too long, ends the process at once.
pub async fn quit_on_termination(quit: impl FnOnce()) {
    let mut signals = match TerminationSignals::install() {
        Ok(signals) => signals,
        Err(err) => {
            tracing::warn!(target: "main", %err, "Cannot listen for termination signals");
            return;
        }
    };
    let name = signals.next().await;
    tracing::info!(target: "main", signal = name, "Termination requested, quitting");
    quit();
    let name = signals.next().await;
    tracing::warn!(target: "main", signal = name, "Termination requested again, exiting now");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn send_to_self(signal: &str) {
        let status = std::process::Command::new("kill")
            .args([signal, &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// One test for both: signals are process-wide, and tests share the
    /// process.
    #[tokio::test]
    async fn sigterm_and_sigint_ask_for_a_clean_quit_instead_of_killing_the_app() {
        for (arg, name) in [("-TERM", "SIGTERM"), ("-INT", "SIGINT")] {
            let mut signals = TerminationSignals::install().unwrap();
            send_to_self(arg);
            let got = tokio::time::timeout(Duration::from_secs(5), signals.next()).await;
            assert_eq!(got.expect("the signal was not seen"), name);
        }

        let (quit, asked) = tokio::sync::oneshot::channel();
        let listener = tokio::spawn(quit_on_termination(move || {
            let _ = quit.send(());
        }));
        // Lets the task install its handlers (the ones above keep the
        // default action off meanwhile).
        tokio::time::sleep(Duration::from_millis(200)).await;
        send_to_self("-TERM");
        tokio::time::timeout(Duration::from_secs(5), asked).await.expect("never quit").unwrap();
        listener.abort();
    }
}
