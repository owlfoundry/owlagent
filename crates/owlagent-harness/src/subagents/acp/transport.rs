use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
    task::JoinHandle,
};

use super::AcpError;

pub(crate) const QUEUE: usize = 32;

pub(crate) struct Transport {
    writer: Option<Box<dyn AsyncWrite + Send + Unpin>>,
    read: mpsc::Receiver<Value>,
    reader: JoinHandle<()>,
    pub(super) max_frame: usize,
    #[cfg(unix)]
    process: Option<Native>,
}

/// Explicit Host launch authorization. The executable and working directory must
/// be absolute; only the supplied environment is passed to the trusted peer.
pub struct StdioBinding {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub working_directory: PathBuf,
}

impl Transport {
    pub(super) fn connected(
        reader: impl AsyncRead + Send + Unpin + 'static,
        writer: impl AsyncWrite + Send + Unpin + 'static,
        max_frame: usize,
    ) -> Self {
        let (send, read) = mpsc::channel(QUEUE);
        let reader = tokio::spawn(async move {
            let mut reader = BufReader::new(reader);
            while let Ok(frame) = crate::rpc_stdio::read_frame(&mut reader, max_frame).await {
                if send.send(frame).await.is_err() {
                    break;
                }
            }
        });
        Self {
            writer: Some(Box::new(writer)),
            read,
            reader,
            max_frame,
            #[cfg(unix)]
            process: None,
        }
    }

    #[cfg(unix)]
    pub(super) fn stdio(binding: StdioBinding, max_frame: usize) -> Result<Self, AcpError> {
        use std::process::Stdio;
        if !binding.executable.is_absolute() || !binding.working_directory.is_absolute() {
            return Err(AcpError::Setup);
        }
        let mut child = tokio::process::Command::new(binding.executable)
            .args(binding.arguments)
            .env_clear()
            .envs(binding.environment)
            .current_dir(binding.working_directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .map_err(|_| AcpError::Setup)?;
        let group = format!("-{}", child.id().expect("spawned child"));
        let mut stderr = child.stderr.take().expect("piped stderr");
        let stderr = tokio::spawn(async move {
            // Fixed-size copy buffer; the peer cannot accumulate diagnostic output.
            let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
        });
        let mut transport = Self::connected(
            child.stdout.take().expect("piped stdout"),
            child.stdin.take().expect("piped stdin"),
            max_frame,
        );
        transport.process = Some(Native {
            child,
            group,
            stderr,
        });
        Ok(transport)
    }

    #[cfg(not(unix))]
    pub(super) fn stdio(_: StdioBinding, _: usize) -> Result<Self, AcpError> {
        Err(AcpError::Unsupported)
    }

    pub(super) async fn write(&mut self, frame: Value) -> Result<(), AcpError> {
        let mut bytes = serde_json::to_vec(&frame).map_err(|_| AcpError::Protocol)?;
        if bytes.len() > self.max_frame {
            return Err(AcpError::Protocol);
        }
        bytes.push(b'\n');
        let writer = self.writer.as_mut().ok_or(AcpError::Unknown)?;
        writer
            .write_all(&bytes)
            .await
            .map_err(|_| AcpError::Unknown)?;
        writer.flush().await.map_err(|_| AcpError::Unknown)
    }

    pub(super) fn idle_frame(&mut self) -> Result<Option<Value>, AcpError> {
        match self.read.try_recv() {
            Ok(frame) => Ok(Some(frame)),
            Err(mpsc::error::TryRecvError::Empty) => Ok(None),
            Err(mpsc::error::TryRecvError::Disconnected) => Err(AcpError::Unknown),
        }
    }

    pub(super) async fn read(&mut self) -> Result<Value, AcpError> {
        self.read.recv().await.ok_or(AcpError::Unknown)
    }

    pub(super) async fn close(&mut self, grace: Duration) -> Result<(), AcpError> {
        if let Some(mut writer) = self.writer.take() {
            let _ = tokio::time::timeout(grace, writer.shutdown()).await;
        }
        #[cfg(unix)]
        if let Some(process) = &mut self.process {
            process.close(grace, &mut self.reader).await?;
            self.process = None;
        }
        self.reader.abort();
        Ok(())
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.reader.abort();
        #[cfg(unix)]
        if let Some(mut process) = self.process.take() {
            // Best-effort abandonment only. Normal close reports settlement and retains
            // the owner on failure so the Host can retry rather than claiming success.
            if let Ok(executor) = tokio::runtime::Handle::try_current() {
                executor.spawn(async move {
                    let _ = process.reap(Duration::from_secs(2)).await;
                });
            }
        }
    }
}

#[cfg(unix)]
struct Native {
    child: tokio::process::Child,
    group: String,
    stderr: JoinHandle<()>,
}

#[cfg(unix)]
impl Native {
    async fn close(
        &mut self,
        grace: Duration,
        reader: &mut JoinHandle<()>,
    ) -> Result<(), AcpError> {
        // Wait for pipe EOF, not child.wait(): the unreaped group leader fences PID reuse
        // even when a descendant inherited Stdin, Stdout, or Stderr.
        if !reader.is_finished() {
            let _ = tokio::time::timeout(grace, reader).await;
        }
        self.reap(grace).await
    }

    async fn reap(&mut self, grace: Duration) -> Result<(), AcpError> {
        use crate::rpc_stdio::signal;
        signal("-TERM", &self.group)
            .await
            .map_err(|_| AcpError::Cleanup)?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        if !signal("-KILL", &self.group)
            .await
            .map_err(|_| AcpError::Cleanup)?
            && signal("-0", &self.group)
                .await
                .map_err(|_| AcpError::Cleanup)?
        {
            return Err(AcpError::Cleanup);
        }
        tokio::time::timeout(grace, self.child.wait())
            .await
            .map_err(|_| AcpError::Cleanup)?
            .map_err(|_| AcpError::Cleanup)?;
        self.stderr.abort();
        Ok(())
    }
}
