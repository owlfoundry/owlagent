use super::{Fault, Result, WorkerCommand};
use owlagent_protocol::worker::{self, Body, Rpc};
use std::{
    collections::{BTreeSet, VecDeque},
    io,
    process::Stdio,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
};

pub(super) struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr: JoinHandle<VecDeque<u8>>,
    limit: usize,
    pub keys: BTreeSet<String>,
}

impl Worker {
    pub fn spawn(command: &WorkerCommand, limit: usize) -> io::Result<Self> {
        let mut cmd = Command::new(&command.program);
        cmd.args(&command.args)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        #[cfg(windows)]
        {
            cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
            for key in ["SystemRoot", "WINDIR"] {
                if let Some(value) = std::env::var_os(key) {
                    cmd.env(key, value);
                }
            }
        }
        let mut child = cmd.spawn()?;
        let stdin = child.stdin.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let stdout = BufReader::new(child.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?);
        let mut errors = child.stderr.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let stderr = tokio::spawn(async move {
            let mut tail = VecDeque::with_capacity(4096);
            let mut bytes = [0; 1024];
            while let Ok(n) = errors.read(&mut bytes).await {
                if n == 0 {
                    break;
                }
                tail.drain(..(tail.len() + n).saturating_sub(4096));
                tail.extend(&bytes[..n]);
            }
            tail
        });
        Ok(Self {
            child,
            stdin,
            stdout,
            stderr,
            limit,
            keys: BTreeSet::new(),
        })
    }

    pub async fn kill_join(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.child.id().and_then(|p| i32::try_from(p).ok()) {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
        let _ = (&mut self.stderr).await;
    }

    async fn exited(&mut self) -> Fault {
        if self
            .child
            .wait()
            .await
            .ok()
            .and_then(|status| status.code())
            == Some(monty_types::OOM_EXIT_CODE)
        {
            Fault::MemoryLimit
        } else {
            Fault::Script
        }
    }

    pub async fn send(&mut self, id: u64, body: Body) -> Result<()> {
        let bytes = worker::encode(id, body, self.limit).map_err(|_| Fault::OutputLimit)?;
        if self.stdin.write_all(&bytes).await.is_err() {
            return Err(self.exited().await);
        }
        Ok(())
    }

    pub async fn read(&mut self) -> Result<Rpc> {
        let mut header = [0; worker::HEADER_LIMIT];
        for n in 1..=header.len() {
            let Ok(byte) = self.stdout.read_u8().await else {
                return Err(self.exited().await);
            };
            header[n - 1] = byte;
            if header[..n].ends_with(b"\r\n\r\n") {
                let mut bytes =
                    vec![0; worker::length(&header[..n], self.limit).map_err(|_| Fault::Script)?];
                if self.stdout.read_exact(&mut bytes).await.is_err() {
                    return Err(self.exited().await);
                }
                return serde_json::from_slice(&bytes).map_err(|_| Fault::Script);
            }
        }
        Err(Fault::Script)
    }
}
