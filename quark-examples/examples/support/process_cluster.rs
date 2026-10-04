//! A disposable cluster of real server processes, owned by the example client.
use anyhow::{Context, Result, bail};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
};
use tempfile::TempDir;

pub struct ProcessCluster {
    root: Option<TempDir>,
    children: Vec<(String, Child)>,
    pub uri: String,
}

/// Reserve an ephemeral loopback address. The server is spawned immediately
/// after releasing the reservation; bind failures surface through child checks.
pub fn reserve_address() -> Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

impl ProcessCluster {
    pub fn new(parent: Option<&Path>) -> Result<Self> {
        let mut builder = tempfile::Builder::new();
        builder.prefix("quark-nyc-");
        let root = match parent {
            Some(parent) => builder.tempdir_in(parent)?,
            None => builder.tempdir()?,
        };
        println!("Temporary cluster storage: {}", root.path().display());
        Ok(Self {
            root: Some(root),
            children: Vec::new(),
            uri: String::new(),
        })
    }

    pub fn path(&self) -> &Path {
        self.root.as_ref().expect("cluster is not shut down").path()
    }

    pub fn spawn(&mut self, name: &str, binary: &Path, args: &[String]) -> Result<()> {
        let log = File::create(self.path().join(format!("{name}.log")))?;
        let mut command = Command::new(binary);
        command
            .args(args)
            .current_dir(self.path())
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .env("HOSTNAME", "localhost")
            .env("RUST_LOG", "info,opentelemetry_sdk=off")
            // .env("TOKIO_WORKER_THREADS", "2")
        ;
        // Isolate the disposable cluster from local coordinator/worker configs.
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("QUARK_COORD_") || name.starts_with("QUARK_WORKER_") {
                command.env_remove(key);
            }
        }
        // Ctrl-C goes to the example; it stops and reaps each child before
        // deleting storage. Otherwise the terminal kills servers mid-upload.
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let child = command
            .spawn()
            .with_context(|| format!("start {}", binary.display()))?;
        println!("Started {name} (pid {})", child.id());
        self.children.push((name.into(), child));
        Ok(())
    }

    pub fn check(&mut self) -> Result<()> {
        for (name, child) in &mut self.children {
            if let Some(status) = child.try_wait()? {
                bail!("{name} exited unexpectedly: {status}");
            }
        }
        Ok(())
    }

    pub fn print_log_tails(&self) {
        for (name, _) in &self.children {
            let path = self.path().join(format!("{name}.log"));
            let tail = (|| -> std::io::Result<Vec<u8>> {
                let mut file = File::open(&path)?;
                let size = file.metadata()?.len();
                file.seek(SeekFrom::Start(size.saturating_sub(8192)))?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                Ok(bytes)
            })();
            if let Ok(bytes) = tail {
                eprintln!(
                    "\n--- {name} log tail ---\n{}",
                    String::from_utf8_lossy(&bytes)
                );
            }
        }
    }

    fn stop(&mut self) -> Result<()> {
        let mut error = None;
        // Kill all servers first, then reap all of them. The worker binaries do
        // not currently provide a graceful signal-shutdown path.
        for (name, child) in self.children.iter_mut().rev() {
            if let Err(err) = child.kill()
                && child.try_wait().ok().flatten().is_none()
            {
                error.get_or_insert_with(|| anyhow::anyhow!("stop {name}: {err}"));
            }
        }
        for (name, child) in self.children.iter_mut().rev() {
            if let Err(err) = child.wait() {
                error.get_or_insert_with(|| anyhow::anyhow!("wait for {name}: {err}"));
            }
        }
        self.children.clear();
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn shutdown(mut self) -> Result<()> {
        let stopped = self.stop();
        let root = self.root.take().expect("cluster is not shut down");
        let path = root.path().to_owned();
        root.close()
            .with_context(|| format!("remove cluster storage {}", path.display()))?;
        println!("Stopped cluster and removed {}", path.display());
        stopped
    }
}

impl Drop for ProcessCluster {
    fn drop(&mut self) {
        // Also runs on early return and panic, before TempDir drops.
        let _ = self.stop();
    }
}

pub fn binary_directory() -> Result<PathBuf> {
    let exe = std::env::current_exe()?;
    // Cargo puts examples in <target>/<profile>/examples, next to the servers.
    exe.parent()
        .and_then(Path::parent)
        .map(Path::to_owned)
        .context("cannot locate server binaries beside the example")
}
