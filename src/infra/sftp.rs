//! SFTP client (pure Rust: `russh` + `russh-sftp`, no OpenSSL or libssh2).
//!
//! One short-lived session per scan. File transfers stream in chunks and hash
//! on the fly, so a multi-gigabyte file never sits in memory.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context, bail};
use russh::{
    client,
    keys::{HashAlg, PublicKeyOrCertificate},
};
use russh_sftp::{client::SftpSession, protocol::OpenFlags};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::config::SftpConfig;

const CHUNK: usize = 256 * 1024;

struct HostKeyCheck {
    /// `SHA256:...` as printed by `ssh-keygen -lf`. `None` = accept any key
    /// (local development only; the fingerprint is still logged).
    expected: Option<String>,
}

impl client::Handler for HostKeyCheck {
    type Error = anyhow::Error;

    async fn check_server_key(
        &mut self,
        key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let fingerprint = match key {
            PublicKeyOrCertificate::PublicKey { key, .. } => key.fingerprint(HashAlg::Sha256),
            PublicKeyOrCertificate::Certificate(cert) => {
                cert.public_key().fingerprint(HashAlg::Sha256)
            }
        }
        .to_string();
        match &self.expected {
            Some(expected) if expected != &fingerprint => {
                tracing::error!(%fingerprint, %expected, "SFTP host key mismatch, refusing to connect");
                Ok(false)
            }
            Some(_) => Ok(true),
            None => {
                tracing::debug!(%fingerprint, "SFTP host key accepted (no pinned fingerprint)");
                Ok(true)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RemoteFile {
    pub name: String,
    pub size: u64,
}

pub struct SftpClient {
    session: client::Handle<HostKeyCheck>,
    sftp: SftpSession,
}

impl SftpClient {
    pub async fn connect(cfg: &SftpConfig) -> anyhow::Result<Self> {
        let config = Arc::new(client::Config {
            inactivity_timeout: Some(Duration::from_secs(60)),
            ..Default::default()
        });
        let handler = HostKeyCheck {
            expected: cfg.host_key_fingerprint.clone(),
        };
        let mut session = tokio::time::timeout(
            Duration::from_secs(15),
            client::connect(config, (cfg.host.as_str(), cfg.port), handler),
        )
        .await
        .context("SFTP connect timed out")?
        .with_context(|| format!("SFTP connect to {}:{} failed", cfg.host, cfg.port))?;

        let auth = session
            .authenticate_password(cfg.user.clone(), cfg.password.clone())
            .await
            .context("SFTP authentication error")?;
        if !auth.success() {
            bail!("SFTP authentication rejected for user {}", cfg.user);
        }

        let channel = session.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        let sftp = SftpSession::new(channel.into_stream())
            .await
            .context("SFTP subsystem failed to start")?;
        Ok(Self { session, sftp })
    }

    pub async fn ensure_dir(&self, dir: &str) -> anyhow::Result<()> {
        if !self.sftp.try_exists(dir).await? {
            self.sftp
                .create_dir(dir)
                .await
                .with_context(|| format!("create remote dir {dir}"))?;
        }
        Ok(())
    }

    /// Regular files in `dir`, sorted by name.
    pub async fn list(&self, dir: &str) -> anyhow::Result<Vec<RemoteFile>> {
        let mut files: Vec<RemoteFile> = self
            .sftp
            .read_dir(dir)
            .await
            .with_context(|| format!("list remote dir {dir}"))?
            .filter(|e| !e.metadata().is_dir())
            .map(|e| RemoteFile {
                name: e.file_name(),
                size: e.metadata().len(),
            })
            .collect();
        files.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(files)
    }

    pub async fn exists(&self, path: &str) -> anyhow::Result<bool> {
        Ok(self.sftp.try_exists(path).await?)
    }

    pub async fn read_small(&self, path: &str) -> anyhow::Result<Vec<u8>> {
        self.sftp
            .read(path)
            .await
            .with_context(|| format!("read {path}"))
    }

    /// Download to a local file, returning `(bytes, sha256_hex)`.
    pub async fn download(&self, remote: &str, local: &Path) -> anyhow::Result<(u64, String)> {
        let mut src = self
            .sftp
            .open(remote)
            .await
            .with_context(|| format!("open remote {remote}"))?;
        let mut dst = tokio::fs::File::create(local)
            .await
            .with_context(|| format!("create local {}", local.display()))?;
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; CHUNK];
        let mut total = 0u64;
        loop {
            let n = src.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            dst.write_all(&buf[..n]).await?;
            total += n as u64;
        }
        dst.flush().await?;
        Ok((total, hex::encode(hasher.finalize())))
    }

    /// Upload atomically: write `<remote>.part`, then rename into place, so the
    /// receiver never sees a half-written file.
    pub async fn upload(&self, local: &Path, remote: &str) -> anyhow::Result<u64> {
        let part = format!("{remote}.part");
        let mut src = tokio::fs::File::open(local).await?;
        let mut dst = self
            .sftp
            .open_with_flags(
                part.as_str(),
                OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE,
            )
            .await
            .with_context(|| format!("create remote {part}"))?;
        let mut buf = vec![0u8; CHUNK];
        let mut total = 0u64;
        loop {
            let n = src.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            dst.write_all(&buf[..n]).await?;
            total += n as u64;
        }
        dst.flush().await?;
        dst.shutdown().await?;
        self.rename_replace(&part, remote).await?;
        Ok(total)
    }

    pub async fn write_small(&self, remote: &str, bytes: &[u8]) -> anyhow::Result<()> {
        let mut f = self
            .sftp
            .open_with_flags(
                remote,
                OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE,
            )
            .await
            .with_context(|| format!("create remote {remote}"))?;
        f.write_all(bytes).await?;
        f.shutdown().await?;
        Ok(())
    }

    /// Rename, replacing the target if it exists (plain SFTP rename does not).
    pub async fn rename_replace(&self, from: &str, to: &str) -> anyhow::Result<()> {
        if matches!(self.sftp.posix_rename(from, to).await, Ok(true)) {
            return Ok(());
        }
        if self.sftp.try_exists(to).await? {
            self.sftp.remove_file(to).await?;
        }
        self.sftp
            .rename(from, to)
            .await
            .with_context(|| format!("rename {from} -> {to}"))?;
        Ok(())
    }

    pub async fn remove(&self, path: &str) -> anyhow::Result<()> {
        Ok(self.sftp.remove_file(path).await?)
    }

    pub async fn close(self) {
        let _ = self.sftp.close().await;
        let _ = self
            .session
            .disconnect(russh::Disconnect::ByApplication, "done", "en")
            .await;
    }
}
