//! Faults around the operations that Iceberg asks of its file store.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

use super::catalog::Link;

const REQUEST: Duration = Duration::from_millis(3);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Files {
    #[serde(skip)]
    inner: Option<Arc<(Link, FileIO)>>,
}

impl Files {
    pub fn new(link: Link, io: FileIO) -> Self {
        Files {
            inner: Some(Arc::new((link, io))),
        }
    }

    fn parts(&self) -> Result<&(Link, FileIO)> {
        self.inner.as_deref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "simulated files cannot leave their world",
            )
        })
    }

    async fn request(&self, op: &str, path: &str) -> Result<&FileIO> {
        let (link, io) = self.parts()?;
        request(link, op, path).await?;
        Ok(io)
    }
}

async fn request(link: &Link, op: &str, path: &str) -> Result<()> {
    link.request(&format!("files {op} {path}"), REQUEST)
        .await
        .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()).with_retryable(true))
}

#[typetag::serde]
impl StorageFactory for Files {
    fn build(&self, _: &StorageConfig) -> Result<Arc<dyn Storage>> {
        self.parts()?;
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for Files {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.request("exists", path)
            .await?
            .new_input(path)?
            .exists()
            .await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.request("metadata", path)
            .await?
            .new_input(path)?
            .metadata()
            .await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.request("read", path)
            .await?
            .new_input(path)?
            .read()
            .await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (link, io) = self.parts()?;
        let reader = io.new_input(path)?.reader().await?;
        Ok(Box::new(Read(link.clone(), path.to_string(), reader)))
    }

    async fn write(&self, path: &str, data: Bytes) -> Result<()> {
        self.request("write", path)
            .await?
            .new_output(path)?
            .write(data)
            .await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (link, io) = self.parts()?;
        let writer = io.new_output(path)?.writer().await?;
        Ok(Box::new(Write(link.clone(), path.to_string(), writer)))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.request("delete", path).await?.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.request("delete prefix", path)
            .await?
            .delete_prefix(path)
            .await
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        while let Some(path) = paths.next().await {
            self.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

struct Read(Link, String, Box<dyn FileRead>);

#[async_trait]
impl FileRead for Read {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        request(&self.0, "read range", &self.1).await?;
        self.2.read(range).await
    }
}

struct Write(Link, String, Box<dyn FileWrite>);

#[async_trait]
impl FileWrite for Write {
    async fn write(&mut self, data: Bytes) -> Result<()> {
        request(&self.0, "write part", &self.1).await?;
        self.2.write(data).await
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        request(&self.0, "close", &self.1).await?;
        self.2.close().await
    }
}
