use std::sync::Arc;

use opendal_core::{
    Capability, Error, ErrorKind,
    raw::{
        ServiceInfo,
        oio::{self, FlatLister, StreamReader},
    },
};

use crate::{
    QUARK_SCHEME, QuarkLister, QuarkReader, config::QuarkConfig, core::QuarkCore,
    lister::inode_to_metadata,
};

#[derive(Debug, Default)]
pub struct QuarkBuilder {
    pub(super) config: QuarkConfig,
}

impl QuarkBuilder {
    pub fn coordinator_url(mut self, uri: &str) -> Self {
        self.config.coordinator_url = uri.to_string();
        self
    }

    pub fn root(mut self, root: &str) -> Self {
        self.config.root = root.to_string();
        self
    }
}

impl opendal_core::Builder for QuarkBuilder {
    type Config = QuarkConfig;

    fn build(self) -> opendal_core::Result<impl opendal_core::raw::Service> {
        Ok(QuarkBackend {
            core: Arc::new(QuarkCore::new(
                ServiceInfo::new(QUARK_SCHEME, "", ""),
                Capability {
                    read: true,
                    stat: true,
                    list: true,
                    ..Default::default()
                },
                &self.config,
            )?),
        })
    }
}

#[derive(Debug, Clone)]
pub struct QuarkBackend {
    pub core: Arc<QuarkCore>,
}

impl opendal_core::raw::Service for QuarkBackend {
    type Reader = StreamReader<QuarkReader>;

    type Writer = ();

    type Lister = oio::Lister;

    type Deleter = ();

    type Copier = ();

    fn info(&self) -> opendal_core::raw::ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    async fn create_dir(
        &self,
        _ctx: &opendal_core::OperationContext,
        _path: &str,
        _args: opendal_core::raw::OpCreateDir,
    ) -> opendal_core::Result<opendal_core::raw::RpCreateDir> {
        todo!()
    }

    async fn stat(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        _args: opendal_core::raw::OpStat,
    ) -> opendal_core::Result<opendal_core::raw::RpStat> {
        let inode = self.core.stat(path).await?;
        Ok(opendal_core::raw::RpStat::new(inode_to_metadata(&inode)))
    }

    fn read(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        _args: opendal_core::raw::OpRead,
    ) -> opendal_core::Result<Self::Reader> {
        Ok(StreamReader::new(QuarkReader::new(self.core.clone(), path)))
    }

    fn write(
        &self,
        _ctx: &opendal_core::OperationContext,
        _path: &str,
        _args: opendal_core::raw::OpWrite,
    ) -> opendal_core::Result<Self::Writer> {
        todo!()
    }

    fn delete(&self, _ctx: &opendal_core::OperationContext) -> opendal_core::Result<Self::Deleter> {
        todo!()
    }

    fn list(
        &self,
        ctx: &opendal_core::OperationContext,
        path: &str,
        args: opendal_core::raw::OpList,
    ) -> opendal_core::Result<Self::Lister> {
        if args.recursive() {
            Ok(Box::new(FlatLister::new(
                Arc::new(self.clone()),
                ctx.clone(),
                path,
            )))
        } else {
            Ok(Box::new(QuarkLister {
                core: self.core.clone(),
                path: path.to_string(),
                state: None,
            }))
        }
    }

    fn copy(
        &self,
        _ctx: &opendal_core::OperationContext,
        _from: &str,
        _to: &str,
        _args: opendal_core::raw::OpCopy,
        _opts: opendal_core::raw::OpCopier,
    ) -> opendal_core::Result<Self::Copier> {
        todo!()
    }

    async fn rename(
        &self,
        _ctx: &opendal_core::OperationContext,
        _from: &str,
        _to: &str,
        _args: opendal_core::raw::OpRename,
    ) -> opendal_core::Result<opendal_core::raw::RpRename> {
        todo!()
    }

    async fn presign(
        &self,
        _ctx: &opendal_core::OperationContext,
        _path: &str,
        _args: opendal_core::raw::OpPresign,
    ) -> opendal_core::Result<opendal_core::raw::RpPresign> {
        Err(Error::new(ErrorKind::Unsupported, "presign is unsupported"))
    }
}
