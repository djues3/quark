use std::{collections::VecDeque, sync::Arc};

use opendal_core::{
    EntryMode, Error, Metadata,
    raw::{Timestamp, oio},
};
use quark_core::proto::{self};

use crate::QuarkCore;

pub struct QuarkLister {
    pub core: Arc<QuarkCore>,
    pub path: String,
    pub state: Option<Result<VecDeque<oio::Entry>, opendal_core::Error>>,
}

impl oio::List for QuarkLister {
    async fn next(&mut self) -> opendal_core::Result<Option<oio::Entry>> {
        if self.state.is_none() {
            let nodes = self.core.list_directory(&self.path).await;
            self.state = Some(
                nodes
                    .map(|nodes| {
                        nodes
                            .into_iter()
                            .map(|inode| inode_to_entry(&self.path, inode))
                            .collect()
                    })
                    .map_err(Into::into),
            );
        }
        // just set to Some above, cannot be None
        match self.state.as_mut().unwrap() {
            Ok(queue) => Ok(queue.pop_front()),
            Err(e) => Err(Error::new(e.kind(), e.to_string())),
        }
    }
}

fn inode_to_entry(parent: &str, inode: proto::INode) -> oio::Entry {
    let path = if inode.is_directory {
        format!("{parent}{}/", inode.name)
    } else {
        format!("{parent}{}", inode.name)
    };
    let metadata = inode_to_metadata(&inode);
    oio::Entry::new(&path, metadata)
}

pub(crate) fn inode_to_metadata(inode: &proto::INode) -> Metadata {
    let mode = if inode.is_directory {
        EntryMode::DIR
    } else {
        EntryMode::FILE
    };
    let mut metadata = Metadata::new(mode);
    match &inode.info {
        Some(proto::i_node::Info::FileInfo(info)) => {
            metadata = metadata
                .with_content_length(info.size_bytes)
                .with_last_modified(
                    Timestamp::from_millisecond(info.modified_at_ms as i64).unwrap_or_default(),
                );
        }
        Some(proto::i_node::Info::DirectoryInfo(info)) => {
            metadata = metadata.with_last_modified(
                Timestamp::from_millisecond(info.modified_at_ms as i64).unwrap_or_default(),
            );
        }
        None => {}
    }
    metadata
}
