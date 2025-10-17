use tracing::info;

use std::{error::Error, path::Path};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        //        .pretty()
        .with_thread_names(true)
        .with_max_level(tracing::Level::INFO)
        .init();
    let path = Path::new("/foo");
    info!("{:?}", path.parent());

    Ok(())
}
