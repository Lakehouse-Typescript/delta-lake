use std::collections::HashMap;
use std::error::Error;
use std::io;
use std::sync::Arc;

use delta_kernel::arrow::datatypes::Schema as ArrowSchema;
use delta_kernel::arrow::ipc::writer::StreamWriter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::{Engine, Snapshot};
use delta_kernel_default_engine::DefaultEngineBuilder;
use url::Url;

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or("expected a Delta table directory")?;
    let directory = std::fs::canonicalize(path)?;
    let location = Url::from_directory_path(directory).map_err(|()| "invalid table directory")?;
    let engine: Arc<dyn Engine> =
        Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
    let mut builder = Snapshot::builder_for(location);
    if let Some(version) = args.next() {
        builder = builder.at_version(version.to_str().ok_or("invalid version")?.parse()?);
    }
    let snapshot = builder.build(engine.as_ref())?;
    let version = snapshot.version();
    let logical_schema = snapshot.schema();
    let scan = snapshot.scan_builder().build()?;
    let schema: ArrowSchema = scan.logical_schema().as_ref().try_into_arrow()?;
    let schema = schema.with_metadata(HashMap::from([
        ("delta.version".into(), version.to_string()),
        (
            "delta.schema".into(),
            serde_json::to_string(&logical_schema)?,
        ),
    ]));
    let mut output = StreamWriter::try_new(io::stdout().lock(), &schema)?;
    for data in scan.execute(engine)? {
        output.write(&data?.try_into_record_batch()?)?;
    }
    output.finish()?;
    Ok(())
}
