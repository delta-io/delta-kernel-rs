use delta_kernel::EngineData;
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};

fn backend_adapter(data: Box<dyn EngineData>) {
    let _batch = ArrowEngineData::try_from_engine_data(data);
}

fn backend_extension(data: Box<dyn EngineData>) {
    let _batch = data.try_into_record_batch();
}
