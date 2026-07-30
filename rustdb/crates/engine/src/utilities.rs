use std::path::Path;

use rustdb_protocol::{AttributeMap, ProtocolError, Response, UtilityResult};
use rustdb_storage::Storage;

use crate::streams;
use crate::validation::validate_put_item;

pub(crate) fn reset_database<S>(storage: &mut S) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    storage.reset_storage()?;
    Ok(Response::Utility(UtilityResult {
        status: "OK".to_string(),
        affected_count: None,
        path: None,
    }))
}

pub(crate) fn snapshot_database<S>(storage: &S, path: String) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    storage.snapshot_storage(Path::new(&path))?;
    Ok(Response::Utility(UtilityResult {
        status: "OK".to_string(),
        affected_count: None,
        path: Some(path),
    }))
}

pub(crate) fn restore_snapshot<S>(storage: &mut S, path: String) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    storage.restore_storage(Path::new(&path))?;
    Ok(Response::Utility(UtilityResult {
        status: "OK".to_string(),
        affected_count: None,
        path: Some(path),
    }))
}

pub(crate) fn seed_table<S>(
    storage: &mut S,
    table_name: String,
    items: Vec<AttributeMap>,
) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    let definition = storage.table_metadata(&table_name)?.output;
    let mut seeded = 0;
    for item in items {
        let (key, item) = validate_put_item(&definition, item)?;
        let old = storage.get_item(&table_name, &key)?.output;
        storage.put_item(&table_name, key.clone(), item.clone())?;
        streams::record_change(storage, &table_name, &definition, &key, old, Some(item))?;
        seeded += 1;
    }
    Ok(Response::Utility(UtilityResult {
        status: "OK".to_string(),
        affected_count: Some(seeded),
        path: None,
    }))
}
