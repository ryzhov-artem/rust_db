use rustdb_protocol::{Response, TableDefinition};
use rustdb_storage::Storage;

use crate::validation::validate_table_definition;

pub(crate) fn execute_create_table<S>(storage: &mut S, definition: TableDefinition) -> Response
where
    S: Storage,
{
    if let Err(error) = validate_table_definition(&definition) {
        return Response::Error(error);
    }

    let response = definition.clone();
    storage
        .create_table(definition)
        .map(|_| Response::TableDescription(response))
        .unwrap_or_else(Response::Error)
}
