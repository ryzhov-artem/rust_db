use rustdb_protocol::{ReadOptions, Response};
use rustdb_storage::Storage;

use crate::read::read_response;
use crate::validation::validate_read_options;

pub(crate) fn execute_scan<S>(storage: &S, table_name: String, options: ReadOptions) -> Response
where
    S: Storage,
{
    let definition = match storage.table_metadata(&table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let options = match validate_read_options(&definition, options) {
        Ok(options) => options,
        Err(error) => return Response::Error(error),
    };

    storage
        .scan(
            &table_name,
            options.index_name.as_deref(),
            options.exclusive_start_key.as_ref(),
            options.limit,
        )
        .map(|result| read_response(result.output, options, result.consumed_capacity))
        .unwrap_or_else(Response::Error)
}
