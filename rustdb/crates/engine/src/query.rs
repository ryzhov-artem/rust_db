use rustdb_protocol::{QueryRequest, Response};
use rustdb_storage::Storage;

use crate::read::read_response;
use crate::validation::validate_query;

pub(crate) fn execute_query<S>(storage: &S, query: QueryRequest) -> Response
where
    S: Storage,
{
    let definition = match storage.table_metadata(&query.table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let validated = match validate_query(&definition, query) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    storage
        .query(
            &definition.name,
            validated.read.index_name.as_deref(),
            &validated.partition,
            validated.sort_condition.as_ref(),
            validated.scan_index_forward,
            validated.read.exclusive_start_key.as_ref(),
            validated.read.limit,
        )
        .map(|result| read_response(result.output, validated.read, result.consumed_capacity))
        .unwrap_or_else(Response::Error)
}
