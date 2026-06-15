use rustdb_protocol::{AttributeMap, ConsumedCapacity, ReadResult, Response, Select};
use rustdb_storage::ReadPage;

use crate::expressions::project_item;
use crate::validation::ValidatedReadOptions;

pub(crate) fn read_response(
    page: ReadPage,
    options: ValidatedReadOptions,
    consumed_capacity: Option<ConsumedCapacity>,
) -> Response {
    let consumed_capacity = if options.return_consumed_capacity.should_return() {
        consumed_capacity
    } else {
        None
    };
    let count = page.items.len();
    let items = if matches!(options.select, Select::Count) {
        Vec::new()
    } else {
        project_items(page.items, options.projection.as_deref())
    };

    Response::Read(ReadResult {
        items,
        count,
        scanned_count: page.scanned_count,
        last_evaluated_key: page.last_evaluated_key,
        select: options.select,
        consumed_capacity,
    })
}

fn project_items(items: Vec<AttributeMap>, projection: Option<&[String]>) -> Vec<AttributeMap> {
    let Some(projection) = projection else {
        return items;
    };

    items
        .into_iter()
        .map(|item| project_item(&item, projection))
        .collect()
}
