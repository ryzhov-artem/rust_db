use rustdb_protocol::{AttributeMap, ReadResult, Response, Select};
use rustdb_storage::ReadPage;

use crate::expressions::project_item;
use crate::validation::ValidatedReadOptions;

pub(crate) fn read_response(page: ReadPage, options: ValidatedReadOptions) -> Response {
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
