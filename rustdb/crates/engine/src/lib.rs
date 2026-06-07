use rustdb_protocol::{Request, Response};
use rustdb_storage::Storage;

mod create_table;
mod expressions;
mod item;
mod query;
mod read;
mod scan;
mod validation;

#[derive(Debug)]
pub struct Engine<S> {
    storage: S,
}

impl<S> Engine<S>
where
    S: Storage,
{
    pub fn new(storage: S) -> Self {
        Self { storage }
    }

    pub fn storage(&self) -> &S {
        &self.storage
    }

    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    pub fn execute(&mut self, request: Request) -> Response {
        match request {
            Request::CreateTable(definition) => {
                create_table::execute_create_table(&mut self.storage, definition)
            }
            Request::DescribeTable { table_name } => self
                .storage
                .table_metadata(&table_name)
                .map(|result| Response::TableDescription(result.output))
                .unwrap_or_else(Response::Error),
            Request::ListTables => self
                .storage
                .list_tables()
                .map(|result| Response::TableNames(result.output))
                .unwrap_or_else(Response::Error),
            Request::DeleteTable { table_name } => self
                .storage
                .delete_table(&table_name)
                .map(|result| Response::TableDescription(result.output))
                .unwrap_or_else(Response::Error),
            Request::PutItem {
                table_name,
                item,
                condition,
                expression,
                return_values,
            } => item::execute_put_item(
                &mut self.storage,
                table_name,
                item,
                condition,
                expression,
                return_values,
            ),
            Request::GetItem { table_name, key } => {
                item::execute_get_item(&mut self.storage, table_name, key)
            }
            Request::DeleteItem {
                table_name,
                key,
                condition,
                expression,
                return_values,
            } => item::execute_delete_item(
                &mut self.storage,
                table_name,
                key,
                condition,
                expression,
                return_values,
            ),
            Request::UpdateItem(request) => item::execute_update_item(&mut self.storage, request),
            Request::Scan {
                table_name,
                options,
            } => scan::execute_scan(&mut self.storage, table_name, options),
            Request::Query(query) => query::execute_query(&mut self.storage, query),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rustdb_protocol::{
        AttributeMap, AttributeValue, ErrorKind, ExpressionContext, IndexKind, IndexProjection,
        KeyCondition, KeySchema, KeyType, QueryRequest, ReadOptions, Request, Response,
        ReturnValues, SecondaryIndexDefinition, Select, SortCondition, TableDefinition,
        UpdateItemRequest,
    };
    use rustdb_storage_memory::MemoryStorage;

    use super::*;

    #[test]
    fn table_lifecycle_behaves_like_tier1_dynamodb() {
        let mut engine = test_engine();
        let table = user_table_without_sort();

        assert!(matches!(
            engine.execute(Request::CreateTable(table.clone())),
            Response::TableDescription(created) if created.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::CreateTable(table)),
            Response::Error(error) if error.kind == ErrorKind::ResourceInUseException
        ));
        assert_eq!(
            engine.execute(Request::ListTables),
            Response::TableNames(vec!["Users".to_string()])
        );
        assert!(matches!(
            engine.execute(Request::DescribeTable {
                table_name: "Users".to_string()
            }),
            Response::TableDescription(described) if described.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::DeleteTable {
                table_name: "Users".to_string()
            }),
            Response::TableDescription(deleted) if deleted.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::DescribeTable {
                table_name: "Users".to_string()
            }),
            Response::Error(error) if error.kind == ErrorKind::ResourceNotFoundException
        ));
    }

    #[test]
    fn put_get_delete_scan_and_query_round_trip() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let user = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
            ("visits", AttributeValue::N("3".to_string())),
            (
                "tags",
                AttributeValue::Ss(vec!["math".to_string(), "math".to_string()]),
            ),
        ]);

        assert_eq!(engine.execute(put_request("Users", user)), Response::Empty);

        let key = item([("pk", AttributeValue::S("user#1".to_string()))]);
        let Response::Item(Some(stored)) = engine.execute(Request::GetItem {
            table_name: "Users".to_string(),
            key: key.clone(),
        }) else {
            panic!("expected stored item");
        };
        assert_eq!(stored["name"], AttributeValue::S("Ada".to_string()));
        assert_eq!(stored["tags"], AttributeValue::Ss(vec!["math".to_string()]));

        assert_eq!(
            engine.execute(Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions::default(),
            }),
            read_items(vec![stored.clone()])
        );

        assert_eq!(
            engine.execute(Request::Query(QueryRequest {
                table_name: "Users".to_string(),
                key_condition: KeyCondition {
                    partition_key: "pk".to_string(),
                    partition_value: AttributeValue::S("user#1".to_string()),
                    sort_key: None,
                    sort_condition: None,
                },
                scan_index_forward: true,
                options: ReadOptions::default(),
            })),
            read_items(vec![stored.clone()])
        );

        assert!(matches!(
            engine.execute(delete_request("Users", key.clone())),
            Response::Empty
        ));
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key,
            }),
            Response::Item(None)
        );
    }

    #[test]
    fn key_and_item_validation_rejects_invalid_requests() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([("pk", AttributeValue::S("user#1".to_string()))])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("Missing sort key")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::N("1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("wrong AttributeValue type")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("bad_set", AttributeValue::Ss(Vec::new())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("sets must not be empty")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("bad_number", AttributeValue::N("NaN".to_string())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("Invalid number")
        ));

        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("extra", AttributeValue::S("x".to_string())),
                ]),
            }),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("unexpected key attribute")
        ));
    }

    #[test]
    fn conditional_put_and_delete_use_existing_item_state() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let user = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
        ]);
        assert_eq!(
            engine.execute(Request::PutItem {
                table_name: "Users".to_string(),
                item: user.clone(),
                condition: Some("attribute_not_exists(pk)".to_string()),
                expression: ExpressionContext::default(),
                return_values: ReturnValues::None,
            }),
            Response::Empty
        );

        assert!(matches!(
            engine.execute(Request::PutItem {
                table_name: "Users".to_string(),
                item: user,
                condition: Some("attribute_not_exists(pk)".to_string()),
                expression: ExpressionContext::default(),
                return_values: ReturnValues::None,
            }),
            Response::Error(error) if error.kind == ErrorKind::ConditionalCheckFailedException
        ));

        let mut expression = ExpressionContext::default();
        expression
            .names
            .insert("#name".to_string(), "name".to_string());
        expression
            .values
            .insert(":name".to_string(), AttributeValue::S("Ada".to_string()));
        assert!(matches!(
            engine.execute(Request::DeleteItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                condition: Some("#name = :name".to_string()),
                expression,
                return_values: ReturnValues::AllOld,
            }),
            Response::Attributes(Some(old)) if old["name"] == AttributeValue::S("Ada".to_string())
        ));
    }

    #[test]
    fn update_item_applies_expressions_and_return_values() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("visits", AttributeValue::N("2".to_string())),
                ("roles", AttributeValue::Ss(vec!["admin".to_string()])),
                (
                    "old_roles",
                    AttributeValue::Ss(vec!["old".to_string(), "keep".to_string()]),
                ),
                ("stale", AttributeValue::S("remove me".to_string())),
            ]),
        ));

        let mut expression = ExpressionContext::default();
        expression
            .values
            .insert(":inc".to_string(), AttributeValue::N("3".to_string()));
        expression
            .values
            .insert(":zero".to_string(), AttributeValue::N("0".to_string()));
        expression
            .values
            .insert(":city".to_string(), AttributeValue::S("Paris".to_string()));
        expression.values.insert(
            ":new_roles".to_string(),
            AttributeValue::Ss(vec!["writer".to_string(), "admin".to_string()]),
        );
        expression.values.insert(
            ":remove_roles".to_string(),
            AttributeValue::Ss(vec!["old".to_string()]),
        );

        let Response::Attributes(Some(updated)) = engine.execute(Request::UpdateItem(
            UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                update_expression: "SET visits = visits + :inc, created = if_not_exists(created, :zero) + :inc, profile.city = if_not_exists(profile.city, :city) REMOVE stale ADD roles :new_roles DELETE old_roles :remove_roles".to_string(),
                condition: Some("attribute_exists(pk)".to_string()),
                expression,
                return_values: ReturnValues::UpdatedNew,
            },
        )) else {
            panic!("expected updated attributes");
        };
        assert_eq!(updated["visits"], AttributeValue::N("5".to_string()));
        assert_eq!(updated["created"], AttributeValue::N("3".to_string()));
        assert!(updated.contains_key("profile"));
        assert!(updated.contains_key("roles"));
        assert!(updated.contains_key("old_roles"));
        assert!(!updated.contains_key("stale"));

        let Response::Item(Some(stored)) = engine.execute(Request::GetItem {
            table_name: "Users".to_string(),
            key: item([("pk", AttributeValue::S("user#1".to_string()))]),
        }) else {
            panic!("expected stored item");
        };
        assert_eq!(stored["visits"], AttributeValue::N("5".to_string()));
        assert_eq!(stored["created"], AttributeValue::N("3".to_string()));
        assert_eq!(
            stored["roles"],
            AttributeValue::Ss(vec!["admin".to_string(), "writer".to_string()])
        );
        assert_eq!(
            stored["old_roles"],
            AttributeValue::Ss(vec!["keep".to_string()])
        );
        assert!(!stored.contains_key("stale"));
    }

    #[test]
    fn update_item_rejects_key_mutations() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let mut expression = ExpressionContext::default();
        expression.values.insert(
            ":other".to_string(),
            AttributeValue::S("user#2".to_string()),
        );
        assert!(matches!(
            engine.execute(Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                update_expression: "SET pk = :other".to_string(),
                condition: None,
                expression,
                return_values: ReturnValues::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("cannot modify key")
        ));
    }

    #[test]
    fn query_supports_sort_key_prefix_range_and_reverse_order() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        for sk in ["order#1", "order#2", "profile"] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S(sk.to_string())),
                ]),
            ));
        }

        let Response::Read(result) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("sk".to_string()),
                sort_condition: Some(SortCondition::BeginsWith(AttributeValue::S(
                    "order#".to_string(),
                ))),
            },
            scan_index_forward: false,
            options: ReadOptions::default(),
        })) else {
            panic!("expected query items");
        };
        let items = result.items;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["sk"], AttributeValue::S("order#2".to_string()));
        assert_eq!(items[1]["sk"], AttributeValue::S("order#1".to_string()));

        let Response::Read(result) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("sk".to_string()),
                sort_condition: Some(SortCondition::Between {
                    lower: AttributeValue::S("order#1".to_string()),
                    upper: AttributeValue::S("order#9".to_string()),
                }),
            },
            scan_index_forward: true,
            options: ReadOptions::default(),
        })) else {
            panic!("expected query items");
        };
        assert_eq!(result.items.len(), 2);
    }

    #[test]
    fn scan_supports_limit_exclusive_start_key_projection_and_count_select() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        for (sk, name) in [("a", "Ada"), ("b", "Byron"), ("c", "Curry")] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S(sk.to_string())),
                    ("name", AttributeValue::S(name.to_string())),
                    ("hidden", AttributeValue::S("secret".to_string())),
                ]),
            ));
        }

        let Response::Read(first_page) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                limit: Some(2),
                projection: Some(vec!["pk".to_string(), "name".to_string()]),
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected scan page");
        };
        assert_eq!(first_page.count, 2);
        assert_eq!(first_page.scanned_count, 2);
        assert_eq!(first_page.items.len(), 2);
        assert!(first_page.items[0].contains_key("pk"));
        assert!(first_page.items[0].contains_key("name"));
        assert!(!first_page.items[0].contains_key("hidden"));
        assert!(first_page.last_evaluated_key.is_some());

        let Response::Read(second_page) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                exclusive_start_key: first_page.last_evaluated_key,
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected second scan page");
        };
        assert_eq!(second_page.count, 1);
        assert_eq!(second_page.last_evaluated_key, None);

        let Response::Read(count_only) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                select: Select::Count,
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected count scan");
        };
        assert_eq!(count_only.count, 3);
        assert_eq!(count_only.scanned_count, 3);
        assert!(count_only.items.is_empty());
    }

    #[test]
    fn query_pagination_uses_canonical_numeric_sort_key_ordering() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_numeric_sort()));

        for sk in ["10", "2", "1"] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::N(sk.to_string())),
                ]),
            ));
        }

        let Response::Read(first_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                limit: Some(2),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected query page");
        };
        assert_eq!(
            first_page.items[0]["sk"],
            AttributeValue::N("1".to_string())
        );
        assert_eq!(
            first_page.items[1]["sk"],
            AttributeValue::N("2".to_string())
        );
        assert!(first_page.last_evaluated_key.is_some());

        let Response::Read(second_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                exclusive_start_key: first_page.last_evaluated_key,
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected second query page");
        };
        assert_eq!(
            second_page.items[0]["sk"],
            AttributeValue::N("10".to_string())
        );
        assert_eq!(second_page.last_evaluated_key, None);
    }

    #[test]
    fn secondary_indexes_track_put_update_delete_and_lsi_queries() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_secondary_indexes()));

        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("sk", AttributeValue::S("profile".to_string())),
                ("email", AttributeValue::S("ada@example.com".to_string())),
                ("created", AttributeValue::N("1".to_string())),
                ("status", AttributeValue::S("active".to_string())),
                ("name", AttributeValue::S("Ada".to_string())),
                ("hidden", AttributeValue::S("secret".to_string())),
            ]),
        ));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#2".to_string())),
                ("sk", AttributeValue::S("profile".to_string())),
                ("email", AttributeValue::S("ada@example.com".to_string())),
                ("created", AttributeValue::N("2".to_string())),
                ("status", AttributeValue::S("active".to_string())),
                ("name", AttributeValue::S("Ada Clone".to_string())),
            ]),
        ));

        let Response::Read(gsi_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "email".to_string(),
                partition_value: AttributeValue::S("ada@example.com".to_string()),
                sort_key: Some("created".to_string()),
                sort_condition: Some(SortCondition::Between {
                    lower: AttributeValue::N("0".to_string()),
                    upper: AttributeValue::N("9".to_string()),
                }),
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some("GsiEmailCreated".to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected GSI query page");
        };
        assert_eq!(gsi_page.count, 2);
        assert_eq!(
            gsi_page.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );
        assert_eq!(
            gsi_page.items[0]["name"],
            AttributeValue::S("Ada".to_string())
        );
        assert!(!gsi_page.items[0].contains_key("status"));
        assert!(!gsi_page.items[0].contains_key("hidden"));

        let mut expression = ExpressionContext::default();
        expression.values.insert(
            ":email".to_string(),
            AttributeValue::S("ada+new@example.com".to_string()),
        );
        assert_eq!(
            engine.execute(Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ]),
                update_expression: "SET email = :email".to_string(),
                condition: None,
                expression,
                return_values: ReturnValues::None,
            })),
            Response::Empty
        );

        let old_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada@example.com".to_string()),
        );
        assert_eq!(old_email.items.len(), 1);
        assert_eq!(
            old_email.items[0]["pk"],
            AttributeValue::S("user#2".to_string())
        );

        let new_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada+new@example.com".to_string()),
        );
        assert_eq!(new_email.items.len(), 1);
        assert_eq!(
            new_email.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );

        assert_eq!(
            engine.execute(delete_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#2".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ])
            )),
            Response::Empty
        );
        let old_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada@example.com".to_string()),
        );
        assert_eq!(old_email.items.len(), 0);

        let Response::Read(lsi_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("status".to_string()),
                sort_condition: Some(SortCondition::Equal(AttributeValue::S(
                    "active".to_string(),
                ))),
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some("LsiStatus".to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected LSI query page");
        };
        assert_eq!(lsi_page.items.len(), 1);
        assert_eq!(
            lsi_page.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );
    }

    fn test_engine() -> Engine<MemoryStorage> {
        Engine::new(MemoryStorage::new())
    }

    fn user_table_without_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
        )
    }

    fn user_table_with_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::S),
            },
        )
    }

    fn user_table_with_numeric_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::N),
            },
        )
    }

    fn user_table_with_secondary_indexes() -> TableDefinition {
        let mut table = TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::S),
            },
        );
        table.global_secondary_indexes = vec![SecondaryIndexDefinition {
            name: "GsiEmailCreated".to_string(),
            kind: IndexKind::Global,
            key_schema: KeySchema {
                partition_key: "email".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("created".to_string()),
                sort_key_type: Some(KeyType::N),
            },
            projection: IndexProjection::Include(vec!["name".to_string()]),
        }];
        table.local_secondary_indexes = vec![SecondaryIndexDefinition {
            name: "LsiStatus".to_string(),
            kind: IndexKind::Local,
            key_schema: KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("status".to_string()),
                sort_key_type: Some(KeyType::S),
            },
            projection: IndexProjection::All,
        }];
        table
    }

    fn item(values: impl IntoIterator<Item = (&'static str, AttributeValue)>) -> AttributeMap {
        values
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect::<BTreeMap<_, _>>()
    }

    fn put_request(table_name: &str, item: AttributeMap) -> Request {
        Request::PutItem {
            table_name: table_name.to_string(),
            item,
            condition: None,
            expression: ExpressionContext::default(),
            return_values: ReturnValues::None,
        }
    }

    fn delete_request(table_name: &str, key: AttributeMap) -> Request {
        Request::DeleteItem {
            table_name: table_name.to_string(),
            key,
            condition: None,
            expression: ExpressionContext::default(),
            return_values: ReturnValues::None,
        }
    }

    fn query_index_partition(
        engine: &mut Engine<MemoryStorage>,
        index_name: &str,
        partition_key: &str,
        partition_value: AttributeValue,
    ) -> rustdb_protocol::ReadResult {
        let Response::Read(page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: partition_key.to_string(),
                partition_value,
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some(index_name.to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected index query page");
        };
        page
    }

    fn read_items(items: Vec<AttributeMap>) -> Response {
        Response::Read(rustdb_protocol::ReadResult {
            count: items.len(),
            scanned_count: items.len(),
            items,
            last_evaluated_key: None,
            select: Select::AllAttributes,
        })
    }
}
