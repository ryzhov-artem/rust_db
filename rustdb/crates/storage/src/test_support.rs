use std::collections::BTreeMap;

use rustdb_protocol::{
    AttributeMap, AttributeValue, IndexKind, IndexProjection, Key, KeySchema, KeyType,
    SecondaryIndexDefinition, StreamEventName, TableDefinition,
};

use crate::{SortKeyCondition, Storage, StreamRecordDraft, TtlConfig};

pub fn run_storage_contract<S>(storage: &mut S)
where
    S: Storage,
{
    table_lifecycle(storage);
    item_round_trip_and_pagination(storage);
    secondary_indexes_follow_writes(storage);
    runtime_state_follows_tables(storage);
}

fn table_lifecycle<S>(storage: &mut S)
where
    S: Storage,
{
    let table = table_with_sort("Lifecycle");
    storage.create_table(table.clone()).unwrap();
    assert!(storage.create_table(table.clone()).is_err());
    assert_eq!(
        storage.table_metadata("Lifecycle").unwrap().output,
        table.clone()
    );
    assert_eq!(storage.list_tables().unwrap().output, vec!["Lifecycle"]);
    assert_eq!(storage.delete_table("Lifecycle").unwrap().output, table);
    assert!(storage.table_metadata("Lifecycle").is_err());
}

fn item_round_trip_and_pagination<S>(storage: &mut S)
where
    S: Storage,
{
    storage.create_table(table_with_sort("Items")).unwrap();

    for (sk, name) in [("10", "ten"), ("2", "two"), ("1", "one")] {
        let item = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("sk", AttributeValue::N(sk.to_string())),
            ("name", AttributeValue::S(name.to_string())),
        ]);
        storage
            .put_item(
                "Items",
                Key::new(item["pk"].clone(), Some(item["sk"].clone())),
                item,
            )
            .unwrap();
    }

    let key = Key::new(
        AttributeValue::S("user#1".to_string()),
        Some(AttributeValue::N("2".to_string())),
    );
    let fetched = storage.get_item("Items", &key).unwrap().output.unwrap();
    assert_eq!(fetched["name"], AttributeValue::S("two".to_string()));

    let equivalent_key = Key::new(
        AttributeValue::S("user#1".to_string()),
        Some(AttributeValue::N("1e1".to_string())),
    );
    let fetched = storage
        .get_item("Items", &equivalent_key)
        .unwrap()
        .output
        .unwrap();
    assert_eq!(fetched["name"], AttributeValue::S("ten".to_string()));

    let page = storage.scan("Items", None, None, Some(2)).unwrap().output;
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.scanned_count, 2);
    assert!(page.last_evaluated_key.is_some());
    let start = page
        .last_evaluated_key
        .as_ref()
        .map(|key| Key::new(key["pk"].clone(), key.get("sk").cloned()));
    let second = storage
        .scan("Items", None, start.as_ref(), None)
        .unwrap()
        .output;
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.last_evaluated_key, None);

    let queried = storage
        .query(
            "Items",
            None,
            &AttributeValue::S("user#1".to_string()),
            None,
            true,
            None,
            None,
        )
        .unwrap()
        .output;
    assert_eq!(queried.items[0]["sk"], AttributeValue::N("1".to_string()));
    assert_eq!(queried.items[1]["sk"], AttributeValue::N("2".to_string()));
    assert_eq!(queried.items[2]["sk"], AttributeValue::N("10".to_string()));

    let range = storage
        .query(
            "Items",
            None,
            &AttributeValue::S("user#1".to_string()),
            Some(&SortKeyCondition::Between {
                lower: AttributeValue::N("2".to_string()),
                upper: AttributeValue::N("10".to_string()),
            }),
            true,
            None,
            None,
        )
        .unwrap()
        .output;
    assert_eq!(range.items.len(), 2);

    let deleted = storage.delete_item("Items", &key).unwrap().output.unwrap();
    assert_eq!(deleted["name"], AttributeValue::S("two".to_string()));
    assert_eq!(storage.get_item("Items", &key).unwrap().output, None);
}

fn secondary_indexes_follow_writes<S>(storage: &mut S)
where
    S: Storage,
{
    storage.create_table(table_with_index("Indexed")).unwrap();

    for (pk, email, created, name) in [
        ("user#1", "ada@example.com", "1", "Ada"),
        ("user#2", "ada@example.com", "2", "Ada Clone"),
        ("user#3", "other@example.com", "1", "Other"),
    ] {
        let item = item([
            ("pk", AttributeValue::S(pk.to_string())),
            ("sk", AttributeValue::S("profile".to_string())),
            ("email", AttributeValue::S(email.to_string())),
            ("created", AttributeValue::N(created.to_string())),
            ("name", AttributeValue::S(name.to_string())),
            ("hidden", AttributeValue::S("secret".to_string())),
        ]);
        storage
            .put_item(
                "Indexed",
                Key::new(item["pk"].clone(), Some(item["sk"].clone())),
                item,
            )
            .unwrap();
    }

    let page = storage
        .query(
            "Indexed",
            Some("ByEmail"),
            &AttributeValue::S("ada@example.com".to_string()),
            Some(&SortKeyCondition::Between {
                lower: AttributeValue::N("0".to_string()),
                upper: AttributeValue::N("9".to_string()),
            }),
            true,
            None,
            None,
        )
        .unwrap()
        .output;
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0]["pk"], AttributeValue::S("user#1".to_string()));
    assert_eq!(page.items[0]["name"], AttributeValue::S("Ada".to_string()));
    assert!(!page.items[0].contains_key("hidden"));

    let key = Key::new(
        AttributeValue::S("user#1".to_string()),
        Some(AttributeValue::S("profile".to_string())),
    );
    let replacement = item([
        ("pk", AttributeValue::S("user#1".to_string())),
        ("sk", AttributeValue::S("profile".to_string())),
        (
            "email",
            AttributeValue::S("ada+new@example.com".to_string()),
        ),
        ("created", AttributeValue::N("3".to_string())),
        ("name", AttributeValue::S("Ada".to_string())),
    ]);
    storage
        .put_item("Indexed", key.clone(), replacement)
        .unwrap();

    let old_email = storage
        .query(
            "Indexed",
            Some("ByEmail"),
            &AttributeValue::S("ada@example.com".to_string()),
            None,
            true,
            None,
            None,
        )
        .unwrap()
        .output;
    assert_eq!(old_email.items.len(), 1);
    assert_eq!(
        old_email.items[0]["pk"],
        AttributeValue::S("user#2".to_string())
    );

    storage.delete_item("Indexed", &key).unwrap();
    let new_email = storage
        .query(
            "Indexed",
            Some("ByEmail"),
            &AttributeValue::S("ada+new@example.com".to_string()),
            None,
            true,
            None,
            None,
        )
        .unwrap()
        .output;
    assert_eq!(new_email.items.len(), 0);
}

fn runtime_state_follows_tables<S>(storage: &mut S)
where
    S: Storage,
{
    storage.create_table(table_with_sort("Runtime")).unwrap();
    storage
        .set_ttl_config(
            "Runtime",
            TtlConfig {
                attribute_name: "expires_at".to_string(),
                enabled: true,
            },
        )
        .unwrap();
    assert_eq!(
        storage.ttl_config("Runtime").unwrap().output,
        Some(TtlConfig {
            attribute_name: "expires_at".to_string(),
            enabled: true,
        })
    );

    let keys = item([
        ("pk", AttributeValue::S("user#1".to_string())),
        ("sk", AttributeValue::N("1".to_string())),
    ]);
    storage
        .append_stream_record(StreamRecordDraft {
            event_name: StreamEventName::Insert,
            table_name: "Runtime".to_string(),
            keys,
            old_image: None,
            new_image: Some(item([("name", AttributeValue::S("Ada".to_string()))])),
        })
        .unwrap();
    let records = storage.stream_records("Runtime").unwrap().output;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].sequence_number, "1");

    storage.delete_table("Runtime").unwrap();
    assert!(storage.ttl_config("Runtime").is_err());
    assert!(storage.stream_records("Runtime").is_err());
}

fn table_with_sort(name: &str) -> TableDefinition {
    TableDefinition::active(
        name,
        KeySchema {
            partition_key: "pk".to_string(),
            partition_key_type: KeyType::S,
            sort_key: Some("sk".to_string()),
            sort_key_type: Some(KeyType::N),
        },
    )
}

fn table_with_index(name: &str) -> TableDefinition {
    let mut table = TableDefinition::active(
        name,
        KeySchema {
            partition_key: "pk".to_string(),
            partition_key_type: KeyType::S,
            sort_key: Some("sk".to_string()),
            sort_key_type: Some(KeyType::S),
        },
    );
    table.global_secondary_indexes = vec![SecondaryIndexDefinition {
        name: "ByEmail".to_string(),
        kind: IndexKind::Global,
        key_schema: KeySchema {
            partition_key: "email".to_string(),
            partition_key_type: KeyType::S,
            sort_key: Some("created".to_string()),
            sort_key_type: Some(KeyType::N),
        },
        projection: IndexProjection::Include(vec!["name".to_string()]),
    }];
    table
}

fn item(values: impl IntoIterator<Item = (&'static str, AttributeValue)>) -> AttributeMap {
    values
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect::<BTreeMap<_, _>>()
}
