use rustdb_protocol::{
    AttributeMap, ErrorKind, GetShardIteratorRequest, Key, KeySchema, ProtocolError, Response,
    ShardDescription, ShardIteratorType, StreamDescription, StreamEventName, StreamRecordsResult,
    StreamStatus, StreamSummary, StreamViewType, TableDefinition,
};
use rustdb_storage::{Storage, StreamRecordDraft};

pub(crate) const SHARD_ID: &str = "shard-000000000000";
const STREAM_LABEL: &str = "rustdb";
const ITERATOR_PREFIX: &str = "rustdb-iterator::";

pub(crate) fn list<S>(storage: &S, table_name: Option<String>) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    let table_names = storage.list_tables()?.output;
    let streams = table_names
        .into_iter()
        .filter(|name| table_name.as_ref().is_none_or(|filter| filter == name))
        .map(|table_name| StreamSummary {
            stream_arn: stream_arn(&table_name),
            stream_label: STREAM_LABEL.to_string(),
            table_name,
        })
        .collect();
    Ok(Response::StreamList(streams))
}

pub(crate) fn describe<S>(storage: &S, stream_arn: String) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    let table_name = table_from_stream_arn(&stream_arn)?;
    storage.table_metadata(&table_name)?;
    Ok(Response::StreamDescription(StreamDescription {
        stream_arn,
        table_name,
        stream_label: STREAM_LABEL.to_string(),
        stream_status: StreamStatus::Enabled,
        stream_view_type: StreamViewType::NewAndOldImages,
        shards: vec![ShardDescription {
            shard_id: SHARD_ID.to_string(),
            starting_sequence_number: "1".to_string(),
            ending_sequence_number: None,
        }],
    }))
}

pub(crate) fn shard_iterator<S>(
    storage: &S,
    request: GetShardIteratorRequest,
) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    if request.shard_id != SHARD_ID {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unknown shard id: {}", request.shard_id),
        ));
    }
    let table_name = table_from_stream_arn(&request.stream_arn)?;
    storage.table_metadata(&table_name)?;
    let records = storage.stream_records(&table_name)?.output;

    let position = match request.shard_iterator_type {
        ShardIteratorType::TrimHorizon => 0,
        ShardIteratorType::Latest => records.len(),
        ShardIteratorType::AtSequenceNumber => {
            let sequence = parse_sequence(request.sequence_number.as_deref())?;
            position_for_sequence(&records, sequence, false)
        }
        ShardIteratorType::AfterSequenceNumber => {
            let sequence = parse_sequence(request.sequence_number.as_deref())?;
            position_for_sequence(&records, sequence, true)
        }
    };

    Ok(Response::ShardIterator(format_iterator(
        &request.stream_arn,
        position,
    )))
}

pub(crate) fn records<S>(
    storage: &S,
    shard_iterator: String,
    limit: Option<usize>,
) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    let (stream_arn, position) = parse_iterator(&shard_iterator)?;
    let table_name = table_from_stream_arn(&stream_arn)?;
    let records = storage.stream_records(&table_name)?.output;
    let limit = limit.unwrap_or(100).min(1000);
    let page = records
        .into_iter()
        .skip(position)
        .take(limit)
        .collect::<Vec<_>>();
    let next_position = position + page.len();
    Ok(Response::StreamRecords(StreamRecordsResult {
        records: page,
        next_shard_iterator: format_iterator(&stream_arn, next_position),
    }))
}

pub(crate) fn record_change<S>(
    storage: &mut S,
    table_name: &str,
    definition: &TableDefinition,
    key: &Key,
    old_image: Option<AttributeMap>,
    new_image: Option<AttributeMap>,
) -> Result<(), ProtocolError>
where
    S: Storage,
{
    let Some(event_name) = event_name(old_image.as_ref(), new_image.as_ref()) else {
        return Ok(());
    };
    storage
        .append_stream_record(StreamRecordDraft {
            event_name,
            table_name: table_name.to_string(),
            keys: key_to_map(&definition.key_schema, key),
            old_image,
            new_image,
        })
        .map(|_| ())
}

pub(crate) fn stream_arn(table_name: &str) -> String {
    format!("arn:aws:dynamodb:local:000000000000:table/{table_name}/stream/{STREAM_LABEL}")
}

fn table_from_stream_arn(stream_arn: &str) -> Result<String, ProtocolError> {
    let marker = ":table/";
    let start = stream_arn.find(marker).ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid StreamArn: {stream_arn}"),
        )
    })? + marker.len();
    let rest = &stream_arn[start..];
    let end = rest.find("/stream/").ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid StreamArn: {stream_arn}"),
        )
    })?;
    Ok(rest[..end].to_string())
}

fn format_iterator(stream_arn: &str, position: usize) -> String {
    format!("{ITERATOR_PREFIX}{stream_arn}::{position}")
}

fn parse_iterator(value: &str) -> Result<(String, usize), ProtocolError> {
    let value = value.strip_prefix(ITERATOR_PREFIX).ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            "Invalid ShardIterator token",
        )
    })?;
    let (stream_arn, position) = value.rsplit_once("::").ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            "Invalid ShardIterator token",
        )
    })?;
    let position = position.parse::<usize>().map_err(|_| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            "Invalid ShardIterator position",
        )
    })?;
    Ok((stream_arn.to_string(), position))
}

fn parse_sequence(value: Option<&str>) -> Result<u64, ProtocolError> {
    let value = value.ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            "SequenceNumber is required for this ShardIteratorType",
        )
    })?;
    value
        .parse::<u64>()
        .map_err(|_| ProtocolError::new(ErrorKind::ValidationException, "Invalid SequenceNumber"))
}

fn position_for_sequence(
    records: &[rustdb_protocol::StreamRecord],
    sequence: u64,
    after: bool,
) -> usize {
    records
        .iter()
        .position(|record| {
            record.sequence_number.parse::<u64>().is_ok_and(|value| {
                if after {
                    value > sequence
                } else {
                    value >= sequence
                }
            })
        })
        .unwrap_or(records.len())
}

fn event_name(
    old_image: Option<&AttributeMap>,
    new_image: Option<&AttributeMap>,
) -> Option<StreamEventName> {
    match (old_image, new_image) {
        (None, Some(_)) => Some(StreamEventName::Insert),
        (Some(_), Some(_)) => Some(StreamEventName::Modify),
        (Some(_), None) => Some(StreamEventName::Remove),
        (None, None) => None,
    }
}

fn key_to_map(schema: &KeySchema, key: &Key) -> AttributeMap {
    let mut value = AttributeMap::new();
    value.insert(schema.partition_key.clone(), key.partition.clone());
    if let (Some(sort_key), Some(sort_value)) = (&schema.sort_key, &key.sort) {
        value.insert(sort_key.clone(), sort_value.clone());
    }
    value
}
