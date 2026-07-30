use rustdb_protocol::{
    AttributeValue, ErrorKind, ProtocolError, Response, TimeToLiveDescription, TimeToLiveStatus,
    UpdateTimeToLiveRequest,
};
use rustdb_storage::{Storage, TtlConfig};

use crate::streams;
use crate::validation::validate_put_item;

pub(crate) fn update<S>(
    storage: &mut S,
    request: UpdateTimeToLiveRequest,
) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    storage.table_metadata(&request.table_name)?;
    if request.attribute_name.trim().is_empty() {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "TimeToLiveSpecification.AttributeName must not be empty",
        ));
    }
    let description = TimeToLiveDescription {
        table_name: request.table_name.clone(),
        attribute_name: Some(request.attribute_name.clone()),
        status: if request.enabled {
            TimeToLiveStatus::Enabled
        } else {
            TimeToLiveStatus::Disabled
        },
    };
    storage.set_ttl_config(
        &request.table_name,
        TtlConfig {
            attribute_name: request.attribute_name,
            enabled: request.enabled,
        },
    )?;
    Ok(Response::TimeToLiveDescription(description))
}

pub(crate) fn describe<S>(storage: &S, table_name: String) -> Result<Response, ProtocolError>
where
    S: Storage,
{
    storage.table_metadata(&table_name)?;
    let description = match storage.ttl_config(&table_name)?.output {
        Some(config) => TimeToLiveDescription {
            table_name,
            attribute_name: Some(config.attribute_name),
            status: if config.enabled {
                TimeToLiveStatus::Enabled
            } else {
                TimeToLiveStatus::Disabled
            },
        },
        None => TimeToLiveDescription {
            table_name,
            attribute_name: None,
            status: TimeToLiveStatus::Disabled,
        },
    };
    Ok(Response::TimeToLiveDescription(description))
}

pub(crate) fn sweep<S>(storage: &mut S, now_epoch_seconds: i64) -> Result<usize, ProtocolError>
where
    S: Storage,
{
    let table_names = storage.list_tables()?.output;
    let mut expired = Vec::new();

    for table_name in table_names {
        let Some(config) = storage
            .ttl_config(&table_name)?
            .output
            .filter(|config| config.enabled)
        else {
            continue;
        };
        let definition = storage.table_metadata(&table_name)?.output;
        let page = storage.scan(&table_name, None, None, None)?.output;
        for item in page.items {
            if expires_at(&item.get(&config.attribute_name), now_epoch_seconds) {
                let (key, _) = validate_put_item(&definition, item.clone())?;
                expired.push((table_name.clone(), definition.clone(), key, item));
            }
        }
    }

    for (table_name, definition, key, old_image) in &expired {
        storage.delete_item(table_name, key)?;
        streams::record_change(
            storage,
            table_name,
            definition,
            key,
            Some(old_image.clone()),
            None,
        )?;
    }

    Ok(expired.len())
}

fn expires_at(value: &Option<&AttributeValue>, now_epoch_seconds: i64) -> bool {
    match value {
        Some(AttributeValue::N(value)) => value
            .parse::<i64>()
            .is_ok_and(|expires_at| expires_at <= now_epoch_seconds),
        _ => false,
    }
}
