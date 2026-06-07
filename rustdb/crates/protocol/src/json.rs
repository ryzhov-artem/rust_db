use std::collections::BTreeMap;

use base64::Engine;
use serde::de::DeserializeOwned;
use serde::de::Error as DeError;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::AttributeValue;

const BASE64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

impl Serialize for AttributeValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Self::S(value) => map.serialize_entry("S", value)?,
            Self::N(value) => map.serialize_entry("N", value)?,
            Self::B(value) => map.serialize_entry("B", &BASE64.encode(value))?,
            Self::Bool(value) => map.serialize_entry("BOOL", value)?,
            Self::Null => map.serialize_entry("NULL", &true)?,
            Self::M(value) => map.serialize_entry("M", value)?,
            Self::L(value) => map.serialize_entry("L", value)?,
            Self::Ss(value) => map.serialize_entry("SS", value)?,
            Self::Ns(value) => map.serialize_entry("NS", value)?,
            Self::Bs(value) => {
                let encoded = value
                    .iter()
                    .map(|bytes| BASE64.encode(bytes))
                    .collect::<Vec<_>>();
                map.serialize_entry("BS", &encoded)?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for AttributeValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = BTreeMap::<String, serde_json::Value>::deserialize(deserializer)?;
        if raw.len() != 1 {
            return Err(D::Error::custom(
                "DynamoDB AttributeValue must contain exactly one type key",
            ));
        }

        let (kind, value) = raw.into_iter().next().expect("len checked");
        match kind.as_str() {
            "S" => Ok(Self::S(from_value(value)?)),
            "N" => Ok(Self::N(from_value(value)?)),
            "B" => {
                let encoded: String = from_value(value)?;
                let bytes = BASE64.decode(encoded).map_err(D::Error::custom)?;
                Ok(Self::B(bytes))
            }
            "BOOL" => Ok(Self::Bool(from_value(value)?)),
            "NULL" => {
                let is_null: bool = from_value(value)?;
                if is_null {
                    Ok(Self::Null)
                } else {
                    Err(D::Error::custom("DynamoDB NULL attribute must be true"))
                }
            }
            "M" => Ok(Self::M(from_value(value)?)),
            "L" => Ok(Self::L(from_value(value)?)),
            "SS" => Ok(Self::Ss(from_value(value)?)),
            "NS" => Ok(Self::Ns(from_value(value)?)),
            "BS" => {
                let encoded: Vec<String> = from_value(value)?;
                let mut values = Vec::with_capacity(encoded.len());
                for item in encoded {
                    values.push(BASE64.decode(item).map_err(D::Error::custom)?);
                }
                Ok(Self::Bs(values))
            }
            other => Err(D::Error::custom(format!(
                "unknown DynamoDB AttributeValue type key: {other}"
            ))),
        }
    }
}

fn from_value<T, E>(value: serde_json::Value) -> Result<T, E>
where
    T: DeserializeOwned,
    E: DeError,
{
    serde_json::from_value(value).map_err(E::custom)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn serializes_all_attribute_value_shapes() {
        let value = AttributeValue::M(BTreeMap::from([
            ("s".to_string(), AttributeValue::S("hello".to_string())),
            ("n".to_string(), AttributeValue::N("12.5".to_string())),
            ("b".to_string(), AttributeValue::B(vec![1, 2, 3])),
            ("bool".to_string(), AttributeValue::Bool(true)),
            ("null".to_string(), AttributeValue::Null),
            (
                "list".to_string(),
                AttributeValue::L(vec![AttributeValue::S("x".to_string())]),
            ),
            (
                "sets".to_string(),
                AttributeValue::M(BTreeMap::from([
                    (
                        "ss".to_string(),
                        AttributeValue::Ss(vec!["a".to_string(), "b".to_string()]),
                    ),
                    (
                        "ns".to_string(),
                        AttributeValue::Ns(vec!["1".to_string(), "2".to_string()]),
                    ),
                    (
                        "bs".to_string(),
                        AttributeValue::Bs(vec![vec![1, 2, 3], vec![4, 5]]),
                    ),
                ])),
            ),
        ]));

        let encoded = serde_json::to_value(&value).unwrap();
        assert_eq!(encoded["M"]["b"], json!({ "B": "AQID" }));
        assert_eq!(
            encoded["M"]["sets"]["M"]["bs"],
            json!({ "BS": ["AQID", "BAU="] })
        );

        let decoded: AttributeValue = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn base64_binary_attribute_round_trips() {
        let value = AttributeValue::B(vec![0, 1, 2, 255]);
        let encoded = serde_json::to_value(&value).unwrap();
        assert_eq!(encoded, json!({ "B": "AAEC/w==" }));
        let decoded: AttributeValue = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, value);

        let value = AttributeValue::Bs(vec![vec![0, 255], vec![1, 2, 3]]);
        let encoded = serde_json::to_value(&value).unwrap();
        assert_eq!(encoded, json!({ "BS": ["AP8=", "AQID"] }));
        let decoded: AttributeValue = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn rejects_invalid_attribute_value_shape() {
        let err = serde_json::from_value::<AttributeValue>(json!({
            "S": "x",
            "N": "1"
        }))
        .unwrap_err();
        assert!(err.to_string().contains("exactly one type key"));
    }

    #[test]
    fn rejects_false_null_marker() {
        let err = serde_json::from_value::<AttributeValue>(json!({ "NULL": false })).unwrap_err();
        assert!(err.to_string().contains("must be true"));
    }
}
