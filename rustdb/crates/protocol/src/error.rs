use std::error::Error;
use std::fmt;

use crate::AttributeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorKind {
    ValidationException,
    ResourceNotFoundException,
    ResourceInUseException,
    ConditionalCheckFailedException,
    TransactionCanceledException,
    SerializationException,
    UnknownOperationException,
    InternalServerError,
}

impl ErrorKind {
    pub fn aws_name(&self) -> &'static str {
        match self {
            Self::ValidationException => "ValidationException",
            Self::ResourceNotFoundException => "ResourceNotFoundException",
            Self::ResourceInUseException => "ResourceInUseException",
            Self::ConditionalCheckFailedException => "ConditionalCheckFailedException",
            Self::TransactionCanceledException => "TransactionCanceledException",
            Self::SerializationException => "SerializationException",
            Self::UnknownOperationException => "UnknownOperationException",
            Self::InternalServerError => "InternalServerError",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancellationReason {
    pub code: String,
    pub message: Option<String>,
    pub item: Option<AttributeMap>,
}

impl CancellationReason {
    pub fn none() -> Self {
        Self {
            code: "None".to_string(),
            message: None,
            item: None,
        }
    }

    pub fn conditional_check_failed(message: impl Into<String>) -> Self {
        Self {
            code: "ConditionalCheckFailed".to_string(),
            message: Some(message.into()),
            item: None,
        }
    }

    pub fn validation_error(message: impl Into<String>) -> Self {
        Self {
            code: "ValidationError".to_string(),
            message: Some(message.into()),
            item: None,
        }
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        let mut value = serde_json::Map::new();
        value.insert("Code".to_string(), serde_json::json!(self.code));
        if let Some(message) = &self.message {
            value.insert("Message".to_string(), serde_json::json!(message));
        }
        if let Some(item) = &self.item {
            value.insert("Item".to_string(), serde_json::json!(item));
        }
        serde_json::Value::Object(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError {
    pub kind: ErrorKind,
    pub message: String,
    pub cancellation_reasons: Option<Vec<CancellationReason>>,
}

impl ProtocolError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            cancellation_reasons: None,
        }
    }

    pub fn transaction_canceled(reasons: Vec<CancellationReason>) -> Self {
        Self {
            kind: ErrorKind::TransactionCanceledException,
            message: "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed, ValidationError]".to_string(),
            cancellation_reasons: Some(reasons),
        }
    }

    pub fn status_code(&self) -> u16 {
        match self.kind {
            ErrorKind::InternalServerError => 500,
            _ => 400,
        }
    }

    pub fn aws_type(&self) -> String {
        format!("com.amazon.coral.service#{}", self.kind.aws_name())
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        let mut value = serde_json::json!({
            "__type": self.aws_type(),
            "message": self.message,
        });
        if let (Some(reasons), Some(object)) = (&self.cancellation_reasons, value.as_object_mut()) {
            object.insert(
                "CancellationReasons".to_string(),
                serde_json::Value::Array(
                    reasons
                        .iter()
                        .map(CancellationReason::to_json_value)
                        .collect(),
                ),
            );
        }
        value
    }

    pub fn to_json_string(&self) -> String {
        self.to_json_value().to_string()
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.kind.aws_name(), self.message)
    }
}

impl Error for ProtocolError {}
