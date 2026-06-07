#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorKind {
    ValidationException,
    ResourceNotFoundException,
    ResourceInUseException,
    ConditionalCheckFailedException,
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
            Self::SerializationException => "SerializationException",
            Self::UnknownOperationException => "UnknownOperationException",
            Self::InternalServerError => "InternalServerError",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError {
    pub kind: ErrorKind,
    pub message: String,
}

impl ProtocolError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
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
        serde_json::json!({
            "__type": self.aws_type(),
            "message": self.message,
        })
    }

    pub fn to_json_string(&self) -> String {
        self.to_json_value().to_string()
    }
}
