#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyType {
    S,
    N,
    B,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySchema {
    pub partition_key: String,
    pub partition_key_type: KeyType,
    pub sort_key: Option<String>,
    pub sort_key_type: Option<KeyType>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableStatus {
    Creating,
    Active,
    Deleting,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDefinition {
    pub name: String,
    pub key_schema: KeySchema,
    pub status: TableStatus,
}

impl TableDefinition {
    pub fn active(name: impl Into<String>, key_schema: KeySchema) -> Self {
        Self {
            name: name.into(),
            key_schema,
            status: TableStatus::Active,
        }
    }
}
