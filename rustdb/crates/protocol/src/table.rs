use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyType {
    S,
    N,
    B,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeySchema {
    pub partition_key: String,
    pub partition_key_type: KeyType,
    pub sort_key: Option<String>,
    pub sort_key_type: Option<KeyType>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind {
    Global,
    Local,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexProjection {
    All,
    KeysOnly,
    Include(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecondaryIndexDefinition {
    pub name: String,
    pub kind: IndexKind,
    pub key_schema: KeySchema,
    pub projection: IndexProjection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TableStatus {
    Creating,
    Active,
    Deleting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDefinition {
    pub name: String,
    pub key_schema: KeySchema,
    pub global_secondary_indexes: Vec<SecondaryIndexDefinition>,
    pub local_secondary_indexes: Vec<SecondaryIndexDefinition>,
    pub status: TableStatus,
}

impl TableDefinition {
    pub fn active(name: impl Into<String>, key_schema: KeySchema) -> Self {
        Self {
            name: name.into(),
            key_schema,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            status: TableStatus::Active,
        }
    }

    pub fn secondary_index(&self, index_name: &str) -> Option<&SecondaryIndexDefinition> {
        self.global_secondary_indexes
            .iter()
            .chain(self.local_secondary_indexes.iter())
            .find(|index| index.name == index_name)
    }

    pub fn secondary_indexes(&self) -> impl Iterator<Item = &SecondaryIndexDefinition> {
        self.global_secondary_indexes
            .iter()
            .chain(self.local_secondary_indexes.iter())
    }
}
