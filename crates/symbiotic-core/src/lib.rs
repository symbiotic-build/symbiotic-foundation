//! Tiny shared vocabulary for foundation crates.
//!
//! Keep this crate deliberately small. It should contain stable identifiers and
//! policy labels that generic crates need to agree on, not product behavior.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "logging")]
pub mod logging;

pub mod decision;
pub mod event;
pub mod retry;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// ISO 8601 UTC timestamp as the source wrote it, for example
/// `2026-10-31T20:56:19Z`. Contract types carry it unparsed, so it has no
/// ordering: string order is not time order when precision differs.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Timestamp(pub String);

/// Stable campaign identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct CampaignId(pub String);

/// Stable identifier for a correlated invocation trace.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TraceId(pub String);

impl TraceId {
    /// Generate a fresh random trace identifier.
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }
}

impl Default for TraceId {
    fn default() -> Self {
        Self::new()
    }
}

/// Stable identifier for a logical work queue.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueueId(pub String);

impl QueueId {
    /// Wrap a queue identifier string.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Stable identifier for one durable queue item.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueueItemId(pub String);

impl QueueItemId {
    /// Generate a fresh random queue item identifier.
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }
}

impl Default for QueueItemId {
    fn default() -> Self {
        Self::new()
    }
}

/// Operation name executed through a queue or model provider.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Operation(pub String);

impl Operation {
    /// Wrap an operation name.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Logical role binding linking a caller to a model configuration.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoleBinding(pub String);

impl RoleBinding {
    /// Wrap a role binding name.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Caller-supplied label identifying what triggered an invocation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InvocationSource(pub String);

impl InvocationSource {
    /// Wrap an invocation source label.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Coarse model capability tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelTier {
    /// Low-latency tier for lightweight tasks.
    Fast,
    /// General-purpose tier balancing speed and quality.
    Balanced,
    /// Highest-reasoning tier for complex tasks.
    Deep,
}

/// Upstream model provider or operator identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Operator(pub String);

impl Operator {
    /// Wrap an operator identifier.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Concrete model name within an operator.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ModelName(pub String);

impl ModelName {
    /// Wrap a model name.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Triple identifying a model operation, operator, and model name.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelIdentity {
    /// Operation executed by the model.
    pub operation: Operation,
    /// Operator serving the model.
    pub operator: Operator,
    /// Model identifier served by the operator.
    pub model: ModelName,
}

impl ModelIdentity {
    /// Construct a model identity triple.
    pub fn new(
        operation: impl Into<String>,
        operator: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            operation: Operation::new(operation),
            operator: Operator::new(operator),
            model: ModelName::new(model),
        }
    }

    /// Derive the shared queue identifier (`operation:operator:model`).
    pub fn queue_id(&self) -> QueueId {
        QueueId(format!(
            "{}:{}:{}",
            self.operation.0, self.operator.0, self.model.0
        ))
    }
}

/// Tenant namespace of a configured provider.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TenantId(pub String);
/// Provider principal whose data grants are owned by Memory.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProviderPrincipalId(pub String);
/// Opaque configuration generation; changing it invalidates result reuse.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConfigurationRevision(pub String);
/// Concrete provider account, distinct from the model name or secret value.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AccountId(pub String);
/// Explicit key for pooling account execution limits, including across tenants.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AccountSharingKey(pub String);
impl AccountSharingKey {
    /// Name an explicit quota pool, including across tenants when configured.
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }
}
/// Required identity of a runtime binding. Contains references, never secrets.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingIdentity {
    /// Tenant owning this binding.
    pub tenant: TenantId,
    /// Provider principal whose input grants Memory checks.
    pub provider: ProviderPrincipalId,
    /// Configuration generation used for result reuse.
    pub revision: ConfigurationRevision,
    /// Concrete provider account within the tenant.
    pub account: AccountId,
}
impl BindingIdentity {
    /// Construct a binding identity; runtime validation refuses empty components.
    pub fn new(
        tenant: impl Into<String>,
        provider: impl Into<String>,
        revision: impl Into<String>,
        account: impl Into<String>,
    ) -> Self {
        Self {
            tenant: TenantId(tenant.into()),
            provider: ProviderPrincipalId(provider.into()),
            revision: ConfigurationRevision(revision.into()),
            account: AccountId(account.into()),
        }
    }
    /// Whether every required identity component is nonempty.
    pub fn is_valid(&self) -> bool {
        [
            &self.tenant.0,
            &self.provider.0,
            &self.revision.0,
            &self.account.0,
        ]
        .iter()
        .all(|s| !s.trim().is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_identity_derives_shared_queue_id() {
        let identity = ModelIdentity::new("chat", "deepseek", "deepseek-v4-pro");

        assert_eq!(identity.queue_id().0, "chat:deepseek:deepseek-v4-pro");
    }
}

mod diagnostics;
pub use diagnostics::{DiagnosticCode, FailureClass};
