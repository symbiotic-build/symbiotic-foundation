//! Typed admission for an authenticated model invocation.
use symbiotic_authz::{
    Approval, CAPABILITY_VOCABULARY_VERSION, Capability, CapabilitySet, Environment, GrantRevision,
    Identifier, PrivilegedAction, TenantId, VerifiedCaller,
};

/// Closed admission reason. Messages never contain caller, scope, or approval values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthzDenial {
    /// The caller belongs to another tenant.
    TenantMismatch,
    /// The caller environment differs from the requested environment.
    EnvironmentMismatch,
    /// Production invocation is refused by policy.
    ProductionRefused,
    /// The grant vocabulary is unsupported.
    UnsupportedCapabilityVersion,
    /// The required capability is absent.
    MissingCapability,
    /// A privileged capability lacks approval context.
    ApprovalRequired,
    /// The approval failed scope, revision, or time validation.
    InvalidApproval,
    /// The model binding lacks a valid identity.
    InvalidBindingIdentity,
}
impl std::fmt::Display for AuthzDenial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TenantMismatch => "tenant mismatch",
            Self::EnvironmentMismatch => "environment mismatch",
            Self::ProductionRefused => "production refused",
            Self::UnsupportedCapabilityVersion => "unsupported capability version",
            Self::MissingCapability => "missing capability",
            Self::ApprovalRequired => "approval required",
            Self::InvalidApproval => "invalid approval",
            Self::InvalidBindingIdentity => "invalid binding identity",
        })
    }
}
impl std::error::Error for AuthzDenial {}

/// Trusted caller and grant context for one invocation.
#[derive(Clone, Copy)]
pub struct InvocationAuthorization<'a> {
    /// Caller authenticated at the gateway boundary.
    pub caller: &'a VerifiedCaller,
    /// Versioned capabilities granted to the caller.
    pub granted: &'a CapabilitySet,
    /// Capability this operation needs.
    pub required: Capability,
    /// Environment selected for this invocation.
    pub expected_environment: Environment,
    /// Tenant selected for this invocation.
    pub expected_tenant: &'a TenantId,
    /// Refuse production on either side of the boundary.
    pub refuse_production: bool,
    /// Optional scoped approval for privileged capabilities.
    pub approval: Option<&'a Approval>,
    /// Optional approval target.
    pub approval_target: Option<&'a Identifier>,
    /// Optional minimum grant revision.
    pub min_revision: Option<GrantRevision>,
    /// Trusted current Unix time.
    pub now_unix_secs: u64,
}

/// Check environment, tenant, capability, and any required approval in order.
pub fn authorize_invocation(req: InvocationAuthorization<'_>) -> Result<(), AuthzDenial> {
    if req.refuse_production
        && (req.expected_environment == Environment::Production
            || req.caller.origin().environment == Environment::Production)
    {
        return Err(AuthzDenial::ProductionRefused);
    }
    if req.caller.origin().environment != req.expected_environment {
        return Err(AuthzDenial::EnvironmentMismatch);
    }
    if req.caller.tenant() != req.expected_tenant {
        return Err(AuthzDenial::TenantMismatch);
    }
    if req.granted.version() != CAPABILITY_VOCABULARY_VERSION {
        return Err(AuthzDenial::UnsupportedCapabilityVersion);
    }
    if !req.granted.capabilities().contains(&req.required) {
        return Err(AuthzDenial::MissingCapability);
    }
    if req.required.requires_approval() {
        let action = match req.required {
            Capability::LoadCredentialSlot => PrivilegedAction::LoadCredentialSlot,
            Capability::NewEgressHost => PrivilegedAction::NewEgressHost,
            Capability::CapabilityExpansion => PrivilegedAction::CapabilityExpansion,
            Capability::SecretRotation => PrivilegedAction::SecretRotation,
            _ => return Err(AuthzDenial::MissingCapability),
        };
        let (Some(approval), Some(target), Some(min_revision)) =
            (req.approval, req.approval_target, req.min_revision)
        else {
            return Err(AuthzDenial::ApprovalRequired);
        };
        approval
            .verify(
                req.expected_tenant,
                req.expected_environment,
                action,
                target,
                min_revision,
                req.now_unix_secs,
            )
            .map_err(|_| AuthzDenial::InvalidApproval)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        ModelCapability, ModelIdentity, ModelProvider, ProviderAuthMode, ProviderClass,
        ProviderDescriptor,
    };
    use crate::{
        BindingIdentity, ChatProvider, ChatRequest, ChatResponse, ModelBinding, ModelError,
        Runtime, RuntimeConfig,
    };
    use std::{
        collections::BTreeSet,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    fn id(value: &str) -> Identifier {
        Identifier::new(value).unwrap()
    }
    fn tenant(value: &str) -> TenantId {
        TenantId::new(value).unwrap()
    }
    fn caller(tenant_id: TenantId, environment: Environment) -> VerifiedCaller {
        VerifiedCaller::new(
            tenant_id,
            symbiotic_authz::Principal::User(id("private-user")),
            None,
            BTreeSet::new(),
            symbiotic_authz::CallerOrigin {
                environment,
                auth_mode: id("session"),
                assurance: id("verified"),
                issuer: None,
            },
        )
        .unwrap()
    }
    fn grants(capability: Capability) -> CapabilitySet {
        CapabilitySet::new(CAPABILITY_VOCABULARY_VERSION, BTreeSet::from([capability])).unwrap()
    }
    fn request<'a>(
        caller: &'a VerifiedCaller,
        granted: &'a CapabilitySet,
        tenant: &'a TenantId,
        required: Capability,
    ) -> InvocationAuthorization<'a> {
        InvocationAuthorization {
            caller,
            granted,
            required,
            expected_environment: Environment::Staging,
            expected_tenant: tenant,
            refuse_production: true,
            approval: None,
            approval_target: None,
            min_revision: None,
            now_unix_secs: 15,
        }
    }

    #[test]
    fn admission_checks_scope_capability_and_approval() {
        let t = tenant("private-tenant");
        let other = tenant("other");
        let c = caller(t.clone(), Environment::Staging);
        let chat = grants(Capability::ModelInvoke);
        let base = request(&c, &chat, &t, Capability::ModelInvoke);
        assert_eq!(authorize_invocation(base), Ok(()));
        assert_eq!(
            authorize_invocation(request(&c, &chat, &other, Capability::ModelInvoke)),
            Err(AuthzDenial::TenantMismatch)
        );
        assert_eq!(
            authorize_invocation(InvocationAuthorization {
                expected_environment: Environment::Development,
                ..base
            }),
            Err(AuthzDenial::EnvironmentMismatch)
        );
        assert_eq!(
            authorize_invocation(InvocationAuthorization {
                expected_environment: Environment::Production,
                ..base
            }),
            Err(AuthzDenial::ProductionRefused)
        );
        let production = caller(t.clone(), Environment::Production);
        assert_eq!(
            authorize_invocation(request(&production, &chat, &t, Capability::ModelInvoke)),
            Err(AuthzDenial::ProductionRefused)
        );
        assert!(CapabilitySet::new(CAPABILITY_VOCABULARY_VERSION + 1, BTreeSet::new()).is_err());
        assert_eq!(
            authorize_invocation(request(&c, &chat, &t, Capability::MemoryRead)),
            Err(AuthzDenial::MissingCapability)
        );

        let privileged = grants(Capability::LoadCredentialSlot);
        let mut req = request(&c, &privileged, &t, Capability::LoadCredentialSlot);
        assert_eq!(
            authorize_invocation(req),
            Err(AuthzDenial::ApprovalRequired)
        );
        let target = id("slot");
        let revision = GrantRevision::new(2).unwrap();
        let approval = Approval::new(
            id("private-approval"),
            t.clone(),
            Environment::Staging,
            symbiotic_authz::Principal::User(id("approver")),
            PrivilegedAction::LoadCredentialSlot,
            target.clone(),
            revision,
            10,
            20,
        )
        .unwrap();
        req.approval = Some(&approval);
        req.approval_target = Some(&target);
        req.min_revision = Some(revision);
        assert_eq!(authorize_invocation(req), Ok(()));
        assert_eq!(
            authorize_invocation(InvocationAuthorization {
                now_unix_secs: 20,
                ..req
            }),
            Err(AuthzDenial::InvalidApproval)
        );
        let wrong = id("other-slot");
        assert_eq!(
            authorize_invocation(InvocationAuthorization {
                approval_target: Some(&wrong),
                ..req
            }),
            Err(AuthzDenial::InvalidApproval)
        );
        for denial in [
            AuthzDenial::TenantMismatch,
            AuthzDenial::EnvironmentMismatch,
            AuthzDenial::ProductionRefused,
            AuthzDenial::UnsupportedCapabilityVersion,
            AuthzDenial::MissingCapability,
            AuthzDenial::ApprovalRequired,
            AuthzDenial::InvalidApproval,
            AuthzDenial::InvalidBindingIdentity,
        ] {
            let message = denial.to_string();
            for value in [
                "private-tenant",
                "other-slot",
                "private-approval",
                "private-user",
            ] {
                assert!(!message.contains(value));
            }
        }
    }

    #[derive(Clone)]
    struct CountingProvider {
        descriptor: ProviderDescriptor,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl ModelProvider for CountingProvider {
        fn descriptor(&self) -> &ProviderDescriptor {
            &self.descriptor
        }
    }
    #[async_trait::async_trait]
    impl ChatProvider for CountingProvider {
        async fn chat(&self, _request: ChatRequest) -> Result<ChatResponse, ModelError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            panic!("denied invocation reached provider")
        }
    }
    #[tokio::test]
    async fn denied_chat_never_calls_provider() {
        let runtime = Runtime::open(RuntimeConfig::default()).unwrap();
        let t = tenant("private-tenant");
        let other = tenant("other");
        let c = caller(t.clone(), Environment::Staging);
        let chat = grants(Capability::ModelInvoke);
        let memory = grants(Capability::MemoryRead);
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = CountingProvider {
            descriptor: ProviderDescriptor {
                identity: ModelIdentity::new("chat", "test", "model"),
                provider_class: ProviderClass::Cloud,
                capabilities: vec![ModelCapability::Chat],
                auth_mode: ProviderAuthMode::None,
                metadata: serde_json::json!({}),
            },
            calls: calls.clone(),
        };
        let chat_request = ChatRequest {
            messages: vec![],
            max_output_tokens: Some(1),
            temperature: None,
            response_format: None,
            role_binding: None,
            source: None,
            metadata: serde_json::json!({}),
        };
        let binding = |tenant_name: &str| {
            ModelBinding::new(provider.clone()).with_identity(BindingIdentity::new(
                tenant_name,
                "provider",
                "1",
                "account",
            ))
        };
        let cases = [
            (
                request(&c, &chat, &other, Capability::ModelInvoke),
                binding("private-tenant"),
                AuthzDenial::TenantMismatch,
            ),
            (
                request(&c, &chat, &t, Capability::ModelInvoke),
                binding("other"),
                AuthzDenial::TenantMismatch,
            ),
            (
                request(&c, &memory, &t, Capability::MemoryRead),
                binding("private-tenant"),
                AuthzDenial::MissingCapability,
            ),
            (
                request(&c, &chat, &t, Capability::ModelInvoke),
                ModelBinding::new(provider.clone()),
                AuthzDenial::InvalidBindingIdentity,
            ),
        ];
        for (auth, binding, denial) in cases {
            let result = runtime
                .execute_chat_authorized(auth, binding, "invocation", chat_request.clone())
                .await;
            assert!(
                matches!(result, Err(crate::AuthorizedExecutionError::Denied(reason)) if reason == denial)
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
