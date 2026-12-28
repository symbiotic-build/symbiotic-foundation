//! Engine-independent authorization identity, capabilities, and approval records.
//! Canonical tokens contain 1..=128 tenant or 1..=256 other printable ASCII bytes,
//! without whitespace, controls, `/`, or `\`. Excluding these bytes prevents separators and
//! whitespace/control injection; filesystem consumers must guard standalone `.` and `..` components.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

use serde::{Deserialize, Deserializer, Serialize};
use std::{collections::BTreeSet, num::NonZeroU64};

/// Failure of an authorization value or approval check. Messages contain no input values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthzError {
    /// An identifier is empty, too long, or contains a forbidden character.
    #[error("invalid identifier")]
    InvalidIdentifier,
    /// Caller or approver principal has the wrong kind.
    #[error("invalid principal kind")]
    InvalidPrincipal,
    /// Capability vocabulary version is unsupported.
    #[error("unsupported capability vocabulary version")]
    UnsupportedVersion,
    /// Grant revision must be positive or cannot advance.
    #[error("invalid grant revision")]
    InvalidRevision,
    /// Approval issuance and expiry must form a positive ordered window.
    #[error("invalid approval expiry")]
    InvalidExpiry,
    /// Approval scope or minimum revision does not match.
    #[error("approval scope mismatch")]
    ApprovalMismatch,
    /// Approval has not yet become active.
    #[error("approval not yet active")]
    ApprovalNotYetActive,
    /// Approval has expired.
    #[error("approval expired")]
    ApprovalExpired,
}

/// Accept 1..=maximum printable ASCII bytes except whitespace, `/`, and `\`.
fn valid_identifier(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'/' && b != b'\\')
}

macro_rules! identifier {
    ($name:ident, $maximum:expr) => {
        #[doc = concat!("Validated ", stringify!($name), " token: 1..=", $maximum,
            " printable ASCII bytes excluding whitespace, `/`, and `\\`; filesystem consumers must guard standalone `.` and `..` components.")]
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Validate and own an identifier.
            pub fn new(value: impl Into<String>) -> Result<Self, AuthzError> {
                let value = value.into();
                if !valid_identifier(&value, $maximum) {
                    return Err(AuthzError::InvalidIdentifier);
                }
                Ok(Self(value))
            }

            /// Return the validated text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl std::str::FromStr for $name {
            type Err = AuthzError;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::new(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = AuthzError;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                Self::new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

identifier!(TenantId, 128);
identifier!(Identifier, 256);

/// Deployment environment associated with an authenticated caller or approval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    /// Development environment.
    Development,
    /// Staging environment.
    Staging,
    /// Production environment.
    Production,
}

/// Authenticated principal kind and identifier.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "id",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Principal {
    /// Human user.
    User(Identifier),
    /// Delegated agent.
    Agent(Identifier),
    /// Service identity.
    Service(Identifier),
    /// Provider identity.
    Provider(Identifier),
    /// System identity.
    System(Identifier),
}

/// Authentication context supplied by the trusted caller boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerOrigin {
    /// Deployment environment.
    pub environment: Environment,
    /// Authentication mechanism.
    pub auth_mode: Identifier,
    /// Assurance level.
    pub assurance: Identifier,
    /// Optional issuing authority.
    pub issuer: Option<Identifier>,
}

/// Validate a caller identity token boundary.
///
/// Trust boundary: `VerifiedCaller::new` validates structure (non-agent `user`,
/// agent-only `agent`), NOT cryptographic authentication. Authentication must be
/// performed by the trusted boundary before constructing `VerifiedCaller`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct VerifiedCaller {
    tenant: TenantId,
    user: Principal,
    agent: Option<Principal>,
    groups: BTreeSet<Identifier>,
    origin: CallerOrigin,
}

impl VerifiedCaller {
    /// Construct a caller with a non-agent user and an optional agent principal.
    pub fn new(
        tenant: TenantId,
        user: Principal,
        agent: Option<Principal>,
        groups: BTreeSet<Identifier>,
        origin: CallerOrigin,
    ) -> Result<Self, AuthzError> {
        if matches!(user, Principal::Agent(_))
            || agent
                .as_ref()
                .is_some_and(|value| !matches!(value, Principal::Agent(_)))
        {
            return Err(AuthzError::InvalidPrincipal);
        }
        Ok(Self {
            tenant,
            user,
            agent,
            groups,
            origin,
        })
    }

    /// Tenant namespace.
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }
    /// Authenticated non-agent user.
    pub fn user(&self) -> &Principal {
        &self.user
    }
    /// Optional delegated agent.
    pub fn agent(&self) -> Option<&Principal> {
        self.agent.as_ref()
    }
    /// Groups valid for this invocation.
    pub fn groups(&self) -> &BTreeSet<Identifier> {
        &self.groups
    }
    /// Authentication origin.
    pub fn origin(&self) -> &CallerOrigin {
        &self.origin
    }
}

impl<'de> Deserialize<'de> for VerifiedCaller {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            tenant: TenantId,
            user: Principal,
            agent: Option<Principal>,
            groups: BTreeSet<Identifier>,
            origin: CallerOrigin,
        }
        let wire = Wire::deserialize(deserializer)?;
        Self::new(wire.tenant, wire.user, wire.agent, wire.groups, wire.origin)
            .map_err(serde::de::Error::custom)
    }
}

/// Current closed capability vocabulary version.
pub const CAPABILITY_VOCABULARY_VERSION: u16 = 1;

/// Closed authorization capability vocabulary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// Read memory.
    MemoryRead,
    /// Write memory.
    MemoryWrite,
    /// Search memory.
    MemorySearch,
    /// Erase memory.
    MemoryErase,
    /// Administer memory.
    MemoryAdmin,
    /// Invoke a model.
    ModelInvoke,
    /// Send through a broker.
    BrokerEgress,
    /// Dispatch a tool.
    ToolDispatch,
    /// Launch a sandbox.
    SandboxLaunch,
    /// Control a service.
    ServiceControl,
    /// Verify a release.
    ReleaseVerify,
    /// Export a backup.
    BackupExport,
    /// Restore a backup.
    BackupRestore,
    /// Load a credential slot.
    LoadCredentialSlot,
    /// Add an egress host.
    NewEgressHost,
    /// Expand capabilities.
    CapabilityExpansion,
    /// Rotate a secret.
    SecretRotation,
}

impl Capability {
    /// Whether this capability requires a scoped approval.
    pub fn requires_approval(&self) -> bool {
        matches!(
            self,
            Self::LoadCredentialSlot
                | Self::NewEgressHost
                | Self::CapabilityExpansion
                | Self::SecretRotation
        )
    }
}

/// Versioned set of capabilities.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CapabilitySet {
    version: u16,
    capabilities: BTreeSet<Capability>,
}

impl CapabilitySet {
    /// Construct a set for the current vocabulary.
    pub fn new(version: u16, capabilities: BTreeSet<Capability>) -> Result<Self, AuthzError> {
        if version != CAPABILITY_VOCABULARY_VERSION {
            return Err(AuthzError::UnsupportedVersion);
        }
        Ok(Self {
            version,
            capabilities,
        })
    }
    /// Vocabulary version.
    pub fn version(&self) -> u16 {
        self.version
    }
    /// Capabilities in canonical order.
    pub fn capabilities(&self) -> &BTreeSet<Capability> {
        &self.capabilities
    }
}

impl<'de> Deserialize<'de> for CapabilitySet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            version: u16,
            capabilities: BTreeSet<Capability>,
        }
        let wire = Wire::deserialize(deserializer)?;
        Self::new(wire.version, wire.capabilities).map_err(serde::de::Error::custom)
    }
}

/// Positive, ordered revision of the authorization grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct GrantRevision(NonZeroU64);

impl GrantRevision {
    /// Construct a positive revision.
    pub fn new(value: u64) -> Result<Self, AuthzError> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or(AuthzError::InvalidRevision)
    }
    /// Return the revision number.
    pub fn get(self) -> u64 {
        self.0.get()
    }
    /// Advance without wrapping.
    pub fn next(self) -> Result<Self, AuthzError> {
        self.get()
            .checked_add(1)
            .ok_or(AuthzError::InvalidRevision)
            .and_then(Self::new)
    }
}

impl<'de> Deserialize<'de> for GrantRevision {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(u64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Privileged operation covered by an approval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivilegedAction {
    /// Load a credential slot.
    LoadCredentialSlot,
    /// Add an egress host.
    NewEgressHost,
    /// Expand capabilities.
    CapabilityExpansion,
    /// Rotate a secret.
    SecretRotation,
}

/// Scoped, expiring approval issued by a human user.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Approval {
    id: Identifier,
    tenant: TenantId,
    environment: Environment,
    approved_by: Principal,
    action: PrivilegedAction,
    target: Identifier,
    grant_revision: GrantRevision,
    issued_at_unix_secs: NonZeroU64,
    expires_at_unix_secs: NonZeroU64,
}

impl Approval {
    /// Construct a human approval with a positive, ordered issuance window.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: Identifier,
        tenant: TenantId,
        environment: Environment,
        approved_by: Principal,
        action: PrivilegedAction,
        target: Identifier,
        grant_revision: GrantRevision,
        issued_at_unix_secs: u64,
        expires_at_unix_secs: u64,
    ) -> Result<Self, AuthzError> {
        if !matches!(approved_by, Principal::User(_)) {
            return Err(AuthzError::InvalidPrincipal);
        }
        let issued_at_unix_secs =
            NonZeroU64::new(issued_at_unix_secs).ok_or(AuthzError::InvalidExpiry)?;
        let expires_at_unix_secs =
            NonZeroU64::new(expires_at_unix_secs).ok_or(AuthzError::InvalidExpiry)?;
        if issued_at_unix_secs >= expires_at_unix_secs {
            return Err(AuthzError::InvalidExpiry);
        }
        Ok(Self {
            id,
            tenant,
            environment,
            approved_by,
            action,
            target,
            grant_revision,
            issued_at_unix_secs,
            expires_at_unix_secs,
        })
    }

    /// Check scope, minimum grant revision, and the half-open issuance window.
    pub fn verify(
        &self,
        tenant: &TenantId,
        environment: Environment,
        action: PrivilegedAction,
        target: &Identifier,
        min_revision: GrantRevision,
        now_unix_secs: u64,
    ) -> Result<(), AuthzError> {
        if &self.tenant != tenant
            || self.environment != environment
            || self.action != action
            || &self.target != target
            || self.grant_revision < min_revision
        {
            return Err(AuthzError::ApprovalMismatch);
        }
        if now_unix_secs < self.issued_at_unix_secs.get() {
            return Err(AuthzError::ApprovalNotYetActive);
        }
        if now_unix_secs >= self.expires_at_unix_secs.get() {
            return Err(AuthzError::ApprovalExpired);
        }
        Ok(())
    }
    /// Approval identifier.
    pub fn id(&self) -> &Identifier {
        &self.id
    }
    /// Approved tenant.
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }
    /// Approved environment.
    pub fn environment(&self) -> Environment {
        self.environment
    }
    /// Human approver.
    pub fn approved_by(&self) -> &Principal {
        &self.approved_by
    }
    /// Approved operation.
    pub fn action(&self) -> PrivilegedAction {
        self.action
    }
    /// Approved target.
    pub fn target(&self) -> &Identifier {
        &self.target
    }
    /// Grant revision covered by the approval.
    pub fn grant_revision(&self) -> GrantRevision {
        self.grant_revision
    }
    /// Issuance as Unix seconds.
    pub fn issued_at_unix_secs(&self) -> u64 {
        self.issued_at_unix_secs.get()
    }
    /// Expiry as Unix seconds.
    pub fn expires_at_unix_secs(&self) -> u64 {
        self.expires_at_unix_secs.get()
    }
}

impl<'de> Deserialize<'de> for Approval {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            id: Identifier,
            tenant: TenantId,
            environment: Environment,
            approved_by: Principal,
            action: PrivilegedAction,
            target: Identifier,
            grant_revision: GrantRevision,
            issued_at_unix_secs: u64,
            expires_at_unix_secs: u64,
        }
        let wire = Wire::deserialize(deserializer)?;
        Self::new(
            wire.id,
            wire.tenant,
            wire.environment,
            wire.approved_by,
            wire.action,
            wire.target,
            wire.grant_revision,
            wire.issued_at_unix_secs,
            wire.expires_at_unix_secs,
        )
        .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn id(value: &str) -> Identifier {
        Identifier::new(value).unwrap()
    }
    fn user() -> Principal {
        Principal::User(id("person"))
    }
    fn origin() -> CallerOrigin {
        CallerOrigin {
            environment: Environment::Staging,
            auth_mode: id("signed"),
            assurance: id("high"),
            issuer: None,
        }
    }

    #[test]
    fn identifiers_reject_invalid_construction_and_decoding() {
        for value in ["", "a b", "a/b", "a\\b", "a\0b", "a\nb", "a\u{2003}b"] {
            assert!(Identifier::new(value).is_err());
            assert!(TenantId::new(value).is_err());
            assert!(serde_json::from_value::<Identifier>(json!(value)).is_err());
            assert!(serde_json::from_value::<TenantId>(json!(value)).is_err());
        }
        let non_ascii = "t\u{00e9}nant";
        assert!(Identifier::new(non_ascii).is_err() && TenantId::new(non_ascii).is_err());
        assert!(serde_json::from_value::<Identifier>(json!(non_ascii)).is_err());
        assert!(serde_json::from_value::<TenantId>(json!(non_ascii)).is_err());
        assert!(TenantId::new("t".repeat(129)).is_err());
        assert!(Identifier::new("i".repeat(257)).is_err());
        assert_eq!(serde_json::to_value(id("ok")).unwrap(), json!("ok"));
    }

    #[test]
    fn caller_roundtrips_and_rejects_invalid_kinds_and_fields() {
        let caller = VerifiedCaller::new(
            TenantId::new("tenant").unwrap(),
            user(),
            Some(Principal::Agent(id("agent"))),
            BTreeSet::from([id("group")]),
            origin(),
        )
        .unwrap();
        let value = serde_json::to_value(&caller).unwrap();
        assert_eq!(
            serde_json::from_value::<VerifiedCaller>(value.clone()).unwrap(),
            caller
        );
        let mut invalid = value.clone();
        invalid["user"]["kind"] = json!("agent");
        assert!(serde_json::from_value::<VerifiedCaller>(invalid).is_err());
        let mut invalid = value.clone();
        invalid["agent"]["kind"] = json!("service");
        assert!(serde_json::from_value::<VerifiedCaller>(invalid).is_err());
        let mut invalid = value.clone();
        invalid["extra"] = json!(1);
        assert!(serde_json::from_value::<VerifiedCaller>(invalid).is_err());
        let mut invalid = value;
        invalid["origin"]["extra"] = json!(1);
        assert!(serde_json::from_value::<VerifiedCaller>(invalid).is_err());
        assert!(
            VerifiedCaller::new(
                TenantId::new("tenant").unwrap(),
                Principal::Agent(id("agent")),
                None,
                BTreeSet::new(),
                origin()
            )
            .is_err()
        );
        assert!(
            VerifiedCaller::new(
                TenantId::new("tenant").unwrap(),
                user(),
                Some(user()),
                BTreeSet::new(),
                origin()
            )
            .is_err()
        );
    }

    #[test]
    fn capability_set_is_closed_and_versioned() {
        let set = CapabilitySet::new(
            1,
            BTreeSet::from([Capability::MemoryRead, Capability::SecretRotation]),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_value::<CapabilitySet>(serde_json::to_value(&set).unwrap()).unwrap(),
            set
        );
        assert!(CapabilitySet::new(2, BTreeSet::new()).is_err());
        assert!(
            serde_json::from_value::<CapabilitySet>(json!({"version": 2, "capabilities": []}))
                .is_err()
        );
        assert!(
            serde_json::from_value::<CapabilitySet>(
                json!({"version": 1, "capabilities": ["unknown"]})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<CapabilitySet>(
                json!({"version": 1, "capabilities": [], "extra": 1})
            )
            .is_err()
        );
        assert!(Capability::SecretRotation.requires_approval());
        assert!(!Capability::MemoryRead.requires_approval());
    }

    #[test]
    fn revisions_are_positive_and_ordered() {
        assert!(GrantRevision::new(0).is_err());
        assert!(serde_json::from_value::<GrantRevision>(json!(0)).is_err());
        let revision = GrantRevision::new(3).unwrap();
        assert_eq!(revision.next().unwrap().get(), 4);
        assert_eq!(
            serde_json::from_value::<GrantRevision>(json!(3)).unwrap(),
            revision
        );
        assert!(GrantRevision::new(u64::MAX).unwrap().next().is_err());
    }

    #[test]
    fn approval_rejects_invalid_scope_revision_and_expiry() {
        let tenant = TenantId::new("tenant").unwrap();
        let action = PrivilegedAction::SecretRotation;
        let target = id("slot");
        let revision = GrantRevision::new(3).unwrap();
        let approval = Approval::new(
            id("approval"),
            tenant.clone(),
            Environment::Staging,
            user(),
            action,
            target.clone(),
            revision,
            10,
            100,
        )
        .unwrap();
        let value: Value = serde_json::to_value(&approval).unwrap();
        assert_eq!(
            serde_json::from_value::<Approval>(value.clone()).unwrap(),
            approval
        );
        assert_eq!(approval.issued_at_unix_secs(), 10);
        for (now, expected) in [
            (9, Err(AuthzError::ApprovalNotYetActive)),
            (10, Ok(())),
            (99, Ok(())),
            (100, Err(AuthzError::ApprovalExpired)),
        ] {
            assert_eq!(
                approval.verify(
                    &tenant,
                    Environment::Staging,
                    action,
                    &target,
                    revision,
                    now
                ),
                expected
            );
        }
        assert_eq!(
            approval.verify(
                &TenantId::new("other").unwrap(),
                Environment::Staging,
                action,
                &target,
                revision,
                1
            ),
            Err(AuthzError::ApprovalMismatch)
        );
        assert_eq!(
            approval.verify(
                &tenant,
                Environment::Production,
                action,
                &target,
                revision,
                1
            ),
            Err(AuthzError::ApprovalMismatch)
        );
        assert_eq!(
            approval.verify(
                &tenant,
                Environment::Staging,
                action,
                &target,
                revision.next().unwrap(),
                1
            ),
            Err(AuthzError::ApprovalMismatch)
        );
        assert_eq!(
            approval.verify(
                &tenant,
                Environment::Staging,
                PrivilegedAction::NewEgressHost,
                &target,
                revision,
                10
            ),
            Err(AuthzError::ApprovalMismatch)
        );
        assert_eq!(
            approval.verify(
                &tenant,
                Environment::Staging,
                action,
                &id("other-target"),
                revision,
                10
            ),
            Err(AuthzError::ApprovalMismatch)
        );
        assert_eq!(approval.expires_at_unix_secs(), 100);
        let agent = Principal::Agent(id("worker"));
        let groups = BTreeSet::from([id("ops")]);
        let caller = VerifiedCaller::new(
            tenant.clone(),
            user(),
            Some(agent.clone()),
            groups.clone(),
            CallerOrigin {
                environment: Environment::Staging,
                auth_mode: id("oidc"),
                assurance: id("strong"),
                issuer: None,
            },
        )
        .unwrap();
        assert_eq!(caller.agent(), Some(&agent));
        assert_eq!(caller.groups(), &groups);
        let caps = BTreeSet::from([Capability::MemoryRead, Capability::MemoryWrite]);
        let set = CapabilitySet::new(CAPABILITY_VOCABULARY_VERSION, caps.clone()).unwrap();
        assert_eq!(set.version(), CAPABILITY_VOCABULARY_VERSION);
        assert_eq!(set.capabilities(), &caps);
        assert!(
            Approval::new(
                id("approval"),
                tenant.clone(),
                Environment::Staging,
                Principal::Agent(id("agent")),
                action,
                target.clone(),
                revision,
                10,
                100
            )
            .is_err()
        );
        let window = |issued, expires| {
            Approval::new(
                id("approval"),
                tenant.clone(),
                Environment::Staging,
                user(),
                action,
                target.clone(),
                revision,
                issued,
                expires,
            )
        };
        for (issued, expires) in [(0, 100), (100, 100), (101, 100)] {
            assert_eq!(window(issued, expires), Err(AuthzError::InvalidExpiry));
        }
        for (field, replacement) in [
            ("approved_by", json!({"kind": "agent", "id": "agent"})),
            ("issued_at_unix_secs", json!(0)),
            ("issued_at_unix_secs", json!(100)),
            ("expires_at_unix_secs", json!(10)),
            ("expires_at_unix_secs", json!(0)),
            ("grant_revision", json!(0)),
            ("extra", json!(1)),
        ] {
            let mut invalid = value.clone();
            invalid[field] = replacement;
            assert!(serde_json::from_value::<Approval>(invalid).is_err());
        }
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(512))]

            #[test]
            fn valid_identifier_matches_exact_ascii_contract(s in ".*", max_len in 0usize..=300) {
                let expected = !s.is_empty()
                    && s.len() <= max_len
                    && s.bytes().all(|b| b.is_ascii_graphic() && b != b'/' && b != b'\\');
                prop_assert_eq!(valid_identifier(&s, max_len), expected);
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn prove_grant_revision_next_no_wrap() {
        let raw: u64 = kani::any();
        let Ok(rev) = GrantRevision::new(raw) else {
            kani::assert(raw == 0, "only zero rejected by GrantRevision::new");
            return;
        };
        match rev.next() {
            Ok(next) => {
                kani::assert(raw < u64::MAX, "u64::MAX must never advance");
                kani::assert(next.get() == raw + 1, "next must increment by exactly 1");
            }
            Err(AuthzError::InvalidRevision) => {
                kani::assert(raw == u64::MAX, "only u64::MAX may refuse next");
            }
            Err(_) => kani::assert(false, "unexpected error variant"),
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn prove_half_open_expiry_window_exact() {
        let tenant = TenantId("t".into());
        let target = Identifier("s".into());
        let rev = GrantRevision(NonZeroU64::new(1).unwrap());
        let issued: u64 = kani::any();
        let expires: u64 = kani::any();
        let now: u64 = kani::any();
        kani::assume(issued > 0 && expires > issued);
        let approval = Approval::new(
            Identifier("a".into()),
            tenant.clone(),
            Environment::Production,
            Principal::User(Identifier("u".into())),
            PrivilegedAction::SecretRotation,
            target.clone(),
            rev,
            issued,
            expires,
        )
        .unwrap();
        let res = approval.verify(
            &tenant,
            Environment::Production,
            PrivilegedAction::SecretRotation,
            &target,
            rev,
            now,
        );
        if now < issued {
            kani::assert(
                matches!(res, Err(AuthzError::ApprovalNotYetActive)),
                "now < issued must return ApprovalNotYetActive",
            );
        } else if now >= expires {
            kani::assert(
                matches!(res, Err(AuthzError::ApprovalExpired)),
                "now >= expires must return ApprovalExpired",
            );
        } else {
            kani::assert(res.is_ok(), "issued <= now < expires must verify ok");
        }
    }
}
