//! Client identity types for lease ownership.

/// Identifies who is making a request, used for lease ownership tracking.
///
/// In Quark, both CLI clients and workers can act as clients:
/// - CLI clients upload/download user files
/// - Workers act as clients during shuffle, replication, etc.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientIdentity {
    /// A CLI or external client with a unique session ID.
    Client(u64),
    /// A worker node acting as a client.
    Worker(u64),
}

impl ClientIdentity {
    /// Returns the raw ID value.
    #[must_use]
    pub fn id(&self) -> u64 {
        match self {
            ClientIdentity::Client(id) | ClientIdentity::Worker(id) => *id,
        }
    }

    /// Returns true if this is a worker identity.
    #[must_use]
    pub fn is_worker(&self) -> bool {
        matches!(self, ClientIdentity::Worker(_))
    }

    /// Creates a new client identity with the given session ID.
    #[must_use]
    pub fn new_client(session_id: u64) -> Self {
        ClientIdentity::Client(session_id)
    }

    /// Creates a new client identity with a random session ID.
    #[must_use]
    pub fn new_random_client() -> Self {
        let id = uuid::Uuid::new_v4().as_u64_pair().0;
        ClientIdentity::Client(id)
    }

    /// Creates a new worker identity with the given worker ID.
    #[must_use]
    pub fn new_worker(worker_id: u64) -> Self {
        ClientIdentity::Worker(worker_id)
    }
}

impl std::fmt::Display for ClientIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientIdentity::Client(id) => write!(f, "client:{id}"),
            ClientIdentity::Worker(id) => write!(f, "worker:{id}"),
        }
    }
}

impl From<ClientIdentity> for u64 {
    fn from(identity: ClientIdentity) -> Self {
        identity.id()
    }
}
