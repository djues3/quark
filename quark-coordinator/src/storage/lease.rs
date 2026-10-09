use crate::INodeId;
use dashmap::DashMap;
use dashmap::mapref::{entry::Entry, one::Ref};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::debug;
use uuid::Uuid;

const DEFAULT_LEASE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CoordinatorEpoch(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseEpoch(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriteLease {
    pub coordinator_epoch: CoordinatorEpoch,
    pub inode_id: INodeId,
    pub holder: LeaseHolder,
    pub lease_epoch: LeaseEpoch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadLease {
    pub coordinator_epoch: CoordinatorEpoch,
    pub inode_id: INodeId,
    pub holder: LeaseHolder,
    pub lease_epoch: LeaseEpoch,
}

/// Identifies who holds a lease - either a client or a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LeaseHolder {
    /// A CLI or external client with a unique session ID.
    Client(u64),
    /// A worker node acting as a client.
    Worker(u64),
}

impl LeaseHolder {
    /// Returns the raw ID value.
    #[must_use]
    pub fn id(&self) -> u64 {
        match self {
            LeaseHolder::Client(id) | LeaseHolder::Worker(id) => *id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseError {
    ReadLocked,
    WriteLocked,
    NotOwner,
    NotFound,
    Expired,
}

pub type LeaseResult<T> = Result<T, LeaseError>;

#[derive(Clone, Debug)]
pub struct Lease {
    pub writer: Option<LeaseHolder>,
    pub readers: HashMap<LeaseHolder, u32>,
    pub expiry: Instant,
}

impl Lease {
    fn new(now: Instant) -> Self {
        Self {
            writer: None,
            readers: HashMap::new(),
            expiry: now,
        }
    }

    fn refresh(&mut self, now: Instant, timeout: Duration) {
        self.expiry = now + timeout;
    }

    fn is_expired(&self, now: Instant) -> bool {
        now >= self.expiry
    }

    fn add_reader(&mut self, holder: LeaseHolder) {
        *self.readers.entry(holder).or_insert(0) += 1;
    }

    fn remove_reader(&mut self, holder: LeaseHolder) -> LeaseResult<()> {
        match self.readers.get_mut(&holder) {
            Some(count) if *count > 1 => {
                *count -= 1;
                Ok(())
            }
            Some(_) => {
                self.readers.remove(&holder);
                Ok(())
            }
            None => Err(LeaseError::NotOwner),
        }
    }

    fn has_readers(&self) -> bool {
        !self.readers.is_empty()
    }

    fn is_idle(&self) -> bool {
        self.writer.is_none() && !self.has_readers()
    }

    fn clear(&mut self) {
        self.writer = None;
        self.readers.clear();
    }
}

#[derive(Debug, Clone)]
pub struct LeaseManager {
    pub map: DashMap<INodeId, Lease>,
    pub lease_timeout: Duration,
    pub coordinator_epoch: CoordinatorEpoch,
}

impl Default for LeaseManager {
    fn default() -> Self {
        Self {
            map: DashMap::new(),
            lease_timeout: DEFAULT_LEASE_TIMEOUT,
            coordinator_epoch: CoordinatorEpoch(Uuid::now_v7()),
        }
    }
}

impl LeaseManager {
    #[must_use]
    pub fn new(timeout: Option<Duration>) -> Self {
        let mut manager = Self::default();
        if let Some(duration) = timeout {
            manager.lease_timeout = duration;
        }
        manager
    }

    pub fn acquire_read(
        &self,
        inode_id: INodeId,
        holder: LeaseHolder,
        lease_epoch: LeaseEpoch,
    ) -> LeaseResult<ReadLease> {
        let now = Instant::now();
        match self.map.entry(inode_id) {
            Entry::Vacant(v) => {
                let mut lease = Lease::new(now);
                lease.add_reader(holder);
                lease.refresh(now, self.lease_timeout);
                v.insert(lease);
                Ok(ReadLease {
                    coordinator_epoch: self.coordinator_epoch,
                    inode_id,
                    holder,
                    lease_epoch,
                })
            }
            Entry::Occupied(mut entry) => {
                let lease = entry.get_mut();
                if lease.is_expired(now) {
                    lease.clear();
                }
                if lease.writer.is_some() {
                    return Err(LeaseError::WriteLocked);
                }
                lease.add_reader(holder);
                lease.refresh(now, self.lease_timeout);
                Ok(ReadLease {
                    coordinator_epoch: self.coordinator_epoch,
                    inode_id,
                    holder,
                    lease_epoch,
                })
            }
        }
    }

    pub fn validate_read(&self, lease_token: &ReadLease) -> LeaseResult<()> {
        if lease_token.coordinator_epoch != self.coordinator_epoch {
            return Err(LeaseError::Expired);
        }

        let now = Instant::now();
        let lease = self
            .map
            .get(&lease_token.inode_id)
            .ok_or(LeaseError::NotFound)?;

        if lease.is_expired(now) {
            return Err(LeaseError::Expired);
        }
        if !lease.readers.contains_key(&lease_token.holder) {
            return Err(LeaseError::NotOwner);
        }
        Ok(())
    }

    pub fn renew_read(&self, lease_token: &ReadLease) -> LeaseResult<ReadLease> {
        self.validate_read(lease_token)?;

        let now = Instant::now();
        let mut lease = self
            .map
            .get_mut(&lease_token.inode_id)
            .ok_or(LeaseError::NotFound)?;
        if lease.is_expired(now) {
            return Err(LeaseError::Expired);
        }
        lease.refresh(now, self.lease_timeout);
        Ok(*lease_token)
    }

    pub fn release_read(&self, lease_token: ReadLease) -> LeaseResult<()> {
        let now = Instant::now();
        if lease_token.coordinator_epoch != self.coordinator_epoch {
            return Err(LeaseError::Expired);
        }

        let Entry::Occupied(mut occupied) = self.map.entry(lease_token.inode_id) else {
            return Err(LeaseError::NotFound);
        };

        let lease = occupied.get_mut();
        if lease.is_expired(now) {
            occupied.remove();
            return Err(LeaseError::Expired);
        }

        lease.remove_reader(lease_token.holder)?;
        if lease.is_idle() {
            occupied.remove();
        } else {
            lease.refresh(now, self.lease_timeout);
        }
        Ok(())
    }

    pub fn acquire_write(
        &self,
        inode_id: INodeId,
        holder: LeaseHolder,
        lease_epoch: LeaseEpoch,
    ) -> LeaseResult<WriteLease> {
        let now = Instant::now();
        match self.map.entry(inode_id) {
            Entry::Vacant(v) => {
                let mut lease = Lease::new(now);
                lease.writer = Some(holder);
                lease.refresh(now, self.lease_timeout);
                v.insert(lease);
                Ok(WriteLease {
                    coordinator_epoch: self.coordinator_epoch,
                    inode_id,
                    holder,
                    lease_epoch,
                })
            }
            Entry::Occupied(mut entry) => {
                let lease = entry.get_mut();
                if lease.is_expired(now) {
                    lease.clear();
                }
                match lease.writer {
                    Some(owner) if owner == holder => {
                        lease.refresh(now, self.lease_timeout);
                        return Ok(WriteLease {
                            coordinator_epoch: self.coordinator_epoch,
                            inode_id,
                            holder,
                            lease_epoch,
                        });
                    }
                    Some(_) => return Err(LeaseError::WriteLocked),
                    None => {}
                }
                if lease.has_readers() {
                    return Err(LeaseError::ReadLocked);
                }
                lease.writer = Some(holder);
                lease.refresh(now, self.lease_timeout);
                Ok(WriteLease {
                    coordinator_epoch: self.coordinator_epoch,
                    inode_id,
                    holder,
                    lease_epoch,
                })
            }
        }
    }

    pub fn validate_write(&self, lease_token: &WriteLease) -> LeaseResult<()> {
        if lease_token.coordinator_epoch != self.coordinator_epoch {
            return Err(LeaseError::Expired);
        }

        let now = Instant::now();
        let lease = self
            .map
            .get(&lease_token.inode_id)
            .ok_or(LeaseError::NotFound)?;

        if lease.is_expired(now) {
            return Err(LeaseError::Expired);
        }
        if lease.writer != Some(lease_token.holder) {
            return Err(LeaseError::NotOwner);
        }

        Ok(())
    }

    pub fn renew_write(&self, lease_token: &WriteLease) -> LeaseResult<WriteLease> {
        if lease_token.coordinator_epoch != self.coordinator_epoch {
            return Err(LeaseError::Expired);
        }

        let mut lease = self
            .map
            .get_mut(&lease_token.inode_id)
            .ok_or(LeaseError::NotFound)?;

        let now = Instant::now();

        if lease.is_expired(now) {
            return Err(LeaseError::Expired);
        }

        if lease.writer != Some(lease_token.holder) {
            return Err(LeaseError::NotOwner);
        }

        lease.refresh(now, self.lease_timeout);
        Ok(*lease_token)
    }

    pub fn release_write(&self, lease_token: WriteLease) -> LeaseResult<()> {
        let now = Instant::now();
        if lease_token.coordinator_epoch != self.coordinator_epoch {
            return Err(LeaseError::Expired);
        }

        let Entry::Occupied(mut occupied) = self.map.entry(lease_token.inode_id) else {
            return Err(LeaseError::NotFound);
        };

        let lease = occupied.get_mut();
        if lease.is_expired(now) {
            occupied.remove();
            return Err(LeaseError::Expired);
        }

        if lease.writer != Some(lease_token.holder) {
            return Err(LeaseError::NotOwner);
        }

        lease.writer = None;
        if lease.is_idle() {
            occupied.remove();
        } else {
            lease.refresh(now, self.lease_timeout);
        }
        Ok(())
    }

    #[must_use]
    pub fn purge_expired(&self) -> usize {
        let now = Instant::now();
        let mut removed = 0;
        self.map.retain(|_, lease| {
            if lease.is_expired(now) {
                removed += 1;
                false
            } else {
                true
            }
        });
        removed
    }

    #[must_use]
    pub fn get_lease(&self, inode_id: &INodeId) -> Option<Ref<'_, INodeId, Lease>> {
        self.map.get(inode_id)
    }
}

pub struct LeasePurgeLoop {
    manager: Arc<LeaseManager>,
    interval: Duration,
}

impl LeasePurgeLoop {
    #[must_use]
    pub fn new(manager: Arc<LeaseManager>, interval: Duration) -> Self {
        Self { manager, interval }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(self.interval);
        loop {
            // Check for expired leases
            interval.tick().await;
            let removed = self.manager.purge_expired();
            if removed > 0 {
                debug!("Purged {} expired lease(s)", removed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use uuid::Uuid;

    fn inode() -> INodeId {
        INodeId(Uuid::nil())
    }

    fn epoch(value: u64) -> LeaseEpoch {
        LeaseEpoch(value)
    }

    #[test]
    fn default_timeout_is_sixty_seconds_and_can_be_overridden() {
        let timeout = Duration::from_secs(60);
        assert_eq!(LeaseManager::default().lease_timeout, timeout);
        assert_eq!(LeaseManager::new(None).lease_timeout, timeout);
        let custom = Duration::from_secs(10);
        assert_eq!(LeaseManager::new(Some(custom)).lease_timeout, custom);
    }

    #[test]
    fn read_blocks_write_until_release() {
        let manager = LeaseManager::new(Some(Duration::from_millis(50)));
        let inode = inode();
        let read_lease = manager
            .acquire_read(inode, LeaseHolder::Client(1), epoch(1))
            .unwrap();
        assert_eq!(
            manager.acquire_write(inode, LeaseHolder::Client(2), epoch(2)),
            Err(LeaseError::ReadLocked)
        );
        manager.release_read(read_lease).unwrap();
        assert!(
            manager
                .acquire_write(inode, LeaseHolder::Client(2), epoch(2))
                .is_ok()
        );
    }

    #[test]
    fn write_is_exclusive() {
        let manager = LeaseManager::default();
        let inode = inode();
        let first_lease = manager
            .acquire_write(inode, LeaseHolder::Client(10), epoch(1))
            .unwrap();
        assert_eq!(
            manager.acquire_write(inode, LeaseHolder::Client(11), epoch(2)),
            Err(LeaseError::WriteLocked)
        );
        manager.release_write(first_lease).unwrap();
        assert!(
            manager
                .acquire_write(inode, LeaseHolder::Client(11), epoch(2))
                .is_ok()
        );
    }

    #[test]
    fn expired_lease_can_be_stolen() {
        let manager = LeaseManager::new(Some(Duration::from_millis(5)));
        let inode = inode();
        manager
            .acquire_write(inode, LeaseHolder::Client(42), epoch(1))
            .unwrap();
        std::thread::sleep(Duration::from_millis(15));
        assert!(
            manager
                .acquire_write(inode, LeaseHolder::Client(7), epoch(2))
                .is_ok()
        );
    }

    #[test]
    fn releasing_without_ownership_errors() {
        let manager = LeaseManager::default();
        let inode = inode();
        assert_eq!(
            manager.release_read(ReadLease {
                coordinator_epoch: manager.coordinator_epoch,
                inode_id: inode,
                holder: LeaseHolder::Client(1),
                lease_epoch: epoch(1),
            }),
            Err(LeaseError::NotFound)
        );
        let read_lease = manager
            .acquire_read(inode, LeaseHolder::Client(2), epoch(1))
            .unwrap();
        assert_eq!(
            manager.release_read(ReadLease {
                holder: LeaseHolder::Client(3),
                ..read_lease
            }),
            Err(LeaseError::NotOwner)
        );
    }

    #[test]
    fn multiple_readers_concurrent() {
        let manager = Arc::new(LeaseManager::default());
        let inode = inode();
        let num_readers = 10;
        let barrier = Arc::new(Barrier::new(num_readers));

        let handles: Vec<_> = (0..num_readers)
            .map(|i| {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait(); // Synchronize all threads
                    manager
                        .acquire_read(inode, LeaseHolder::Client(i as u64), epoch(1))
                        .unwrap();
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let lease = manager.get_lease(&inode).unwrap();
        assert_eq!(lease.readers.len(), num_readers);
        assert!(lease.writer.is_none());
    }

    #[test]
    fn writer_excludes_concurrent_readers() {
        let manager = Arc::new(LeaseManager::default());
        let inode = inode();

        manager
            .acquire_write(inode, LeaseHolder::Client(0), epoch(1))
            .unwrap();

        let handles: Vec<_> = (1..=5)
            .map(|i| {
                let manager = Arc::clone(&manager);
                std::thread::spawn(move || {
                    manager.acquire_read(inode, LeaseHolder::Client(i), epoch(1))
                })
            })
            .collect();

        for h in handles {
            assert_eq!(h.join().unwrap(), Err(LeaseError::WriteLocked));
        }
    }

    #[test]
    fn concurrent_write_attempts_one_wins() {
        let manager = Arc::new(LeaseManager::default());
        let inode = inode();
        let num_writers = 10;
        let barrier = Arc::new(Barrier::new(num_writers));

        let handles: Vec<_> = (0..num_writers)
            .map(|i| {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    manager.acquire_write(inode, LeaseHolder::Client(i as u64), epoch(i as u64 + 1))
                })
            })
            .collect();

        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let successes = results.iter().filter(|r| r.is_ok()).count();
        let failures = results
            .iter()
            .filter(|r| **r == Err(LeaseError::WriteLocked))
            .count();

        assert_eq!(successes, 1);
        assert_eq!(failures, num_writers - 1);
    }

    #[test]
    fn stress_acquire_release_cycle() {
        let manager = Arc::new(LeaseManager::new(Some(Duration::from_secs(60))));
        let num_threads = 8;
        let iterations = 1000;

        let handles: Vec<_> = (0..num_threads)
            .map(|i| {
                let manager = Arc::clone(&manager);
                std::thread::spawn(move || {
                    let inode = INodeId(Uuid::from_u128(i as u128)); // Each thread its own inode
                    let holder = LeaseHolder::Client(i as u64);
                    for _ in 0..iterations {
                        let read_lease = manager.acquire_read(inode, holder, epoch(1)).unwrap();
                        manager.release_read(read_lease).unwrap();
                        let write_lease = manager.acquire_write(inode, holder, epoch(1)).unwrap();
                        manager.release_write(write_lease).unwrap();
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        assert!(manager.map.is_empty());
    }

    #[test]
    fn reentrant_reads_concurrent_release() {
        let manager = Arc::new(LeaseManager::default());
        let inode = inode();
        let holder = LeaseHolder::Client(1);
        let mut leases = Vec::new();

        // Acquire the same read lock multiple times
        for _ in 0..5 {
            leases.push(manager.acquire_read(inode, holder, epoch(1)).unwrap());
        }

        let barrier = Arc::new(Barrier::new(5));
        let handles: Vec<_> = leases
            .into_iter()
            .map(|lease| {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    manager.release_read(lease)
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap().unwrap();
        }

        assert!(manager.map.is_empty());
    }

    #[test]
    fn validate_write_rejects_stale_coordinator_epoch() {
        let manager = LeaseManager::default();
        let inode = inode();
        let lease = manager
            .acquire_write(inode, LeaseHolder::Client(1), epoch(1))
            .unwrap();

        let stale = WriteLease {
            coordinator_epoch: CoordinatorEpoch(Uuid::now_v7()),
            ..lease
        };

        assert_eq!(manager.validate_write(&stale), Err(LeaseError::Expired));
    }
}
