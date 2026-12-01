#pragma once

#include "storage/persist/replica_store.h"

namespace adviskv::storage {

class ReplicaStoreTestPeer {
public:
    static WalStore& wal(ReplicaStore& store) { return store.wal_; }
    static RaftMetaStore& raft_meta(ReplicaStore& store) { return store.raft_meta_; }
    static SnapshotStore& snapshot(ReplicaStore& store) { return store.snapshot_; }
};

class TestReplicaStore : public ReplicaStore {
public:
    using ReplicaStore::ReplicaStore;
    WalStore& wal() { return ReplicaStoreTestPeer::wal(*this); }
    RaftMetaStore& raft_meta() { return ReplicaStoreTestPeer::raft_meta(*this); }
    SnapshotStore& snapshot() { return ReplicaStoreTestPeer::snapshot(*this); }
};

}  // namespace adviskv::storage
