//! The file under redb, able to go back to its last commit when the disk is
//! full.
//!
//! After any I/O error redb refuses every read and write ("Previous I/O error
//! occurred") until the database is closed and opened again, because it no
//! longer knows what the file holds. A full disk is an I/O error too, so one
//! refused write made the whole database unusable, even for reads and even
//! after space was freed, until the program restarted.
//!
//! [`StoreFile`] keeps what it takes to know: it writes the header, which is
//! what makes a commit count, only after every page of the commit has been
//! accepted, and remembers the header and the length of the last commit that
//! was synced. [`StoreFile::reopen`] puts both back, so the file is the last
//! commit that succeeded, and opens it with redb's own crash recovery. A write
//! that returned an error is therefore never in the file, and every write that
//! succeeded is: its pages were synced and the failed transaction, which redb
//! never lets overwrite them, is forgotten.
//!
//! redb's recovery writes a few pages (never documents). They may not fit on a
//! full disk, so they stay in memory until the next write transaction: reading
//! needs no space at all. A crash in between only means that the next open
//! recovers again.
//!
//! The file stays open, and locked, all along: no other program can take it in
//! between.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use redb::{Builder, Database, DatabaseError, StorageBackend};

const HEALTHY: u8 = 0;
/// The disk (or the quota) is full: [`StoreFile::reopen`] can help.
const FULL: u8 = 1;
/// Any other I/O error: the disk itself is suspect, so the database stays
/// closed until the program opens it again, as redb asks.
const BROKEN: u8 = 2;

/// Unit of the pages kept in memory (redb's page size).
const BLOCK: u64 = 4096;

#[derive(Debug)]
pub(crate) struct StoreFile {
    file: Box<dyn StorageBackend>,
    failure: AtomicU8,
    /// Whether `State::unwritten` may hold blocks. Readers look at the state
    /// (and its lock) only then.
    has_unwritten: AtomicBool,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// The header redb wrote since the last sync, not yet in the file.
    header: Option<Vec<u8>>,
    /// The header of the last commit, while a later one may be in the file.
    last_header: Option<Vec<u8>>,
    /// Whether the header on the disk may be another one than the last
    /// commit's, because syncing it failed.
    header_in_doubt: bool,
    /// The length redb gave the file. The file itself is not resized while
    /// redb recovers, only when the header that says so is written.
    len: u64,
    /// `len` at the last commit: all its pages are below.
    last_len: u64,
    /// In [`StoreFile::reopen`]: nothing is written to the file.
    reopening: bool,
    /// What redb's recovery wrote since, by block number.
    unwritten: BTreeMap<u64, Vec<u8>>,
}

impl StoreFile {
    pub(crate) fn new(file: Box<dyn StorageBackend>) -> io::Result<Arc<Self>> {
        let len = file.len()?;
        Ok(Arc::new(Self {
            file,
            failure: AtomicU8::new(HEALTHY),
            has_unwritten: AtomicBool::new(false),
            state: Mutex::new(State {
                header: None,
                last_header: None,
                header_in_doubt: false,
                len,
                last_len: len,
                reopening: false,
                unwritten: BTreeMap::new(),
            }),
        }))
    }

    /// Open the database in the file (initializing it if the file is empty).
    pub(crate) fn open(self: &Arc<Self>, builder: &Builder) -> Result<Database, DatabaseError> {
        builder.create_with_backend(Handle(self.clone()))
    }

    /// Whether the disk was full, so that redb refuses the file until it is
    /// [reopened](StoreFile::reopen).
    pub(crate) fn is_full(&self) -> bool {
        self.failure.load(Ordering::Acquire) == FULL
    }

    /// Go back to the last commit and open it. The `Database` that failed must
    /// have been dropped.
    pub(crate) fn reopen(self: &Arc<Self>, builder: &Builder) -> Result<Database, DatabaseError> {
        self.restore_last_commit()?;
        let opened = self.open(builder);
        self.state().reopening = false;
        opened
    }

    fn restore_last_commit(&self) -> io::Result<()> {
        let mut state = self.state();
        if let Some(header) = &state.last_header {
            self.file.write(0, header)?;
            state.last_header = None;
        }
        // Give back the space the failed transaction added, unless a power cut
        // could bring back its header, which describes the longer file: then
        // the next commit does it (see `sync`).
        if !state.header_in_doubt && self.file.len()? > state.last_len {
            self.file.set_len(state.last_len)?;
        }
        state.len = state.last_len;
        state.header = None;
        state.unwritten.clear();
        state.reopening = true;
        self.has_unwritten.store(true, Ordering::Release);
        self.failure.store(HEALTHY, Ordering::Release);
        Ok(())
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Note the failure of an operation.
    fn checked<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if let Err(e) = &result {
            let failure = match e.kind() {
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => FULL,
                _ => BROKEN,
            };
            self.failure.fetch_max(failure, Ordering::AcqRel);
        }
        result
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        if offset != 0 && !self.has_unwritten.load(Ordering::Acquire) {
            return self.file.read(offset, len);
        }
        let state = self.state();
        let in_file = self.file.len()?.saturating_sub(offset).min(len as u64);
        let mut data = self.file.read(offset, in_file as usize)?;
        data.resize(len, 0);
        for (block, unwritten) in state.unwritten.range(offset / BLOCK..) {
            let Some(start) = (block * BLOCK).checked_sub(offset) else {
                continue;
            };
            let Some(data) = data.get_mut(start as usize..) else {
                break;
            };
            overwrite(data, unwritten);
        }
        if let (0, Some(header)) = (offset, &state.header) {
            overwrite(&mut data, header);
        }
        Ok(data)
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        // redb writes its header, and nothing else, at the start of the file.
        if offset == 0 {
            self.state().header = Some(data.to_vec());
            return Ok(());
        }
        if self.has_unwritten.load(Ordering::Acquire) {
            let state = &mut *self.state();
            if state.reopening {
                for (block, page) in (offset / BLOCK..).zip(data.chunks(BLOCK as usize)) {
                    state.unwritten.insert(block, page.to_vec());
                }
                return Ok(());
            }
            self.write_recovered_pages(state)?;
        }
        self.file.write(offset, data)
    }

    fn write_recovered_pages(&self, state: &mut State) -> io::Result<()> {
        if state.len > self.file.len()? {
            self.file.set_len(state.len)?;
        }
        for (block, page) in &state.unwritten {
            self.file.write(block * BLOCK, page)?;
        }
        state.unwritten.clear();
        self.has_unwritten.store(false, Ordering::Release);
        Ok(())
    }

    fn sync(&self, eventual: bool) -> io::Result<()> {
        let state = &mut *self.state();
        if state.reopening {
            return Ok(());
        }
        if self.has_unwritten.load(Ordering::Acquire) {
            self.write_recovered_pages(state)?;
        }
        let Some(header) = state.header.take() else {
            return self.file.sync_data(eventual);
        };
        state.last_header = Some(self.file.read(0, header.len())?);
        state.header_in_doubt = true;
        self.file.write(0, &header)?;
        self.file.sync_data(eventual)?;
        state.header_in_doubt = false;
        state.last_header = None;
        state.last_len = state.len;
        // Recovery left the file longer: only now does the header allow less.
        // The commit is done, so a failure is none: the file is just longer.
        if self.file.len().is_ok_and(|len| len > state.len) {
            let _ = self.file.set_len(state.len);
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut state = self.state();
        // redb shortens the file after the commit that no longer needs the
        // end, and a longer one may still have to shrink (see `sync`).
        if !state.reopening && (len < state.len || len > self.file.len()?) {
            self.file.set_len(len)?;
        }
        state.len = len;
        if !state.reopening {
            state.last_len = state.last_len.min(len);
        }
        Ok(())
    }
}

/// Copy `new` over the start of `data`, as far as both go.
fn overwrite(data: &mut [u8], new: &[u8]) {
    let len = data.len().min(new.len());
    data[..len].copy_from_slice(&new[..len]);
}

/// The [`StorageBackend`] redb owns; the [`StoreFile`] outlives it.
#[derive(Debug)]
struct Handle(Arc<StoreFile>);

impl StorageBackend for Handle {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.state().len)
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.checked(self.0.read(offset, len))
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.checked(self.0.set_len(len))
    }

    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        self.0.checked(self.0.sync(eventual))
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.checked(self.0.write(offset, data))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    use rouchdb_core::adapter::Adapter;
    use rouchdb_core::document::*;
    use rouchdb_core::error::Result;
    use serde_json::json;

    use super::*;
    use crate::durable_growth::DurableGrowth;
    use crate::{MAX_FULL_PAUSE, RedbAdapter};

    const BLOCK: usize = 4096;

    /// A file on a disk with few blocks. Like a real one, it takes a block
    /// when it is first written, not when the file grows.
    #[derive(Debug, Clone)]
    struct SmallDisk(Arc<Mutex<Disk>>);

    #[derive(Debug, Default)]
    struct Disk {
        /// What programs see (the page cache).
        live: Vec<u8>,
        /// What a power cut leaves.
        durable: Vec<u8>,
        /// Blocks written since the last sync, successful or not.
        dirty: BTreeSet<usize>,
        allocated: BTreeSet<usize>,
        capacity: usize,
        /// Report a full disk when syncing (as a file system that allocates
        /// late can) instead of when writing.
        refuse_at_sync: bool,
        refusals: usize,
        /// Fail everything with an error that is not about space.
        broken: bool,
        /// Keep a real file equal to `live`, for a process that is killed.
        mirror: Option<std::fs::File>,
    }

    impl SmallDisk {
        fn new(capacity: usize, refuse_at_sync: bool) -> Self {
            Self(Arc::new(Mutex::new(Disk {
                capacity,
                refuse_at_sync,
                ..Disk::default()
            })))
        }

        fn lock(&self) -> MutexGuard<'_, Disk> {
            self.0.lock().unwrap()
        }

        /// The disk after a power cut, with room to spare.
        fn after_power_cut(&self) -> Self {
            let disk = Self::new(usize::MAX, false);
            let image = self.lock().durable.clone();
            disk.lock().live = image.clone();
            disk.lock().durable = image;
            disk
        }

        fn open(&self) -> RedbAdapter {
            let new = self.lock().live.is_empty();
            let file = StoreFile::new(Box::new(DurableGrowth(self.clone()))).unwrap();
            let db = file.open(&Builder::new()).unwrap();
            if new {
                crate::upgrade::initialize(&db).unwrap();
            }
            RedbAdapter::new(db, file, "small", "here".into())
        }
    }

    impl StorageBackend for SmallDisk {
        fn len(&self) -> io::Result<u64> {
            Ok(self.lock().live.len() as u64)
        }

        fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
            let offset = offset as usize;
            Ok(self.lock().live[offset..offset + len].to_vec())
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            let disk = &mut *self.lock();
            disk.live.resize(len as usize, 0);
            disk.durable.truncate(len as usize);
            let blocks = (len as usize).div_ceil(BLOCK);
            disk.allocated.retain(|block| *block < blocks);
            disk.dirty.retain(|block| *block < blocks);
            if let Some(file) = &disk.mirror {
                file.set_len(len)?;
            }
            Ok(())
        }

        fn sync_data(&self, _eventual: bool) -> io::Result<()> {
            let disk = &mut *self.lock();
            if disk.broken {
                return Err(io::Error::other("the disk is broken"));
            }
            let full = disk.allocated.len() > disk.capacity;
            disk.durable.resize(disk.live.len(), 0);
            // A failed sync leaves some blocks out, and the next one does not
            // write them either.
            for (i, block) in std::mem::take(&mut disk.dirty).into_iter().enumerate() {
                if !full || i % 2 == 0 {
                    let range = block * BLOCK..((block + 1) * BLOCK).min(disk.live.len());
                    disk.durable[range.clone()].copy_from_slice(&disk.live[range]);
                }
            }
            if full {
                disk.refusals += 1;
                return Err(io::ErrorKind::StorageFull.into());
            }
            Ok(())
        }

        fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
            let disk = &mut *self.lock();
            if disk.broken {
                return Err(io::Error::other("the disk is broken"));
            }
            for (i, chunk) in data.chunks(BLOCK).enumerate() {
                let start = offset as usize + i * BLOCK;
                let block = start / BLOCK;
                if !disk.allocated.contains(&block) {
                    if !disk.refuse_at_sync && disk.allocated.len() >= disk.capacity {
                        disk.refusals += 1;
                        return Err(io::ErrorKind::StorageFull.into());
                    }
                    disk.allocated.insert(block);
                }
                disk.dirty.insert(block);
                disk.live[start..start + chunk.len()].copy_from_slice(chunk);
                if let Some(file) = &disk.mirror {
                    use std::io::{Seek, SeekFrom};
                    let mut file = file;
                    file.seek(SeekFrom::Start(start as u64))?;
                    file.write_all(chunk)?;
                }
            }
            Ok(())
        }
    }

    fn document(id: String, size: usize) -> Document {
        Document {
            data: json!({"text": "x".repeat(size), "name": id}),
            id,
            rev: None,
            deleted: false,
            attachments: Default::default(),
        }
    }

    /// Write documents `n-0` to `n-4` in one request.
    async fn write(db: &RedbAdapter, n: usize) -> Result<Vec<DocResult>> {
        let docs = (0..5)
            .map(|i| document(format!("{n:05}-{i}"), 200 + n * 37 % 3000))
            .collect();
        db.bulk_docs(docs, BulkDocsOptions::new()).await
    }

    /// The revision of every document, whose bodies must all be readable.
    async fn stored(db: &RedbAdapter) -> BTreeMap<String, String> {
        let mut options = AllDocsOptions::new();
        options.include_docs = true;
        let rows = db.all_docs(options).await.unwrap().rows;
        assert_eq!(rows.len() as u64, db.info().await.unwrap().doc_count);
        rows.into_iter()
            .map(|row| {
                let id = row.id.unwrap();
                assert_eq!(row.doc.unwrap()["name"], id.as_str());
                (id, row.value.unwrap().rev)
            })
            .collect()
    }

    /// Write until a write fails; returns its number.
    async fn fill(
        db: &RedbAdapter,
        mut n: usize,
        acknowledged: &mut BTreeMap<String, String>,
    ) -> usize {
        loop {
            match write(db, n).await {
                Ok(results) => {
                    acknowledged.extend(results.into_iter().map(|r| (r.id, r.rev.unwrap())));
                }
                Err(_) => return n,
            }
            n += 1;
        }
    }

    /// Wait for the moment after which writes are tried again.
    fn pause_is_over(db: &RedbAdapter) {
        while db.shared.inner().check_not_full().is_err() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[tokio::test]
    async fn a_full_disk_loses_nothing_and_the_database_recovers() {
        // Different sizes fail at different moments of a transaction.
        for refuse_at_sync in [false, true] {
            for capacity in [0, 30, 110, 300] {
                let case = format!("{capacity} blocks, refused at sync: {refuse_at_sync}");
                let disk = SmallDisk::new(usize::MAX, refuse_at_sync);
                let db = disk.open();
                let id = db.id().await.unwrap();
                db.put_local("checkpoint", json!({"seq": 1})).await.unwrap();
                {
                    let mut disk = disk.lock();
                    disk.capacity = disk.allocated.len() + capacity;
                }

                let mut acknowledged = BTreeMap::new();
                let mut notices = db.subscribe().unwrap();
                let mut next = 0;
                for _ in 0..2 {
                    next = fill(&db, next, &mut acknowledged).await;
                    // Still full: the database can be read, and holds exactly
                    // the writes that succeeded.
                    assert_eq!(stored(&db).await, acknowledged, "{case}");
                    assert_eq!(
                        db.info().await.unwrap().update_seq,
                        Seq::Num(acknowledged.len() as u64),
                        "{case}"
                    );
                    assert_eq!(db.id().await.unwrap(), id, "{case}");
                    pause_is_over(&db);
                }
                assert!(disk.lock().refusals > 0, "{case}");
                let announced: BTreeSet<String> =
                    std::iter::from_fn(|| notices.try_recv().ok().map(|n| n.doc_id)).collect();
                assert!(announced.iter().eq(acknowledged.keys()), "{case}");

                let after_cut = disk.after_power_cut().open();
                assert_eq!(stored(&after_cut).await, acknowledged, "{case}");

                // Space is freed: writes work again on the same handle.
                disk.lock().capacity = usize::MAX;
                for n in next..next + 20 {
                    let results = write(&db, n).await.unwrap();
                    acknowledged.extend(results.into_iter().map(|r| (r.id, r.rev.unwrap())));
                }
                assert_eq!(stored(&db).await, acknowledged, "{case}");
                assert_eq!(
                    db.get_local("checkpoint").await.unwrap(),
                    json!({"seq": 1}),
                    "{case}"
                );
                let after_cut = disk.after_power_cut().open();
                assert_eq!(stored(&after_cut).await, acknowledged, "{case}");
                drop(db);
                assert_eq!(stored(&disk.open()).await, acknowledged, "{case}");
            }
        }
    }

    /// redb's recovery can shorten the file: not before a header that allows
    /// it is on the disk.
    #[tokio::test]
    async fn a_shrinking_file_survives_a_full_disk() {
        for refuse_at_sync in [false, true] {
            let disk = SmallDisk::new(usize::MAX, refuse_at_sync);
            let db = disk.open();
            for n in 0..3 {
                write(&db, n).await.unwrap();
            }
            let mut acknowledged = stored(&db).await;
            let big = document("big".into(), 3_000_000);
            let results = db
                .bulk_docs(vec![big], BulkDocsOptions::new())
                .await
                .unwrap();
            let rev = results[0].rev.clone().unwrap();
            db.purge([("big".to_string(), vec![rev])].into())
                .await
                .unwrap();
            let before = disk.lock().live.len();

            // Fail, recover and write, until the file has shrunk.
            for n in 100..104 {
                disk.lock().capacity = 0;
                let big = document("big".into(), 400_000);
                assert!(
                    db.bulk_docs(vec![big], BulkDocsOptions::new())
                        .await
                        .is_err()
                );
                assert_eq!(stored(&db).await, acknowledged);
                let after_cut = disk.after_power_cut().open();
                assert_eq!(stored(&after_cut).await, acknowledged);

                disk.lock().capacity = usize::MAX;
                pause_is_over(&db);
                let results = write(&db, n).await.unwrap();
                acknowledged.extend(results.into_iter().map(|r| (r.id, r.rev.unwrap())));
                let after_cut = disk.after_power_cut().open();
                assert_eq!(stored(&after_cut).await, acknowledged);
            }
            assert!(disk.lock().live.len() < before, "the file did not shrink");
        }
    }

    #[tokio::test]
    async fn every_kind_of_write_fails_cleanly_on_a_full_disk() {
        let disk = SmallDisk::new(usize::MAX, false);
        let db = disk.open();
        let big = "x".repeat(300_000);
        let rev = write(&db, 0).await.unwrap()[0].rev.clone().unwrap();
        db.put_local("seen", json!({"n": 1})).await.unwrap();
        let (id, info) = (db.id().await.unwrap(), db.info().await.unwrap());
        disk.lock().capacity = 0;

        let assert_unchanged = async || {
            assert_eq!(db.id().await.unwrap(), id);
            let now = db.info().await.unwrap();
            assert_eq!(now.update_seq, info.update_seq);
            assert_eq!(now.doc_count, info.doc_count);
            assert_eq!(db.get_local("seen").await.unwrap(), json!({"n": 1}));
            assert!(db.get_security().await.unwrap().admins.names.is_empty());
            let doc = db.get("00000-0", GetOptions::default()).await.unwrap();
            assert!(doc.attachments.is_empty());
            pause_is_over(&db);
        };
        assert!(db.put_local("seen", json!({"n": big})).await.is_err());
        assert_unchanged().await;
        let attached = db
            .put_attachment("00000-0", "a", &rev, big.clone().into(), "text/plain")
            .await;
        assert!(attached.is_err());
        assert_unchanged().await;
        let security = serde_json::from_value(json!({"admins": {"names": [big]}})).unwrap();
        assert!(db.put_security(security).await.is_err());
        assert_unchanged().await;

        // Refused without being tried during the pause, reads are not.
        assert!(db.put_local("seen", json!({"n": big})).await.is_err());
        db.shared.inner.write().unwrap().full_until = Some(Instant::now() + MAX_FULL_PAUSE);
        let refusals = disk.lock().refusals;
        let error = db.put_local("x", json!({})).await.unwrap_err();
        assert!(error.to_string().contains("disk is full"), "{error}");
        assert_eq!(disk.lock().refusals, refusals);
        assert_eq!(db.get_local("seen").await.unwrap(), json!({"n": 1}));
    }

    /// Readers and writers that run while the disk fills up and recovers.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_operations_survive_a_full_disk() {
        let disk = SmallDisk::new(usize::MAX, false);
        let db = Arc::new(disk.open());
        {
            let mut disk = disk.lock();
            disk.capacity = disk.allocated.len() + 60;
        }
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let db = db.clone();
                tokio::spawn(async move {
                    let mut acknowledged = BTreeMap::new();
                    for n in 0..30 {
                        if let Ok(results) = write(&db, w * 100 + n).await {
                            acknowledged
                                .extend(results.into_iter().map(|r| (r.id, r.rev.unwrap())));
                        }
                    }
                    acknowledged
                })
            })
            .collect();
        let reader = tokio::spawn({
            let db = db.clone();
            async move {
                for _ in 0..50 {
                    // A read that was running when the disk filled up fails.
                    if let Ok(page) = db.all_docs(AllDocsOptions::new()).await {
                        assert_eq!(page.rows.len() % 5, 0, "half a request is visible");
                    }
                }
            }
        });
        let mut acknowledged = BTreeMap::new();
        for writer in writers {
            acknowledged.extend(writer.await.unwrap());
        }
        reader.await.unwrap();
        assert!(disk.lock().refusals > 0);
        assert_eq!(stored(&db).await, acknowledged);
    }

    /// An error that is not about space says the disk is suspect: as before,
    /// only opening the database again helps.
    #[tokio::test]
    async fn other_io_errors_keep_the_database_closed() {
        let disk = SmallDisk::new(usize::MAX, false);
        let db = disk.open();
        write(&db, 0).await.unwrap();
        let acknowledged = stored(&db).await;
        disk.lock().broken = true;
        assert!(write(&db, 1).await.is_err());
        disk.lock().broken = false;
        let error = write(&db, 2).await.unwrap_err();
        assert!(error.to_string().contains("re-open"), "{error}");
        drop(db);
        assert_eq!(stored(&disk.open()).await, acknowledged);
    }

    const CHILD_FILE: &str = "ROUCHDB_TEST_KILLED_FILE";
    const CHILD_BLOCKS: &str = "ROUCHDB_TEST_KILLED_BLOCKS";

    /// Not a test by itself: the process that
    /// `a_killed_process_loses_nothing_it_acknowledged` kills. Writes
    /// on, printing the number of every write that succeeded.
    #[tokio::test]
    async fn child_to_kill() {
        let Ok(path) = std::env::var(CHILD_FILE) else {
            return;
        };
        let (db, disk) = match std::env::var(CHILD_BLOCKS) {
            Ok(blocks) => {
                let disk = SmallDisk::new(usize::MAX, false);
                disk.lock().mirror = Some(std::fs::File::create(path).unwrap());
                let db = disk.open();
                disk.lock().capacity = blocks.parse().unwrap();
                (db, Some(disk))
            }
            Err(_) => (RedbAdapter::open(path, "killed").unwrap(), None),
        };
        for n in 0..1_000_000 {
            while write(&db, n).await.is_err() {
                pause_is_over(&db);
                disk.as_ref().unwrap().lock().capacity += 3;
            }
            println!("\nwrote {n}");
        }
    }

    #[tokio::test]
    async fn a_killed_process_loses_nothing_it_acknowledged() {
        for (blocks, kill_after) in [(None, 3), (None, 40), (Some(400), 5), (Some(400), 25)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("killed.redb");
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", "store_file::tests::child_to_kill", "--nocapture"])
                .env(CHILD_FILE, &path)
                .stdout(Stdio::piped());
            if let Some(blocks) = blocks {
                command.env(CHILD_BLOCKS, blocks.to_string());
            }
            let mut child = command.spawn().unwrap();
            let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
            let mut wrote = || {
                lines.find_map(|line| line.unwrap().strip_prefix("wrote ")?.parse::<usize>().ok())
            };
            while wrote().unwrap() < kill_after {}
            child.kill().unwrap();
            child.wait().unwrap();
            // What it still acknowledged before it died.
            let last = std::iter::from_fn(wrote).last().unwrap_or(kill_after);

            let db = RedbAdapter::open(&path, "killed").unwrap();
            let ids: Vec<String> = stored(&db).await.into_keys().collect();
            let expected = |writes: usize| {
                (0..writes).flat_map(|n| (0..5).map(move |i| format!("{n:05}-{i}")))
            };
            // The write it was killed in may have been committed, whole.
            assert!(
                ids.iter().cloned().eq(expected(last + 1))
                    || ids.iter().cloned().eq(expected(last + 2)),
                "acknowledged {last}, found {ids:?}"
            );
            write(&db, 9999).await.unwrap();
        }
    }
}
