//! Building a Mango index reads the live documents in pages. Whatever is
//! written between two pages must end up in the index: an indexed `find`
//! answers exactly like a full scan, and never holds the database in memory.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rouchdb::*;
use serde_json::json;

/// What happens in the database after a page of the build.
#[derive(Clone, Copy, PartialEq)]
enum During {
    Nothing,
    Writes,
    Reset,
}

/// Runs a script between the pages of the index build and records the most
/// documents returned at once.
struct Paged {
    inner: Arc<dyn Adapter>,
    script: Mutex<During>,
    pages: AtomicUsize,
    most_docs: AtomicUsize,
}

fn docs(docs: impl IntoIterator<Item = serde_json::Value>) -> Vec<Document> {
    docs.into_iter()
        .map(|doc| Document::from_json(doc).unwrap())
        .collect()
}

/// `n` documents `d00000`, `d00001`, ... with `x` from 0 to 9.
fn numbered(n: usize) -> Vec<Document> {
    docs((0..n).map(|i| json!({"_id": format!("d{i:05}"), "x": i % 10, "pad": "p"})))
}

impl Paged {
    fn new(inner: Arc<dyn Adapter>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            script: Mutex::new(During::Nothing),
            pages: AtomicUsize::new(0),
            most_docs: AtomicUsize::new(0),
        })
    }

    async fn write(&self, batch: Vec<Document>) {
        let results = self.inner.bulk_docs(batch, BulkDocsOptions::new()).await;
        assert!(results.unwrap().iter().all(|r| r.ok));
    }

    async fn rev(&self, id: &str) -> String {
        let doc = self.inner.get(id, GetOptions::default()).await.unwrap();
        doc.rev.unwrap().to_string()
    }

    /// The first page ended at `d00999`, where the second one starts.
    async fn after_first_page(&self) {
        let mut batch = Vec::new();
        // Changed and deleted, behind the build and ahead of it.
        for id in ["d00001", "d01500"] {
            batch.push(json!({"_id": id, "_rev": self.rev(id).await, "x": 77}));
        }
        for id in ["d00002", "d00004", "d00999", "d01501"] {
            batch.push(json!({"_id": id, "_rev": self.rev(id).await, "_deleted": true}));
        }
        // New, before everything and after everything.
        batch.push(json!({"_id": "a", "x": 77}));
        batch.push(json!({"_id": "z", "x": 77}));
        batch.push(json!({"_id": "_design/app", "x": 77}));
        self.write(docs(batch)).await;
        // Gone without leaving a change: the index keeps `d00006`, which no
        // query may return.
        let purged = ["d00003", "d00006", "d01502"];
        let mut request = HashMap::new();
        for id in purged {
            request.insert(id.to_string(), vec![self.rev(id).await]);
        }
        self.inner.purge(request).await.unwrap();
        // A replicated conflict that wins over the version already read.
        let conflict =
            json!({"_id": "d00005", "_rev": "1-ffffffffffffffffffffffffffffffff", "x": 77});
        self.inner
            .bulk_docs(docs([conflict]), BulkDocsOptions::replication())
            .await
            .unwrap();
    }

    async fn after_second_page(&self) {
        // Deleted or purged in between, and back.
        self.write(docs([
            json!({"_id": "d00002", "x": 88}),
            json!({"_id": "d00003", "x": 88}),
        ]))
        .await;
    }

    async fn between_pages(&self) {
        let script = *self.script.lock().unwrap();
        let page = self.pages.fetch_add(1, Ordering::SeqCst) + 1;
        match (script, page) {
            (During::Writes, 1) => self.after_first_page().await,
            (During::Writes, 2) => self.after_second_page().await,
            (During::Reset, 2) => {
                self.inner.destroy().await.unwrap();
                self.write(docs([
                    json!({"_id": "d00001", "x": 99}),
                    json!({"_id": "d00002", "x": 1}),
                ]))
                .await;
            }
            _ => {}
        }
    }

    fn returned(&self, docs: usize) {
        self.most_docs.fetch_max(docs, Ordering::SeqCst);
    }
}

#[async_trait]
impl Adapter for Paged {
    async fn info(&self) -> Result<DbInfo> {
        self.inner.info().await
    }
    async fn id(&self) -> Result<String> {
        self.inner.id().await
    }
    async fn get(&self, id: &str, opts: GetOptions) -> Result<Document> {
        self.inner.get(id, opts).await
    }
    async fn bulk_docs(
        &self,
        docs: Vec<Document>,
        opts: BulkDocsOptions,
    ) -> Result<Vec<DocResult>> {
        self.inner.bulk_docs(docs, opts).await
    }
    async fn all_docs(&self, opts: AllDocsOptions) -> Result<AllDocsResponse> {
        let build = opts.include_docs && opts.keys.is_none();
        let page = self.inner.all_docs(opts).await?;
        if build {
            self.returned(page.rows.len());
            self.between_pages().await;
        }
        Ok(page)
    }
    async fn changes(&self, opts: ChangesOptions) -> Result<ChangesResponse> {
        let changes = self.inner.changes(opts).await?;
        self.returned(changes.results.len());
        Ok(changes)
    }
    async fn revs_diff(&self, revs: HashMap<String, Vec<String>>) -> Result<RevsDiffResponse> {
        self.inner.revs_diff(revs).await
    }
    async fn bulk_get(&self, docs: Vec<BulkGetItem>) -> Result<BulkGetResponse> {
        self.inner.bulk_get(docs).await
    }
    async fn put_attachment(
        &self,
        doc_id: &str,
        att_id: &str,
        rev: &str,
        data: Vec<u8>,
        content_type: &str,
    ) -> Result<DocResult> {
        self.inner
            .put_attachment(doc_id, att_id, rev, data, content_type)
            .await
    }
    async fn get_attachment(
        &self,
        doc_id: &str,
        att_id: &str,
        opts: GetAttachmentOptions,
    ) -> Result<Vec<u8>> {
        self.inner.get_attachment(doc_id, att_id, opts).await
    }
    async fn remove_attachment(&self, doc_id: &str, att_id: &str, rev: &str) -> Result<DocResult> {
        self.inner.remove_attachment(doc_id, att_id, rev).await
    }
    async fn get_local(&self, id: &str) -> Result<serde_json::Value> {
        self.inner.get_local(id).await
    }
    async fn put_local(&self, id: &str, doc: serde_json::Value) -> Result<()> {
        self.inner.put_local(id, doc).await
    }
    async fn remove_local(&self, id: &str) -> Result<()> {
        self.inner.remove_local(id).await
    }
    async fn compact(&self) -> Result<()> {
        self.inner.compact().await
    }
    async fn destroy(&self) -> Result<()> {
        self.inner.destroy().await
    }
}

fn by(field: &str) -> IndexDefinition {
    IndexDefinition {
        name: format!("by-{field}"),
        fields: vec![SortField::Simple(field.into())],
        ddoc: None,
    }
}

/// Every selector answers the same with the index as by reading everything.
async fn assert_like_a_scan(db: &Database, field: &str) {
    for selector in [
        json!({field: {"$gt": null}}),
        json!({field: 1}),
        json!({field: 77}),
        json!({field: 88}),
        json!({field: 99}),
        json!({field: {"$gte": 4, "$lt": 80}}),
        json!({field: {"$exists": false}}),
    ] {
        let opts = FindOptions {
            selector: selector.clone(),
            sort: Some(vec![SortField::Simple("_id".into())]),
            ..Default::default()
        };
        assert!(
            db.explain(opts.clone()).await.index.name == format!("by-{field}"),
            "the index is not used"
        );
        let indexed = db.find(opts.clone()).await.unwrap().docs;
        let scanned = rouchdb::find(db.adapter(), opts).await.unwrap().docs;
        assert_eq!(indexed, scanned, "{selector}");
    }
}

/// An adapter of each storage, with the directory that holds its file.
fn storages() -> Vec<(Arc<dyn Adapter>, Option<tempfile::TempDir>)> {
    let dir = tempfile::tempdir().unwrap();
    let redb = RedbAdapter::open(dir.path().join("build.redb"), "build").unwrap();
    vec![
        (Arc::new(MemoryAdapter::new("build")), None),
        (Arc::new(redb), Some(dir)),
    ]
}

#[tokio::test]
async fn writes_during_the_build_are_not_missed() {
    for script in [During::Nothing, During::Writes, During::Reset] {
        for (storage, _dir) in storages() {
            let adapter = Paged::new(storage);
            adapter.write(numbered(2500)).await;
            *adapter.script.lock().unwrap() = script;

            let db = Database::from_adapter(adapter.clone());
            db.create_index(by("x")).await.unwrap();
            // Two thousand-document pages and the rest; after the reset, one
            // more page to notice that the old documents end there, and the
            // new database.
            let pages = adapter.pages.load(Ordering::SeqCst);
            assert_eq!(pages, if script == During::Reset { 4 } else { 3 });
            *adapter.script.lock().unwrap() = During::Nothing;

            assert_like_a_scan(&db, "x").await;
            let count = db.info().await.unwrap().doc_count;
            assert_eq!(
                count,
                match script {
                    During::Nothing => 2500,
                    // Seven gone (two came back) and three new ones.
                    During::Writes => 2500 - 7 + 2 + 3,
                    During::Reset => 2,
                }
            );
        }
    }
}

#[tokio::test]
async fn page_boundaries_neither_skip_nor_repeat_a_document() {
    for (storage, _dir) in storages() {
        let adapter = Paged::new(storage);
        let mut written = 0;
        for n in [0, 1, 999, 1000, 1001, 1999, 2000, 2001] {
            let batch = numbered(n).split_off(written);
            written = n;
            adapter.write(batch).await;
            let index = build_index(adapter.as_ref(), &by("x")).await.unwrap();
            let mut ids: Vec<_> = index.entries.into_iter().map(|(_, id)| id).collect();
            ids.sort();
            let expected: Vec<_> = (0..n).map(|i| format!("d{i:05}")).collect();
            assert_eq!(ids, expected, "{n} documents");
        }
    }
}

/// The index on a document's own members (`_id`, `_rev`, an attachment) is
/// the same from the documents as from the changes feed that updates it.
#[tokio::test]
async fn the_build_and_the_updates_index_the_same_keys() {
    for (storage, _dir) in storages() {
        let adapter = Paged::new(storage);
        adapter.write(numbered(20)).await;
        let rev = adapter.rev("d00007").await;
        adapter
            .put_attachment("d00007", "a.txt", &rev, b"hi".to_vec(), "text/plain")
            .await
            .unwrap();
        let changes = adapter
            .changes(ChangesOptions {
                include_docs: true,
                ..Default::default()
            })
            .await
            .unwrap();
        for field in ["_id", "_rev", "_attachments", "x"] {
            let built = build_index(adapter.as_ref(), &by(field)).await.unwrap();
            let mut updated = BuiltIndex::new(by(field));
            updated.apply_changes(&changes.results);
            assert_eq!(built.entries, updated.entries, "{field}");
        }
    }
}

/// A large catch-up (the first synchronization after the index was created)
/// is applied in pages too.
#[tokio::test]
async fn many_changes_are_applied_in_pages() {
    let adapter = Paged::new(Arc::new(MemoryAdapter::new("catch-up")));
    let db = Database::from_adapter(adapter.clone());
    db.create_index(by("x")).await.unwrap();
    adapter.write(numbered(12_000)).await;
    assert_like_a_scan(&db, "x").await;
    let found = db
        .find(FindOptions {
            selector: json!({"x": 3}),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(found.docs.len(), 1200);

    // Exactly one full page: the next read is empty.
    let batch: Vec<_> = (0..5000)
        .map(|i| json!({"_id": format!("e{i:05}"), "x": 99}))
        .collect();
    adapter.write(docs(batch)).await;
    assert_like_a_scan(&db, "x").await;
}

#[tokio::test]
async fn neither_the_build_nor_the_updates_read_everything_at_once() {
    let adapter = Paged::new(Arc::new(MemoryAdapter::new("pages")));
    let db = Database::from_adapter(adapter.clone());
    adapter.write(numbered(3000)).await;
    db.create_index(by("x")).await.unwrap();
    assert_eq!(adapter.most_docs.load(Ordering::SeqCst), 1000);
    adapter.write(numbered(13_000).split_off(3000)).await;
    db.find(FindOptions {
        selector: json!({"x": 3}),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(adapter.most_docs.load(Ordering::SeqCst), 5000);
}
