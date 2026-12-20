//! One SQLite owner keeps disk work off the request handler. Commands retain FIFO order.
use crate::GatewayError;
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread::JoinHandle,
};
use tokio::sync::{Notify, oneshot};

type Result<T> = std::result::Result<T, GatewayError>;
type Row = Option<(i64, String)>;
enum Command {
    Insert(String, String),
    InsertChecked(String, String, oneshot::Sender<Result<()>>),
    SaveGate(String, String, u64, Arc<AtomicU64>),
    LoadGates(mpsc::Sender<Result<Vec<(String, String)>>>),
    First(oneshot::Sender<Result<Row>>),
    Delete(i64, oneshot::Sender<Result<()>>),
    MarkConflicted(i64, oneshot::Sender<Result<()>>),
    Flush(oneshot::Sender<()>),
    Stop,
}
pub(crate) struct Outbox {
    commands: mpsc::Sender<Command>,
    worker: Option<JoinHandle<()>>,
    pub changed: Arc<Notify>,
}
impl Outbox {
    pub fn open(dir: &Path) -> Result<Self> {
        let path = dir.join("outbox.sqlite");
        symbiotic_ai_runtime::model::private_fs::ensure_private_file(&path)
            .map_err(|_| GatewayError::StateUnavailable)?;
        let mut conn = Connection::open(path).map_err(storage)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(storage)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(storage)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(storage)?;
        conn.pragma_update(None, "fullfsync", true)
            .map_err(storage)?;
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(storage)?;
        match version {
            0 => {
                let tx = conn.transaction().map_err(storage)?;
                tx.execute_batch("CREATE TABLE outbox (seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL, record TEXT NOT NULL, delivery_status TEXT NOT NULL DEFAULT 'pending' CHECK(delivery_status IN ('pending', 'conflicted'))); CREATE INDEX outbox_pending ON outbox(delivery_status, seq); CREATE TABLE gate (account TEXT PRIMARY KEY, observations TEXT NOT NULL);").map_err(storage)?;
                tx.pragma_update(None, "user_version", 3).map_err(storage)?;
                tx.commit().map_err(storage)?;
            }
            1 | 2 => {
                let tx = conn.transaction().map_err(storage)?;
                tx.execute_batch("CREATE TABLE outbox_v3 (seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL, record TEXT NOT NULL, delivery_status TEXT NOT NULL DEFAULT 'pending' CHECK(delivery_status IN ('pending', 'conflicted')));").map_err(storage)?;
                if version == 1 {
                    tx.execute_batch("INSERT INTO outbox_v3(seq, request_id, record, delivery_status) SELECT seq, request_id, record, 'pending' FROM outbox;").map_err(storage)?;
                } else {
                    tx.execute_batch("INSERT INTO outbox_v3(seq, request_id, record, delivery_status) SELECT seq, request_id, record, delivery_status FROM outbox;").map_err(storage)?;
                }
                tx.execute_batch("DROP TABLE outbox; ALTER TABLE outbox_v3 RENAME TO outbox; CREATE INDEX outbox_pending ON outbox(delivery_status, seq);").map_err(storage)?;
                tx.pragma_update(None, "user_version", 3).map_err(storage)?;
                tx.commit().map_err(storage)?;
            }
            3 => {}
            _ => return Err(GatewayError::StateUnavailable),
        }
        let changed = Arc::new(Notify::new());
        let notify = changed.clone();
        let (commands, receive) = mpsc::channel();
        let worker = std::thread::Builder::new()
            .name("gateway-outbox".into())
            .spawn(move || {
                while let Ok(command) = receive.recv() {
                    match command {
                        Command::Insert(request_id, record) => {
                            let _ = insert_outbox_row(&conn, &notify, &request_id, &record);
                        }
                        Command::InsertChecked(request_id, record, reply) => {
                            let _ =
                                reply.send(insert_outbox_row(&conn, &notify, &request_id, &record));
                        }
                        Command::SaveGate(account, observations, version, persisted) => {
                            if conn.execute(
                                "INSERT INTO gate(account, observations) VALUES (?1, ?2) ON CONFLICT(account) DO UPDATE SET observations=excluded.observations",
                                params![account, observations],
                            ).is_ok() {
                                persisted.fetch_max(version, Ordering::Release);
                            } else {
                                tracing::error!(code = "gate_write_failed", account, "quota gate write failed");
                            }
                        }
                        Command::LoadGates(reply) => {
                            let result = (|| {
                                let mut statement = conn.prepare("SELECT account, observations FROM gate").map_err(storage)?;
                                let rows = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).map_err(storage)?;
                                rows.collect::<std::result::Result<Vec<_>, _>>().map_err(storage)
                            })();
                            let _ = reply.send(result);
                        }
                        Command::First(reply) => {
                            let result = conn
                                .query_row(
                                    "SELECT seq, record FROM outbox WHERE delivery_status='pending' ORDER BY seq LIMIT 1",
                                    [],
                                    |r| Ok((r.get(0)?, r.get(1)?)),
                                )
                                .optional()
                                .map_err(storage);
                            let _ = reply.send(result);
                        }
                        Command::Delete(seq, reply) => {
                            let _ = reply.send(
                                conn.execute("DELETE FROM outbox WHERE seq=?1", [seq])
                                    .map(|_| ())
                                    .map_err(storage),
                            );
                        }
                        Command::MarkConflicted(seq, reply) => {
                            let _ = reply.send(
                                conn.execute(
                                    "UPDATE outbox SET delivery_status='conflicted' WHERE seq=?1",
                                    [seq],
                                )
                                .map(|_| ())
                                .map_err(storage),
                            );
                        }
                        Command::Flush(reply) => {
                            let _ = reply.send(());
                        }
                        Command::Stop => break,
                    }
                }
            })
            .map_err(|_| GatewayError::StateUnavailable)?;
        Ok(Self {
            commands,
            worker: Some(worker),
            changed,
        })
    }
    pub fn insert(&self, request_id: String, record: String) {
        if self
            .commands
            .send(Command::Insert(request_id.clone(), record))
            .is_err()
        {
            tracing::error!(
                code = "outbox_write_failed",
                request_id,
                "request record write failed"
            );
        }
    }
    pub async fn insert_durable(&self, request_id: String, record: String) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        self.commands
            .send(Command::InsertChecked(request_id.clone(), record, reply))
            .map_err(|_| {
                tracing::error!(
                    code = "outbox_write_failed",
                    request_id,
                    "request record write failed"
                );
                GatewayError::StateUnavailable
            })?;
        receive.await.map_err(|_| GatewayError::StateUnavailable)?
    }
    pub fn save_gate(
        &self,
        account: &str,
        observations: String,
        version: u64,
        persisted: Arc<AtomicU64>,
    ) {
        if self
            .commands
            .send(Command::SaveGate(
                account.to_owned(),
                observations,
                version,
                persisted,
            ))
            .is_err()
        {
            tracing::error!(
                code = "gate_write_failed",
                account,
                "quota gate write failed"
            );
        }
    }
    pub fn load_gates(&self) -> Result<Vec<(String, String)>> {
        let (send, receive) = mpsc::channel();
        self.commands
            .send(Command::LoadGates(send))
            .map_err(storage)?;
        receive.recv().map_err(storage)?
    }
    pub async fn first(&self) -> Result<Row> {
        let (send, receive) = oneshot::channel();
        self.commands.send(Command::First(send)).map_err(storage)?;
        receive.await.map_err(storage)?
    }
    pub async fn delete(&self, seq: i64) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.commands
            .send(Command::Delete(seq, send))
            .map_err(storage)?;
        receive.await.map_err(storage)?
    }
    pub async fn mark_conflicted(&self, seq: i64) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.commands
            .send(Command::MarkConflicted(seq, send))
            .map_err(storage)?;
        receive.await.map_err(storage)?
    }
    pub async fn flush(&self) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.commands.send(Command::Flush(send)).map_err(storage)?;
        receive.await.map_err(storage)
    }
}
fn insert_outbox_row(
    conn: &Connection,
    notify: &Notify,
    request_id: &str,
    record: &str,
) -> Result<()> {
    match conn.execute(
        "INSERT INTO outbox(request_id, record) VALUES (?1, ?2)",
        params![request_id, record],
    ) {
        Ok(_) => {
            notify.notify_one();
            Ok(())
        }
        Err(err) => {
            tracing::error!(
                code = "outbox_write_failed",
                request_id,
                "request record write failed"
            );
            Err(storage(err))
        }
    }
}

fn storage(_: impl std::fmt::Debug) -> GatewayError {
    GatewayError::StateUnavailable
}
impl Drop for Outbox {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Stop);
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            tracing::error!(code = "outbox_worker_failed", "outbox worker failed");
        }
    }
}
