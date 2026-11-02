//! One actor task per database (D1): it exclusively owns a [`Db`] and handles
//! its mailbox one request at a time, so each DB is linearizable with no
//! locks. Connection tasks talk to it through an mpsc channel and get the
//! answer on a oneshot channel.

use std::time::Instant;

use tokio::sync::{mpsc, oneshot};

use crate::db::{Command, Db, Outcome};
use crate::resp::Frame;

/// Redis's default number of databases.
pub const NUM_DBS: usize = 16;

/// Mailbox capacity (D1a). Each connection has at most one command in
/// flight, so this is a safety net rather than a working limit.
const MAILBOX_CAPACITY: usize = 1024;

/// A command plus the channel to answer on.
#[derive(Debug)]
pub struct Request {
    pub command: Command,
    pub reply: oneshot::Sender<Frame>,
}

/// Handle to one DB actor. Cloning is cheap; SELECT swaps which one a
/// connection holds (D1).
pub type DbHandle = mpsc::Sender<Request>;

/// Spawn the 16 DB actors, one per database index.
pub fn spawn_all() -> Vec<DbHandle> {
    (0..NUM_DBS).map(|_| spawn()).collect()
}

/// Spawn one DB actor and return its handle. The actor stops when every
/// handle has been dropped.
pub fn spawn() -> DbHandle {
    let (tx, rx) = mpsc::channel(MAILBOX_CAPACITY);
    tokio::spawn(run(rx));
    tx
}

/// The actor loop: receive, call the sync core, send the reply (D5a).
async fn run(mut mailbox: mpsc::Receiver<Request>) {
    let mut db = Db::new();
    while let Some(request) = mailbox.recv().await {
        let Outcome::Reply(frame) = db.execute(request.command, Instant::now());
        // The client may have disconnected while waiting; nothing to undo
        // for GET/SET/EXISTS.
        let _ = request.reply.send(frame);
    }
}

/// Send `command` to `db` and wait for the reply. `None` means the actor is
/// gone (it only stops if it panicked), which callers report as an error.
pub async fn call(db: &DbHandle, command: Command) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    db.send(Request { command, reply }).await.ok()?;
    answer.await.ok()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn set(key: &str, value: &str) -> Command {
        Command::Set { key: b(key), value: b(value) }
    }

    fn get(key: &str) -> Command {
        Command::Get { key: b(key) }
    }

    #[tokio::test]
    async fn actor_executes_commands_in_order() {
        let db = spawn();
        assert_eq!(call(&db, set("k", "v")).await, Some(Frame::Simple("OK".into())));
        assert_eq!(call(&db, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn actors_do_not_share_data() {
        let dbs = spawn_all();
        assert_eq!(dbs.len(), NUM_DBS);
        call(&dbs[0], set("k", "v")).await;
        assert_eq!(call(&dbs[0], get("k")).await, Some(Frame::Bulk(b("v"))));
        assert_eq!(call(&dbs[1], get("k")).await, Some(Frame::NullBulk));
    }

    #[tokio::test]
    async fn handles_to_the_same_actor_see_the_same_data() {
        let db = spawn();
        let other = db.clone();
        call(&db, set("k", "v")).await;
        assert_eq!(call(&other, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn concurrent_callers_are_serialized() {
        let db = spawn();
        let mut tasks = Vec::new();
        for i in 0..100 {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                call(&db, set(&format!("k{i}"), "v")).await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.ok().flatten(), Some(Frame::Simple("OK".into())));
        }
        let keys: Vec<Bytes> = (0..100).map(|i| b(&format!("k{i}"))).collect();
        assert_eq!(
            call(&db, Command::Exists { keys }).await,
            Some(Frame::Integer(100))
        );
    }

    #[tokio::test]
    async fn call_to_a_stopped_actor_returns_none() {
        let (tx, rx) = mpsc::channel::<Request>(1);
        drop(rx);
        assert_eq!(call(&tx, get("k")).await, None);
    }
}
