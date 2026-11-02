//! One actor task per database (D1): it exclusively owns a [`Db`] and handles
//! its mailbox one message at a time, so each DB is linearizable with no
//! locks. Connection tasks talk to it through an mpsc channel and get the
//! answer on a oneshot channel.
//!
//! The actor is a thin shell around the sync core (D5a): it passes messages
//! in, and keeps one `DelayQueue` timer per blocked client with a deadline
//! (D2c, D2e), as the core's [`TimerChanges`] direct.

use std::collections::HashMap;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::time::DelayQueue;
use tokio_util::time::delay_queue::{Expired, Key};
use tracing::debug;

use crate::db::{ClientId, Command, Db, TimerChanges};
use crate::resp::Frame;

/// Redis's default number of databases.
pub const NUM_DBS: usize = 16;

/// Mailbox capacity (D1a). Each connection has at most one command in
/// flight, so this is a safety net rather than a working limit.
const MAILBOX_CAPACITY: usize = 1024;

/// A command, who sent it, and the channel to answer on.
#[derive(Debug)]
pub struct Request {
    pub client: ClientId,
    pub command: Command,
    pub reply: oneshot::Sender<Frame>,
}

/// What a connection can tell a DB actor.
#[derive(Debug)]
pub enum Message {
    Request(Request),
    /// The client disconnected while blocked: drop its waiter (D2d).
    Cancel(ClientId),
}

/// Handle to one DB actor. Cloning is cheap; SELECT swaps which one a
/// connection holds (D1).
pub type DbHandle = mpsc::Sender<Message>;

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

/// The actor loop: handle the next message or the next expired timer,
/// whichever comes first, one at a time.
async fn run(mut mailbox: mpsc::Receiver<Message>) {
    let mut shell = Shell::new();
    loop {
        tokio::select! {
            message = mailbox.recv() => match message {
                Some(message) => shell.handle(message),
                None => break, // every handle dropped
            },
            // An empty DelayQueue yields `None` at once; only poll it when
            // it holds timers.
            Some(expired) = shell.timers.next(), if !shell.timers.is_empty() => {
                shell.expire(expired);
            }
        }
    }
}

/// How far past its creation a `DelayQueue` may be used, and how far ahead
/// of now a timer is scheduled (D2k). `DelayQueue` panics on a deadline more
/// than 2^36 − 1 ms (~795 days) past its own clock. That clock only moves when
/// a timer fires, so it can lag far behind now; it is never behind the
/// queue's creation, though. With both limits at about half of 2^36 ms, every
/// deadline handed to the queue stays below its limit.
const TIMER_HORIZON: Duration = Duration::from_millis((1 << 35) - 1000);

/// A client's live timer.
#[derive(Debug)]
struct Timer {
    key: Key,
    /// The real deadline; the queued one may be earlier (D2k).
    deadline: Instant,
}

/// The actor's state: the core plus the timers of its blocked clients.
#[derive(Debug)]
struct Shell {
    db: Db,
    timers: DelayQueue<ClientId>,
    /// When `timers` was created (D2k).
    timers_created: Instant,
    /// Each client's live timer. A client has at most one (D2a).
    keys: HashMap<ClientId, Timer>,
}

impl Shell {
    fn new() -> Self {
        Self {
            db: Db::new(),
            timers: DelayQueue::new(),
            timers_created: Instant::now(),
            keys: HashMap::new(),
        }
    }

    fn handle(&mut self, message: Message) {
        match message {
            Message::Request(Request { client, command, reply }) => {
                let changes = self.db.execute(client, command, reply, now());
                self.apply(changes);
            }
            Message::Cancel(client) => {
                // A late Cancel (already served or timed out) changes nothing.
                if self.db.cancel(client) {
                    self.stop_timer(client);
                }
            }
        }
    }

    /// A timer fired: let the core time the client out (D2c).
    fn expire(&mut self, expired: Expired<ClientId>) {
        let key = expired.key();
        // The queue rounds deadlines up, so it never fires early; using the
        // deadline as a floor keeps the core's `deadline <= now` check true.
        let fired_at = expired.deadline().max(Instant::now()).into_std();
        let client = expired.into_inner();
        // This key is spent: forget it, or a later stop would remove whatever
        // timer reuses its slot.
        let live = match self.keys.get(&client) {
            Some(timer) if timer.key == key => self.keys.remove(&client),
            _ => None,
        };
        if self.db.time_out(client, fired_at) {
            return;
        }
        match live {
            // A capped timer fired before the real deadline: the core said
            // "not yet", so wait for the rest (D2k).
            Some(timer) if timer.deadline.into_std() > fired_at => {
                self.start_timer(client, timer.deadline);
            }
            _ => debug!(client, "timer fired for a client no longer waiting"),
        }
    }

    /// Follow the core's timer directions. Stops come first: when a client
    /// blocks again (D2i) the same call stops its old timer and starts its
    /// new one.
    fn apply(&mut self, changes: TimerChanges) {
        for client in changes.stop {
            self.stop_timer(client);
        }
        if let Some((client, deadline)) = changes.start {
            self.stop_timer(client); // never two timers for one client
            self.start_timer(client, Instant::from_std(deadline));
        }
    }

    /// Queue a timer for `deadline`, or for `TIMER_HORIZON` from now if that
    /// is sooner; `expire` re-arms it until the real deadline (D2k).
    fn start_timer(&mut self, client: ClientId, deadline: Instant) {
        let now = Instant::now();
        if now.duration_since(self.timers_created) >= TIMER_HORIZON {
            self.renew_timers(now);
        }
        let key = self.timers.insert_at(client, capped(deadline, now));
        self.keys.insert(client, Timer { key, deadline });
    }

    /// Move every live timer to a fresh `DelayQueue`, whose clock starts now
    /// (D2k). Runs at most once per `TIMER_HORIZON` (~397 days).
    fn renew_timers(&mut self, now: Instant) {
        let mut fresh = DelayQueue::with_capacity(self.keys.len());
        for (&client, timer) in &mut self.keys {
            timer.key = fresh.insert_at(client, capped(timer.deadline, now));
        }
        self.timers = fresh;
        self.timers_created = now;
    }

    fn stop_timer(&mut self, client: ClientId) {
        if let Some(timer) = self.keys.remove(&client) {
            self.timers.try_remove(&timer.key);
        }
    }
}

/// The time to queue a timer for: `deadline`, at most `TIMER_HORIZON` ahead.
fn capped(deadline: Instant, now: Instant) -> Instant {
    now.checked_add(TIMER_HORIZON).map_or(deadline, |limit| deadline.min(limit))
}

/// The current time for the core, read from tokio's clock so that tests can
/// pause it (D5d).
fn now() -> std::time::Instant {
    Instant::now().into_std()
}

/// Send `command` from `client` to `db` and wait for the reply. `None` means
/// the actor is gone (it only stops if it panicked), which callers report as
/// an error.
pub async fn call(db: &DbHandle, client: ClientId, command: Command) -> Option<Frame> {
    submit(db, client, command).await?.await.ok()
}

/// Send `command` and return the channel its reply will arrive on, without
/// waiting for it. Used for blocking commands, so the connection can watch
/// its socket meanwhile (D4c). `None` if the actor is gone.
pub async fn submit(
    db: &DbHandle,
    client: ClientId,
    command: Command,
) -> Option<oneshot::Receiver<Frame>> {
    let (reply, answer) = oneshot::channel();
    db.send(Message::Request(Request { client, command, reply })).await.ok()?;
    Some(answer)
}

/// Tell `db` that `client` disconnected while blocked (D2d).
pub async fn cancel(db: &DbHandle, client: ClientId) {
    // If the actor is gone, so is the waiter.
    let _ = db.send(Message::Cancel(client)).await;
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

    async fn ask(db: &DbHandle, command: Command) -> Option<Frame> {
        call(db, 1, command).await
    }

    #[tokio::test]
    async fn actor_executes_commands_in_order() {
        let db = spawn();
        assert_eq!(ask(&db, set("k", "v")).await, Some(Frame::Simple("OK".into())));
        assert_eq!(ask(&db, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn actors_do_not_share_data() {
        let dbs = spawn_all();
        assert_eq!(dbs.len(), NUM_DBS);
        ask(&dbs[0], set("k", "v")).await;
        assert_eq!(ask(&dbs[0], get("k")).await, Some(Frame::Bulk(b("v"))));
        assert_eq!(ask(&dbs[1], get("k")).await, Some(Frame::NullBulk));
    }

    #[tokio::test]
    async fn handles_to_the_same_actor_see_the_same_data() {
        let db = spawn();
        let other = db.clone();
        ask(&db, set("k", "v")).await;
        assert_eq!(ask(&other, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn concurrent_callers_are_serialized() {
        let db = spawn();
        let mut tasks = Vec::new();
        for i in 0..100 {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                ask(&db, set(&format!("k{i}"), "v")).await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.ok().flatten(), Some(Frame::Simple("OK".into())));
        }
        let keys: Vec<Bytes> = (0..100).map(|i| b(&format!("k{i}"))).collect();
        assert_eq!(
            ask(&db, Command::Exists { keys }).await,
            Some(Frame::Integer(100))
        );
    }

    #[tokio::test]
    async fn call_to_a_stopped_actor_returns_none() {
        let (tx, rx) = mpsc::channel::<Message>(1);
        drop(rx);
        assert_eq!(ask(&tx, get("k")).await, None);
    }

    // --- Blocking through the shell. Time is paused (D5d). -----------------

    use crate::db::Side;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn blpop(key: &str, timeout: Option<Duration>) -> Command {
        Command::BlockingPop { keys: vec![b(key)], side: Side::Left, timeout }
    }

    fn rpush(key: &str, value: &str) -> Command {
        Command::Push { key: b(key), side: Side::Right, values: vec![b(value)] }
    }

    fn popped(key: &str, value: &str) -> Frame {
        Frame::Array(vec![Frame::Bulk(b(key)), Frame::Bulk(b(value))])
    }

    /// Hand one request to a shell directly and return its reply channel.
    fn request(shell: &mut Shell, client: ClientId, command: Command) -> oneshot::Receiver<Frame> {
        let (reply, answer) = oneshot::channel();
        shell.handle(Message::Request(Request { client, command, reply }));
        answer
    }

    /// Wait (in paused time) for the next timer and let the shell handle it.
    async fn fire_next_timer(shell: &mut Shell) {
        let expired = shell.timers.next().await.expect("a timer is pending");
        shell.expire(expired);
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_client_times_out_at_its_deadline() {
        let db = spawn();
        let t0 = Instant::now();
        let mut answer = submit(&db, 1, blpop("k", Some(ms(500)))).await.unwrap();
        assert!(
            tokio::time::timeout(ms(499), &mut answer).await.is_err(),
            "no reply before the deadline"
        );
        assert_eq!(answer.await, Ok(Frame::NullArray));
        assert!(t0.elapsed() >= ms(500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_push_from_another_client_serves_a_blocked_one() {
        let db = spawn();
        let answer = submit(&db, 1, blpop("k", Some(ms(500)))).await.unwrap();
        assert_eq!(call(&db, 2, rpush("k", "v")).await, Some(Frame::Integer(1)));
        assert_eq!(answer.await, Ok(popped("k", "v")));
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_client_gets_nothing_and_the_element_stays() {
        let db = spawn();
        let _answer = submit(&db, 1, blpop("k", None)).await.unwrap();
        cancel(&db, 1).await;
        assert_eq!(call(&db, 2, rpush("k", "v")).await, Some(Frame::Integer(1)));
        assert_eq!(call(&db, 3, blpop("k", None)).await, Some(popped("k", "v")));
    }

    #[tokio::test(start_paused = true)]
    async fn trap_1_reblocking_stops_the_old_timer_before_starting_the_new_one() {
        // D2i: one call both stops client 1's old timer and starts its new
        // one. Applied in the wrong order, the new timer would be removed and
        // the client would wait forever.
        let mut shell = Shell::new();
        let t0 = Instant::now();
        let _old = request(&mut shell, 1, blpop("x", Some(ms(100))));
        let mut new = request(&mut shell, 1, blpop("y", Some(ms(500))));
        assert_eq!(shell.timers.len(), 1);
        let deadline = shell.timers.deadline(&shell.keys[&1].key);
        assert!(deadline >= t0 + ms(500) && deadline < t0 + ms(501), "the new deadline");
        fire_next_timer(&mut shell).await;
        assert!(t0.elapsed() >= ms(500), "the old 100 ms timer is gone");
        assert_eq!(new.try_recv(), Ok(Frame::NullArray));
        assert!(shell.keys.is_empty() && shell.timers.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn trap_2_a_successful_cancel_removes_the_timer_too() {
        let mut shell = Shell::new();
        let _answer = request(&mut shell, 1, blpop("k", Some(ms(100))));
        assert_eq!(shell.timers.len(), 1);
        shell.handle(Message::Cancel(1));
        assert!(shell.keys.is_empty(), "no key left for client 1");
        assert!(shell.timers.is_empty(), "no timer left to fire");
        // A late second Cancel is harmless.
        shell.handle(Message::Cancel(1));
    }

    #[tokio::test(start_paused = true)]
    async fn trap_3_a_fired_timer_is_forgotten() {
        // DelayQueue reuses a fired timer's slot. If client 1 kept its spent
        // key, stopping "client 1's timer" later would remove client 2's.
        let mut shell = Shell::new();
        let mut first = request(&mut shell, 1, blpop("k", Some(ms(100))));
        fire_next_timer(&mut shell).await;
        assert_eq!(first.try_recv(), Ok(Frame::NullArray));
        assert!(!shell.keys.contains_key(&1), "spent key forgotten");

        let t1 = Instant::now();
        let mut other = request(&mut shell, 2, blpop("other", Some(ms(1000))));
        let mut again = request(&mut shell, 1, blpop("k", None)); // no timer
        let mut pusher = request(&mut shell, 3, rpush("k", "v"));
        assert_eq!(pusher.try_recv(), Ok(Frame::Integer(1)));
        assert_eq!(again.try_recv(), Ok(popped("k", "v")));
        assert_eq!(shell.timers.len(), 1, "client 2's timer survives");
        fire_next_timer(&mut shell).await;
        assert!(t1.elapsed() >= ms(1000));
        assert_eq!(other.try_recv(), Ok(Frame::NullArray));
    }

    // --- Timeouts beyond DelayQueue's limit (D2k, BUG-001). ---------------

    const DAY: Duration = Duration::from_secs(86_400);

    #[tokio::test(start_paused = true)]
    async fn a_timeout_beyond_the_timer_limit_keeps_the_db_alive_d2k() {
        // 1e8 s (~3.2 years) and Redis's largest accepted timeout (~9.2e15 s)
        // are both past DelayQueue's ~795-day limit.
        let db = spawn();
        assert_eq!(call(&db, 9, set("before", "ok")).await, Some(Frame::Simple("OK".into())));
        let a = submit(&db, 1, blpop("k", Some(Duration::from_secs(100_000_000)))).await.unwrap();
        let _b = submit(&db, 2, blpop("k", Some(Duration::from_secs(9_200_000_000_000_000)))).await.unwrap();
        assert_eq!(call(&db, 9, get("before")).await, Some(Frame::Bulk(b("ok"))));
        assert_eq!(call(&db, 9, rpush("k", "v")).await, Some(Frame::Integer(1)));
        assert_eq!(a.await, Ok(popped("k", "v")));
    }

    #[tokio::test(start_paused = true)]
    async fn a_capped_timer_is_rearmed_until_the_real_deadline_d2k() {
        let mut shell = Shell::new();
        let t0 = Instant::now();
        let long = Duration::from_secs(1_000_000_000); // ~31.7 years
        let mut answer = request(&mut shell, 1, blpop("k", Some(long)));
        fire_next_timer(&mut shell).await;
        assert_eq!(
            answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty),
            "an early (capped) fire must not time the client out"
        );
        assert_eq!(shell.timers.len(), 1, "re-armed for the remainder");
        while shell.timers.len() == 1 {
            fire_next_timer(&mut shell).await;
        }
        assert_eq!(answer.try_recv(), Ok(Frame::NullArray));
        assert!(t0.elapsed() >= long);
        assert!(shell.keys.is_empty() && shell.timers.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_queue_that_never_fires_never_panics_d2k() {
        // DelayQueue measures its limit from its own clock, which only moves
        // when a timer fires. Clients that are always cancelled (or served)
        // before their timeout keep it stuck while real time moves on.
        let mut shell = Shell::new();
        let mut previous = None;
        let mut last = None;
        for client in 1..=8 {
            last = Some(request(&mut shell, client, blpop("k", Some(300 * DAY))));
            if let Some(previous) = previous {
                shell.handle(Message::Cancel(previous));
            }
            previous = Some(client);
            tokio::time::advance(200 * DAY).await;
        }
        let t_last = Instant::now() - 200 * DAY;
        fire_next_timer(&mut shell).await;
        assert_eq!(last.unwrap().try_recv(), Ok(Frame::NullArray));
        assert!(Instant::now() >= t_last + 300 * DAY);
    }

    #[tokio::test(start_paused = true)]
    async fn a_served_client_leaves_no_timer_behind() {
        let mut shell = Shell::new();
        let mut answer = request(&mut shell, 1, blpop("k", Some(ms(100))));
        request(&mut shell, 2, rpush("k", "v"));
        assert_eq!(answer.try_recv(), Ok(popped("k", "v")));
        assert!(shell.keys.is_empty() && shell.timers.is_empty());
    }
}
