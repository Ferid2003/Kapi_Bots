use std::{
    collections::{HashMap, VecDeque},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, sleep_until},
};

use crate::{
    kapi::{self, Call, Channel, Kapi},
    source::{self, Resolved, Track},
    stream,
};

const EMPTY_AFTER_JOIN: Duration = Duration::from_secs(60);
const EMPTY_AFTER_LEAVE: Duration = Duration::from_secs(10);
/// Songs autoplay will not pick again.
const HISTORY: usize = 200;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Repeat {
    #[default]
    Off,
    One,
    All,
}

impl Repeat {
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::One => "one",
            Self::All => "all",
        }
    }
}

impl FromStr for Repeat {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, ()> {
        [Self::Off, Self::One, Self::All].into_iter().find(|m| m.name() == s).ok_or(())
    }
}

/// What autoplay plays when the queue runs out; see `source::related`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Autoplay {
    #[default]
    Off,
    Artist,
    Genre,
    Random,
}

impl Autoplay {
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Artist => "artist",
            Self::Genre => "genre",
            Self::Random => "random",
        }
    }
}

impl FromStr for Autoplay {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, ()> {
        [Self::Off, Self::Artist, Self::Genre, Self::Random].into_iter().find(|m| m.name() == s).ok_or(())
    }
}

/// How the current track stopped.
#[derive(Clone, Copy, Debug)]
pub enum End {
    Finished,
    Skipped,
    /// Never replayed or re-queued, so a broken track cannot loop forever.
    Failed,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Next {
    Play(Track),
    /// The queue ran dry with autoplay on: look up a track for `mode` after the last of `played`, and none of them.
    FetchRelated { mode: Autoplay, played: Vec<Track> },
    Idle,
}

#[derive(Debug, PartialEq)]
pub enum Enqueued {
    Playing,
    Queued(usize),
}

/// The queue as a pure state machine: no I/O, the actor carries out each `Next`.
#[derive(Clone, Default)]
pub struct Queue {
    current: Option<Track>,
    upcoming: VecDeque<Track>,
    /// Every track that ended, oldest first, up to `HISTORY`.
    played: VecDeque<Track>,
    pub repeat: Repeat,
    pub autoplay: Autoplay,
}

impl Queue {
    pub fn current(&self) -> Option<&Track> {
        self.current.as_ref()
    }

    pub fn enqueue(&mut self, track: Track) -> Enqueued {
        if self.current.is_none() {
            self.current = Some(track);
            Enqueued::Playing
        } else {
            self.upcoming.push_back(track);
            Enqueued::Queued(self.upcoming.len())
        }
    }

    pub fn advance(&mut self, end: End) -> Next {
        let Some(done) = self.current.take() else { return Next::Idle };
        if self.played.len() == HISTORY {
            self.played.pop_front();
        }
        self.played.push_back(done.clone());
        match (end, self.repeat) {
            (End::Failed, _) => {},
            (End::Finished, Repeat::One) => {
                self.current = Some(done.clone());
                return Next::Play(done);
            },
            (_, Repeat::All) => self.upcoming.push_back(done.clone()),
            (End::Finished | End::Skipped, Repeat::Off | Repeat::One) => {},
        }
        match self.upcoming.pop_front() {
            Some(next) => {
                self.current = Some(next.clone());
                Next::Play(next)
            },
            None if self.autoplay == Autoplay::Off => Next::Idle,
            None => Next::FetchRelated { mode: self.autoplay, played: self.played.iter().cloned().collect() },
        }
    }

    /// What comes next if the current track finishes on its own.
    pub fn peek(&self) -> Next {
        self.clone().advance(End::Finished)
    }

    pub fn view(&self) -> String {
        let mut s = format!("Queue (repeat: {}, autoplay: {})\n", self.repeat.name(), self.autoplay.name());
        s += &self.current.as_ref().map_or("(idle)".into(), |t| format!("Playing: {}", t.title));
        for (i, t) in self.upcoming.iter().take(10).enumerate() {
            s += &format!("\n{}. {}", i + 1, t.title);
        }
        if self.upcoming.len() > 10 {
            s += &format!("\n...and {} more", self.upcoming.len() - 10);
        }
        s
    }
}

pub enum Cmd {
    /// The lookup, when the caller already ran it, is used only if the track plays now.
    Enqueue(Track, Option<Resolved>, oneshot::Sender<Enqueued>),
    Skip,
    Stop,
    Queue(oneshot::Sender<String>),
    NowPlaying(oneshot::Sender<Option<Track>>),
    Repeat(Repeat),
    Autoplay(Autoplay),
    /// The song's stream ended; ignored unless `epoch` is still current.
    TrackEnded { epoch: u64, failed: bool },
    /// Autoplay lookup result; ignored unless `epoch` is still current.
    Related { epoch: u64, track: Option<Track> },
    /// People in the bot's call.
    Occupancy(usize),
    /// The server ended this call.
    Closed(Call),
    /// Connected to Kapi again: the call is gone, the queue is not.
    Rejoin,
}

#[derive(Clone)]
pub struct PlayerHandle {
    tx: mpsc::Sender<Cmd>,
    /// The voice channel it plays in.
    channel: Channel,
}

impl PlayerHandle {
    pub async fn send(&self, cmd: Cmd) {
        let _ = self.tx.send(cmd).await;
    }

    /// `None` when the player stopped before answering.
    pub async fn ask<T>(&self, cmd: impl FnOnce(oneshot::Sender<T>) -> Cmd) -> Option<T> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(cmd(tx)).await.ok()?;
        rx.await.ok()
    }
}

/// One player per server, by server id.
#[derive(Clone, Default)]
pub struct Players(Arc<Mutex<HashMap<String, PlayerHandle>>>);

impl Players {
    pub async fn get(&self, server: &str) -> Option<PlayerHandle> {
        self.0.lock().await.get(server).cloned()
    }

    /// Joins `voice` and starts a player that writes in the channel `text`, or returns the server's running one.
    /// `Err` is a message for the user.
    pub async fn get_or_spawn(
        &self,
        kapi: &Arc<Kapi>,
        server: &str,
        voice: &Channel,
        text: &str,
    ) -> Result<PlayerHandle, String> {
        // ponytail: one lock across the join serialises play for every server; per-server locks if that ever matters.
        let mut players = self.0.lock().await;
        if let Some(p) = players.get(server) {
            if p.channel.id == voice.id {
                return Ok(p.clone());
            }
            return Err(format!("I'm already playing in {}.", p.channel.name));
        }
        let call = kapi.join(&voice.id).await.map_err(|e| format!("Could not join {}: {e}", voice.name))?;

        let (tx, rx) = mpsc::channel(32);
        let handle = PlayerHandle { tx: tx.clone(), channel: voice.clone() };
        let actor = Actor {
            queue: Queue::default(),
            call,
            playing: None,
            ahead: None,
            epoch: 0,
            voice: voice.id.clone(),
            text: text.to_owned(),
            kapi: kapi.clone(),
            tx,
        };
        let people = kapi.server(server).map_or(0, |s| s.people_in(&voice.id));
        let (registry, me, server) = (self.clone(), handle.clone(), server.to_owned());
        players.insert(server.clone(), handle.clone());
        tokio::spawn(async move {
            // Leaves before deregistering, so a new play cannot join a call this is still tearing down.
            actor.run(rx, people).await;
            registry.0.lock().await.retain(|_, p| !p.tx.same_channel(&me.tx));
            tracing::info!("player for {server} stopped");
        });
        Ok(handle)
    }

    /// Tells every player who is in its call now.
    pub async fn occupancy(&self, kapi: &Kapi) {
        for (server, p) in self.all().await {
            p.send(Cmd::Occupancy(kapi.server(&server).map_or(0, |s| s.people_in(&p.channel.id)))).await;
        }
    }

    pub async fn closed(&self, call: Call) {
        for (_, p) in self.all().await {
            p.send(Cmd::Closed(call)).await;
        }
    }

    pub async fn rejoin(&self) {
        for (_, p) in self.all().await {
            p.send(Cmd::Rejoin).await;
        }
    }

    async fn all(&self) -> Vec<(String, PlayerHandle)> {
        self.0.lock().await.iter().map(|(s, p)| (s.clone(), p.clone())).collect()
    }
}

/// The lookup for what comes next, started while the current track plays.
struct Ahead {
    next: Next,
    task: JoinHandle<Option<(Track, Resolved)>>,
}

impl Drop for Ahead {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Actor {
    queue: Queue,
    call: Call,
    playing: Option<JoinHandle<()>>,
    ahead: Option<Ahead>,
    /// Bumped on every playback change, so news about an earlier song is dropped.
    epoch: u64,
    voice: String,
    text: String,
    kapi: Arc<Kapi>,
    tx: mpsc::Sender<Cmd>,
}

impl Actor {
    async fn run(mut self, mut rx: mpsc::Receiver<Cmd>, people: usize) {
        let mut leave_at = (people == 0).then(|| Instant::now() + EMPTY_AFTER_JOIN);
        loop {
            self.look_ahead();
            let empty_timer = async {
                match leave_at {
                    Some(at) => sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let cmd = tokio::select! {
                cmd = rx.recv() => cmd,
                () = empty_timer => {
                    self.say("Everyone left the call, leaving.").await;
                    break;
                },
            };
            match cmd {
                None | Some(Cmd::Stop) => break,
                Some(Cmd::Enqueue(track, resolved, reply)) => {
                    let enqueued = self.queue.enqueue(track.clone());
                    if enqueued == Enqueued::Playing {
                        self.play(&track, resolved).await;
                    }
                    let _ = reply.send(enqueued);
                },
                Some(Cmd::Skip) =>
                    if self.queue.current().is_some() {
                        let next = self.queue.advance(End::Skipped);
                        self.go(next).await;
                    },
                Some(Cmd::Queue(reply)) => drop(reply.send(self.queue.view())),
                Some(Cmd::NowPlaying(reply)) => drop(reply.send(self.queue.current().cloned())),
                Some(Cmd::Repeat(r)) => self.queue.repeat = r,
                Some(Cmd::Autoplay(mode)) => self.queue.autoplay = mode,
                Some(Cmd::TrackEnded { epoch, .. }) if epoch != self.epoch => {},
                Some(Cmd::TrackEnded { failed, .. }) => {
                    if failed && let Some(t) = self.queue.current() {
                        let msg = format!("Could not play {}, skipping.", t.title);
                        self.say(&msg).await;
                    }
                    let next = self.queue.advance(if failed { End::Failed } else { End::Finished });
                    self.go(next).await;
                },
                Some(Cmd::Related { epoch, track }) if epoch == self.epoch => match track {
                    Some(t) => self.autoplay(t, None).await,
                    None => self.say("Queue finished, found nothing related to autoplay.").await,
                },
                Some(Cmd::Related { .. }) => {},
                Some(Cmd::Occupancy(0)) => {
                    leave_at.get_or_insert_with(|| Instant::now() + EMPTY_AFTER_LEAVE);
                },
                Some(Cmd::Occupancy(_)) => leave_at = None,
                Some(Cmd::Closed(call)) if call == self.call => break,
                Some(Cmd::Closed(_)) => {},
                Some(Cmd::Rejoin) => match self.kapi.join(&self.voice).await {
                    Ok(call) => {
                        self.call = call;
                        // People need a few seconds to come back too. `Occupancy` follows and stops this if they are here.
                        leave_at = Some(Instant::now() + EMPTY_AFTER_JOIN);
                        // ponytail: the song starts over; keep its position and use ffmpeg's -ss if that bothers anyone.
                        if let Some(t) = self.queue.current().cloned() {
                            self.play(&t, None).await;
                        }
                    },
                    Err(e) if e == kapi::LOST => {}, // the next connection sends another `Rejoin`
                    Err(e) => {
                        self.say(&format!("Could not get back into the call: {e}")).await;
                        break;
                    },
                },
            }
        }
        self.stop().await;
        self.kapi.tell(self.call, "voice.leave").await;
    }

    /// Starts looking up what comes next, unless that lookup already runs.
    fn look_ahead(&mut self) {
        let next = self.queue.peek();
        if self.ahead.as_ref().is_some_and(|a| a.next == next) {
            return;
        }
        let task = match next.clone() {
            Next::Play(t) => Some(tokio::spawn(async move {
                let r = source::lookup(&t).await?;
                Some((t, r))
            })),
            Next::FetchRelated { mode, played } => Some(tokio::spawn(async move {
                let t = source::related(mode, &played).await?;
                let r = source::lookup(&t).await?;
                Some((t, r))
            })),
            Next::Idle => None,
        };
        self.ahead = task.map(|task| Ahead { next, task });
    }

    /// The lookup for `next` if it has finished. Never waits on yt-dlp: an unfinished one is left to `look_ahead`.
    async fn take_ahead(&mut self, next: &Next) -> Option<(Track, Resolved)> {
        let mut ahead = self.ahead.take_if(|a| a.next == *next && a.task.is_finished())?;
        (&mut ahead.task).await.ok().flatten()
    }

    async fn go(&mut self, next: Next) {
        let ready = self.take_ahead(&next).await;
        match (next, ready) {
            (Next::Play(t), ready) => {
                self.play(&t, ready.map(|(_, r)| r)).await;
                self.say(&format!("Now playing: {}", t.title)).await;
            },
            (Next::FetchRelated { .. }, Some((t, r))) => self.autoplay(t, Some(r)).await,
            (Next::FetchRelated { mode, played }, None) => {
                self.stop().await;
                let (epoch, tx) = (self.epoch, self.tx.clone());
                tokio::spawn(async move {
                    let track = source::related(mode, &played).await;
                    let _ = tx.send(Cmd::Related { epoch, track }).await;
                });
            },
            (Next::Idle, _) => {
                self.stop().await;
                self.say("Queue finished.").await;
            },
        }
    }

    async fn autoplay(&mut self, track: Track, resolved: Option<Resolved>) {
        self.queue.enqueue(track.clone());
        self.play(&track, resolved).await;
        self.say(&format!("Autoplay: {}", track.title)).await;
    }

    async fn play(&mut self, track: &Track, resolved: Option<Resolved>) {
        self.stop().await;
        let (kapi, call, track, tx, epoch) =
            (self.kapi.clone(), self.call, track.clone(), self.tx.clone(), self.epoch);
        self.playing = Some(tokio::spawn(async move {
            let ok = stream::play(&kapi, call, &track, resolved).await;
            // Without its connection nobody heard this end, or the network caused it: `Rejoin` starts the song over.
            if kapi.is_current(call) {
                let _ = tx.send(Cmd::TrackEnded { epoch, failed: !ok }).await;
            }
        }));
    }

    async fn stop(&mut self) {
        self.epoch += 1;
        if let Some(song) = self.playing.take() {
            // Wait until it is really gone: a packet sent after the clear would break the next song's clock.
            song.abort();
            let _ = song.await;
            self.kapi.tell(self.call, "voice.clear").await;
        }
    }

    async fn say(&self, msg: &str) {
        self.kapi.say(&self.text, msg).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(id: &str) -> Track {
        let url = format!("https://youtu.be/{id}");
        Track { title: id.to_uppercase(), url, id: id.into(), artist: String::new(), secs: None }
    }

    fn queue(repeat: Repeat, autoplay: Autoplay, ids: &[&str]) -> Queue {
        let mut q = Queue { repeat, autoplay, ..Queue::default() };
        for id in ids {
            q.enqueue(t(id));
        }
        q
    }

    #[test]
    fn first_track_plays_and_later_ones_get_queue_positions() {
        let mut q = Queue::default();
        assert_eq!(q.enqueue(t("a")), Enqueued::Playing);
        assert_eq!(q.enqueue(t("b")), Enqueued::Queued(1));
        assert_eq!(q.enqueue(t("c")), Enqueued::Queued(2));
        assert_eq!(q.current(), Some(&t("a")));
    }

    #[test]
    fn repeat_off_plays_in_order_then_idles() {
        let mut q = queue(Repeat::Off, Autoplay::Off, &["a", "b", "c"]);
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
        assert_eq!(q.advance(End::Skipped), Next::Play(t("c")));
        assert_eq!(q.advance(End::Finished), Next::Idle);
        assert_eq!(q.current(), None);
        assert_eq!(q.advance(End::Skipped), Next::Idle);
    }

    #[test]
    fn repeat_one_replays_until_skipped() {
        let mut q = queue(Repeat::One, Autoplay::Off, &["a", "b"]);
        assert_eq!(q.advance(End::Finished), Next::Play(t("a")));
        assert_eq!(q.advance(End::Finished), Next::Play(t("a")));
        assert_eq!(q.advance(End::Skipped), Next::Play(t("b")));
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
    }

    #[test]
    fn repeat_all_cycles_the_queue_and_skip_keeps_the_track() {
        let mut q = queue(Repeat::All, Autoplay::Artist, &["a", "b"]);
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
        assert_eq!(q.advance(End::Skipped), Next::Play(t("a")));
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
    }

    #[test]
    fn failed_track_is_dropped_even_under_repeat() {
        let mut q = queue(Repeat::One, Autoplay::Off, &["a", "b"]);
        assert_eq!(q.advance(End::Failed), Next::Play(t("b")));
        let mut q = queue(Repeat::All, Autoplay::Off, &["a"]);
        assert_eq!(q.advance(End::Failed), Next::Idle);
    }

    #[test]
    fn autoplay_asks_for_a_track_in_its_mode_after_the_last_one_that_was_never_played() {
        let mut q = queue(Repeat::Off, Autoplay::Genre, &["a", "b"]);
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
        let fetch = |played: &[&str]| Next::FetchRelated {
            mode: Autoplay::Genre,
            played: played.iter().map(|id| t(id)).collect(),
        };
        assert_eq!(q.advance(End::Finished), fetch(&["a", "b"]));
        assert_eq!(q.current(), None);
        // The related track arrives through the normal enqueue path.
        assert_eq!(q.enqueue(t("r")), Enqueued::Playing);
        assert_eq!(q.current(), Some(&t("r")));
        assert_eq!(q.advance(End::Skipped), fetch(&["a", "b", "r"]));
    }

    #[test]
    fn autoplay_mode_set_mid_song_decides_what_follows_it() {
        for mode in [Autoplay::Artist, Autoplay::Genre, Autoplay::Random] {
            let mut q = queue(Repeat::Off, Autoplay::Off, &["a"]);
            assert_eq!(q.peek(), Next::Idle);
            q.autoplay = mode;
            assert_eq!(q.peek(), Next::FetchRelated { mode, played: vec![t("a")] });
            q.autoplay = Autoplay::Off;
            assert_eq!(q.advance(End::Finished), Next::Idle);
        }
    }

    #[test]
    fn autoplay_history_keeps_the_latest_tracks() {
        let mut q = queue(Repeat::Off, Autoplay::Artist, &[]);
        let mut next = Next::Idle;
        for i in 0..=HISTORY {
            q.enqueue(t(&i.to_string()));
            next = q.advance(End::Finished);
        }
        let Next::FetchRelated { played, .. } = next else { panic!("{next:?}") };
        assert_eq!(played.len(), HISTORY);
        assert_eq!(played.first(), Some(&t("1")));
        assert_eq!(played.last(), Some(&t(&HISTORY.to_string())));
    }

    #[test]
    fn peek_shows_what_plays_after_the_current_track_finishes() {
        let mut q = queue(Repeat::Off, Autoplay::Off, &["a", "b"]);
        assert_eq!(q.peek(), Next::Play(t("b")));
        assert_eq!(q.current(), Some(&t("a")));
        assert_eq!(q.advance(End::Finished), Next::Play(t("b")));
        assert_eq!(queue(Repeat::One, Autoplay::Off, &["a", "b"]).peek(), Next::Play(t("a")));
        assert_eq!(queue(Repeat::All, Autoplay::Off, &["a"]).peek(), Next::Play(t("a")));
        assert_eq!(
            queue(Repeat::Off, Autoplay::Random, &["a"]).peek(),
            Next::FetchRelated { mode: Autoplay::Random, played: vec![t("a")] }
        );
        assert_eq!(queue(Repeat::Off, Autoplay::Off, &["a"]).peek(), Next::Idle);
        assert_eq!(Queue::default().peek(), Next::Idle);
    }

    #[test]
    fn view_lists_current_and_upcoming_with_modes() {
        let q = queue(Repeat::All, Autoplay::Artist, &["a", "b"]);
        assert_eq!(q.view(), "Queue (repeat: all, autoplay: artist)\nPlaying: A\n1. B");
        assert!(Queue::default().view().starts_with("Queue (repeat: off, autoplay: off)"));
        assert!(Queue::default().view().ends_with("(idle)"));
    }
}
