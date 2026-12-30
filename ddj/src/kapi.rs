//! Kapi's bot protocol, as far as a bot that plays sound needs it: one WebSocket with JSON-RPC requests, events and
//! Opus packets. The contract is docs/bots.md in the Kapi repo. Nothing in this file is about music.

use std::{
    collections::HashMap,
    sync::{Mutex, RwLock},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::{self, mpsc, oneshot},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_tungstenite::{connect_async, tungstenite::Message as Frame};

/// The server pings every 30 s, so this much silence means the connection is dead, even if nothing closed it.
const SILENCE: Duration = Duration::from_secs(70);
const CONNECT: Duration = Duration::from_secs(20);
const MAX_WAIT: Duration = Duration::from_secs(60);
/// Media kind: one Opus packet.
const VOICE: u8 = 1;
/// The request id of `hello`; the others count from 1.
const HELLO: u64 = 0;
/// The reason a request fails when it isn't the server's.
pub const LOST: &str = "the connection to Kapi was lost";

#[derive(Clone, Debug, Deserialize)]
pub struct Server {
    pub id: String,
    pub channels: Vec<Channel>,
    pub members: Vec<Member>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Channel {
    pub id: String,
    pub name: String,
    /// Who is in the call, for a voice channel.
    #[serde(default)]
    pub participants: Vec<Participant>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Participant {
    pub name: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Member {
    pub name: String,
    pub bot: bool,
}

impl Server {
    /// The voice channel `name` is in.
    pub fn call_of(&self, name: &str) -> Option<&Channel> {
        self.channels.iter().find(|c| c.participants.iter().any(|p| p.name == name))
    }

    /// People, not bots, in a call.
    pub fn people_in(&self, channel: &str) -> usize {
        let is_bot = |name: &str| self.members.iter().any(|m| m.bot && m.name == name);
        let call = self.channels.iter().find(|c| c.id == channel);
        call.map_or(0, |c| c.participants.iter().filter(|p| !is_bot(&p.name)).count())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub server_id: String,
    pub channel_id: String,
    pub author: Member,
    /// What follows the bot's name, when the message is addressed to it.
    pub command: Option<String>,
}

pub enum Event {
    /// Connected, for the first time or again. Calls from before are gone.
    Ready,
    /// `servers()` changed.
    Servers,
    Message(Message),
    /// A call ended, and it wasn't our doing.
    CallClosed(Call),
}

/// A call number is only good for the connection it was given on.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Call {
    number: u16,
    connection: u64,
}

struct Live {
    out: mpsc::Sender<Frame>,
    waiting: HashMap<u64, oneshot::Sender<Result<Value, Value>>>,
    next_id: u64,
}

#[derive(Default)]
struct State {
    live: Option<Live>,
    connection: u64,
}

#[derive(Default)]
pub struct Kapi {
    state: Mutex<State>,
    servers: RwLock<Vec<Server>>,
    /// Requests refused as too many go again one at a time, in the order they came.
    refused: sync::Mutex<()>,
}

impl Kapi {
    pub fn server(&self, id: &str) -> Option<Server> {
        self.servers.read().unwrap().iter().find(|s| s.id == id).cloned()
    }

    /// `Err` is the server's reason, fit to show to people, or `LOST`. One request too many waits: a lost
    /// `voice.clear` would silence the next song, and a lost `voice.leave` would leave the bot in the call.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, String> {
        let connection = self.state.lock().unwrap().connection;
        let mut turn = None;
        loop {
            let error = match self.ask(method, &params).await? {
                Ok(result) => return Ok(result),
                Err(error) => error,
            };
            let Some(ms) = error["data"]["retryAfterMs"].as_u64() else {
                return Err(error["message"].as_str().unwrap_or("no reason given").to_owned());
            };
            if turn.is_none() {
                turn = Some(self.refused.lock().await);
            }
            sleep(Duration::from_millis(ms)).await;
            if self.state.lock().unwrap().connection != connection {
                return Err(LOST.into()); // a call number in `params` now means another call
            }
        }
    }

    /// One try. The outer `Err` is `LOST`, the inner one the server's error.
    async fn ask(&self, method: &str, params: &Value) -> Result<Result<Value, Value>, String> {
        let (tx, answer) = oneshot::channel();
        let (out, frame) = {
            let mut state = self.state.lock().unwrap();
            let live = state.live.as_mut().ok_or(LOST)?;
            let id = live.next_id;
            live.next_id += 1;
            live.waiting.insert(id, tx);
            (live.out.clone(), json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
        };
        out.send(Frame::text(frame.to_string())).await.map_err(|_| LOST)?;
        answer.await.map_err(|_| LOST.into())
    }

    /// An "@" from a song title must not ping anyone, so names get an invisible space after it.
    pub async fn say(&self, channel: &str, text: &str) {
        let text = text.replace('@', "@\u{200b}");
        if let Err(e) = self.request("messages.send", json!({ "channelId": channel, "text": text })).await {
            tracing::warn!("say in {channel}: {e}");
        }
    }

    pub async fn join(&self, channel: &str) -> Result<Call, String> {
        let joined = self.request("voice.join", json!({ "channelId": channel })).await?;
        let number = joined["call"].as_u64().and_then(|n| n.try_into().ok()).ok_or("an answer without a call number")?;
        Ok(Call { number, connection: self.state.lock().unwrap().connection })
    }

    /// `voice.leave` or `voice.clear`.
    pub async fn tell(&self, call: Call, method: &str) {
        if self.is_current(call)
            && let Err(e) = self.request(method, json!({ "call": call.number })).await
        {
            tracing::debug!("{method}: {e}");
        }
    }

    /// Sends one Opus packet to be heard at `ms`. Waits while the network is behind; dropped once the call is gone.
    pub async fn play(&self, call: Call, ms: u32, opus: &[u8]) {
        let Some(out) = self.out(call) else { return };
        let mut frame = Vec::with_capacity(12 + opus.len());
        frame.extend([VOICE, 0]);
        frame.extend(call.number.to_be_bytes());
        frame.extend([0; 4]);
        frame.extend(ms.to_be_bytes());
        frame.extend(opus);
        let _ = out.send(Frame::binary(frame)).await;
    }

    /// Whether the connection `call` was made on is still up.
    pub fn is_current(&self, call: Call) -> bool {
        self.out(call).is_some()
    }

    fn out(&self, call: Call) -> Option<mpsc::Sender<Frame>> {
        let state = self.state.lock().unwrap();
        state.live.as_ref().filter(|_| state.connection == call.connection).map(|l| l.out.clone())
    }

    /// Stays connected until the server says not to come back, and returns why.
    /// `events` has no limit: waiting for room here would also hold up the answers that whoever handles them waits for.
    pub async fn run(&self, url: &str, hello: Value, events: &mpsc::UnboundedSender<Event>) -> String {
        let url = format!("{}/bot/v1", url.trim_end_matches('/'));
        let mut wait = Duration::from_secs(1);
        loop {
            let ended = self.connection(&url, &hello, events, &mut wait).await;
            self.state.lock().unwrap().live = None; // fails the requests that still wait
            match ended {
                Ok(why) => return why,
                Err(why) => tracing::warn!("{why}; trying again in {} s", wait.as_secs()),
            }
            sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
        }
    }

    /// One connection: `Ok` when it must not be tried again, `Err` when it may.
    async fn connection(
        &self,
        url: &str,
        hello: &Value,
        events: &mpsc::UnboundedSender<Event>,
        wait: &mut Duration,
    ) -> Result<String, String> {
        let (ws, _) = timeout(CONNECT, connect_async(url))
            .await
            .map_err(|_| "no answer from Kapi".to_owned())?
            .map_err(|e| format!("can't connect to Kapi: {e}"))?;
        let (mut sink, mut frames) = ws.split();
        let (out, mut outgoing) = mpsc::channel::<Frame>(64);
        let hello = json!({ "jsonrpc": "2.0", "id": HELLO, "method": "hello", "params": hello });
        out.send(Frame::text(hello.to_string())).await.map_err(|e| e.to_string())?;
        // Ends with this connection, even while it waits for a dead network: whoever waits for room in `out` has to go on.
        let mut writer = JoinSet::new();
        writer.spawn(async move {
            while let Some(f) = outgoing.recv().await {
                if sink.send(f).await.is_err() {
                    break;
                }
            }
        });
        let mut refused = None;
        loop {
            let frame = timeout(SILENCE, frames.next()).await.map_err(|_| "Kapi went silent".to_owned())?;
            let text = match frame {
                Some(Ok(Frame::Text(text))) => text,
                Some(Ok(Frame::Close(Some(c)))) if [4001, 4002, 4004].contains(&u16::from(c.code)) =>
                    return Ok(refused.unwrap_or_else(|| c.reason.to_string())),
                Some(Ok(Frame::Close(_))) | None => return Err("Kapi closed the connection".into()),
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(format!("connection lost: {e}")),
            };
            let Ok(mut m) = serde_json::from_str::<Value>(&text) else { continue };
            let error = m["error"]["message"].as_str().map(str::to_owned);
            if m["id"] == HELLO {
                if error.is_some() {
                    refused = error;
                    continue;
                }
                let me = &m["result"];
                tracing::info!("connected as {} with {}", me["name"], me["modules"]);
                self.learn(m["result"]["servers"].take());
                {
                    let mut state = self.state.lock().unwrap();
                    state.connection += 1;
                    state.live = Some(Live { out: out.clone(), waiting: HashMap::new(), next_id: HELLO + 1 });
                }
                *wait = Duration::from_secs(1);
                let _ = events.send(Event::Ready);
            } else if let Some(id) = m["id"].as_u64() {
                let waiting = self.state.lock().unwrap().live.as_mut().and_then(|l| l.waiting.remove(&id));
                if let Some(tx) = waiting {
                    let _ = tx.send(if error.is_some() { Err(m["error"].take()) } else { Ok(m["result"].take()) });
                }
            } else if let Some(event) = self.event(&mut m) {
                let _ = events.send(event);
            }
        }
    }

    /// `None` for everything this bot has no use for, including events added to the protocol later.
    fn event(&self, m: &mut Value) -> Option<Event> {
        let mut params = m["params"].take();
        match m["method"].as_str()? {
            "servers.changed" => {
                self.learn(params["servers"].take());
                Some(Event::Servers)
            },
            "messages.created" => serde_json::from_value(params).ok().map(Event::Message),
            "voice.closed" => {
                tracing::info!("call closed: {}", params["reason"]);
                let number = params["call"].as_u64()?.try_into().ok()?;
                Some(Event::CallClosed(Call { number, connection: self.state.lock().unwrap().connection }))
            },
            "media.error" => {
                tracing::warn!("Kapi dropped sound: {}", params["reason"]);
                None
            },
            _ => None,
        }
    }

    fn learn(&self, servers: Value) {
        match serde_json::from_value(servers) {
            Ok(s) => *self.servers.write().unwrap() = s,
            Err(e) => tracing::error!("servers: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_counts_people_but_not_bots() {
        let s: Server = serde_json::from_value(json!({
            "id": "s", "name": "S",
            "channels": [
                { "id": "t", "name": "general", "type": "text", "canSend": true },
                { "id": "v", "name": "Voice", "type": "voice", "participants": [{ "name": "ann", "muted": true }, { "name": "DDJ" }] },
            ],
            "members": [{ "name": "ann", "online": true, "bot": false }, { "name": "DDJ", "online": true, "bot": true }],
        }))
        .unwrap();
        assert_eq!(s.people_in("v"), 1);
        assert_eq!(s.people_in("t"), 0);
        assert_eq!(s.call_of("ann").map(|c| c.name.as_str()), Some("Voice"));
        assert!(s.call_of("bob").is_none());
    }

    #[tokio::test]
    async fn one_request_too_many_goes_again_and_other_refusals_are_told() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", server.local_addr().unwrap());
        tokio::spawn(async move {
            let mut ws = tokio_tungstenite::accept_async(server.accept().await.unwrap().0).await.unwrap();
            let mut busy = true;
            while let Some(Ok(Frame::Text(text))) = ws.next().await {
                let m: Value = serde_json::from_str(&text).unwrap();
                let answer = match m["method"].as_str().unwrap() {
                    "hello" => json!({ "id": m["id"], "result": { "servers": [] } }),
                    "voice.clear" if std::mem::take(&mut busy) =>
                        json!({ "id": m["id"], "error": { "code": 429, "message": "wait", "data": { "retryAfterMs": 5 } } }),
                    "voice.clear" => json!({ "id": m["id"], "result": "done" }),
                    _ => json!({ "id": m["id"], "error": { "code": 403, "message": "no" } }),
                };
                ws.send(Frame::text(answer.to_string())).await.unwrap();
            }
        });
        let (kapi, (tx, mut events)) = (std::sync::Arc::new(Kapi::default()), mpsc::unbounded_channel());
        assert_eq!(kapi.request("voice.clear", json!({})).await, Err(LOST.into()));
        let k = kapi.clone();
        tokio::spawn(async move { k.run(&url, json!({}), &tx).await });
        assert!(matches!(events.recv().await, Some(Event::Ready)));
        assert_eq!(kapi.request("voice.clear", json!({})).await, Ok("done".into()));
        assert_eq!(kapi.request("voice.join", json!({})).await, Err("no".into()));
    }
}
