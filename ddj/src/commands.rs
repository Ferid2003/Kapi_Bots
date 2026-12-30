use std::sync::Arc;

use crate::{
    kapi::{Channel, Kapi, Message},
    player::{Cmd, Enqueued, Players},
    source,
};

const HELP: &str = "Commands: play <song or URL>, skip, queue, np, repeat off|one|all, \
                    autoplay off|artist|genre|random, stop";
const IDLE: &str = "Nothing playing.";

/// Carries out a message that is addressed to the bot, and answers it.
pub async fn handle(kapi: Arc<Kapi>, players: Players, m: Message) {
    let Some(command) = m.command.as_deref().filter(|_| !m.author.bot) else { return };
    let reply = run(&kapi, &players, &m, command).await;
    kapi.say(&m.channel_id, &reply).await;
}

async fn run(kapi: &Arc<Kapi>, players: &Players, m: &Message, command: &str) -> String {
    let (name, rest) = command.split_once(char::is_whitespace).unwrap_or((command, ""));
    let (name, rest) = (name.to_lowercase(), rest.trim());
    if name == "play" {
        if rest.is_empty() {
            return "Play what? For example: play never gonna give you up".into();
        }
        let server = kapi.server(&m.server_id);
        let Some(voice) = server.as_ref().and_then(|s| s.call_of(&m.author.name)) else {
            return "Join a voice channel first.".into();
        };
        return play(kapi, players, m, voice, rest).await;
    }
    if !["skip", "queue", "np", "repeat", "autoplay", "stop"].contains(&name.as_str()) {
        return HELP.into();
    }
    let Some(p) = players.get(&m.server_id).await else { return IDLE.into() };
    match name.as_str() {
        "skip" => {
            p.send(Cmd::Skip).await;
            "Skipped.".into()
        },
        "queue" => p.ask(Cmd::Queue).await.unwrap_or_else(|| IDLE.into()),
        "np" => match p.ask(Cmd::NowPlaying).await.flatten() {
            Some(t) => format!("Now playing: {}\n{}", t.title, t.url),
            None => IDLE.into(),
        },
        "repeat" => match rest.to_lowercase().parse() {
            Ok(mode) => {
                p.send(Cmd::Repeat(mode)).await;
                format!("Repeat: {}", mode.name())
            },
            Err(()) => "repeat off, one or all?".into(),
        },
        "autoplay" => match rest.to_lowercase().parse() {
            Ok(mode) => {
                p.send(Cmd::Autoplay(mode)).await;
                format!("Autoplay: {}", mode.name())
            },
            Err(()) => "autoplay off, artist, genre or random?".into(),
        },
        _ => {
            p.send(Cmd::Stop).await;
            "Stopped.".into()
        },
    }
}

async fn play(kapi: &Arc<Kapi>, players: &Players, m: &Message, voice: &Channel, query: &str) -> String {
    let nothing = || format!("Nothing found, or the site refused to play it: {query}");
    let join = players.get_or_spawn(kapi, &m.server_id, voice, &m.channel_id);
    let (track, resolved, player) = if players.get(&m.server_id).await.is_none() {
        // The first song: look it up in full while joining voice, so it starts as soon as both are done.
        let (found, player) = tokio::join!(source::fetch(query), join);
        let Some((track, resolved)) = found else {
            // Leave the call this joined for nothing, unless another play started a song meanwhile.
            if let Ok(p) = player
                && p.ask(Cmd::NowPlaying).await.flatten().is_none()
            {
                p.send(Cmd::Stop).await;
            }
            return nothing();
        };
        (track, Some(resolved), player)
    } else {
        // Queued behind a playing song: the cheaper search answers sooner, and look-ahead looks it up later.
        let Some(track) = source::resolve(query).await else { return nothing() };
        (track, None, join.await)
    };
    let player = match player {
        Ok(p) => p,
        Err(msg) => return msg,
    };
    match player.ask(|tx| Cmd::Enqueue(track.clone(), resolved, tx)).await {
        Some(Enqueued::Playing) => format!("Now playing: {}", track.title),
        Some(Enqueued::Queued(n)) => format!("Queued #{n}: {}", track.title),
        None => "The player just stopped, try again.".into(),
    }
}
