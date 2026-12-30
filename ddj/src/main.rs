use std::sync::Arc;

use ddj::{
    commands,
    kapi::{Event, Kapi},
    player::Players,
};
use serde_json::json;
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();
    let url = std::env::var("KAPI_URL").unwrap_or_else(|_| "ws://localhost:3000".into());
    let token = std::env::var("KAPI_TOKEN").expect("KAPI_TOKEN not set");
    let hello = json!({
        "token": token,
        "modules": ["messages", "voice"],
        "description": "Plays music in voice channels. Join one, then write: @me play <song>",
    });

    let (kapi, players) = (Arc::new(Kapi::default()), Players::default());
    let (events, mut incoming) = mpsc::unbounded_channel();
    let (k, p) = (kapi.clone(), players.clone());
    tokio::spawn(async move {
        while let Some(event) = incoming.recv().await {
            match event {
                Event::Ready => {
                    p.rejoin().await;
                    p.occupancy(&k).await;
                },
                Event::Servers => p.occupancy(&k).await,
                Event::CallClosed(call) => p.closed(call).await,
                Event::Message(m) => drop(tokio::spawn(commands::handle(k.clone(), p.clone(), m))),
            }
        }
    });

    // As PID 1 in a container, an unhandled SIGTERM is ignored and `docker stop` waits 10 s.
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        why = kapi.run(&url, hello, &events) => {
            tracing::error!("Kapi does not want this bot back: {why}");
            std::process::exit(1);
        },
        _ = term.recv() => {},
        _ = tokio::signal::ctrl_c() => {},
    }
}
