# DDJ

A small music bot for Kapi. It plays YouTube (or anything yt-dlp can read) into a voice channel. This is the Kapi version of
the [Discord bot](https://github.com/Ferid2003/DDJ) of the same name.

Join a voice channel, then write to it in any channel of that server:

| Command | What it does |
| --- | --- |
| `@DDJ play <query>` | Search or URL. Joins your voice channel and plays, or queues. |
| `@DDJ skip` | Next song. |
| `@DDJ queue` | Current song, the next ten, repeat and autoplay modes. |
| `@DDJ np` | The song playing now. |
| `@DDJ repeat <off\|one\|all>` | Repeat nothing, the current song, or the whole queue. |
| `@DDJ autoplay <off\|artist\|genre\|random>` | When the queue runs out, keep playing songs: by the last song's artist, of its genre (as Deezer files the song's album), or from its YouTube Mix by an artist not heard in the last 10 songs. Never a song already played this session. |
| `@DDJ stop` | Clear the queue and leave. |

If its account has another name, use that instead of `DDJ`. It plays in one voice channel per server at a time. It leaves on its
own 60 s after joining an empty call, or 10 s after the last person leaves. If the connection to Kapi drops, it comes back with
its queue and starts the current song over.

## Setup

Make its account and token as the [main README](../README.md#run-a-bot) says, then put them in `.env`:

```
KAPI_URL=wss://kapi.example.com
KAPI_TOKEN=...
```

`RUST_LOG` overrides the default log filter `info`.

## Run with Docker

```sh
docker build -t ddj .
docker run -d --name ddj --restart unless-stopped --env-file .env --memory 256m --cpus 0.5 ddj
```

If the Kapi server runs on the same machine, add `--network host` and use `KAPI_URL=ws://localhost:3000`.
Compiling can exhaust a Raspberry Pi's RAM; cap it with `docker build --build-arg JOBS=1 -t ddj .`.

YouTube changes often break old yt-dlp releases. The image can't update yt-dlp in place; rebuild it with `--no-cache`.

## Run locally

Needs `yt-dlp`, `deno` and `ffmpeg` on `PATH`.

```sh
set -a; . ./.env; set +a
cargo run --release
```

## Tests

```sh
cargo test                  # queue, autoplay filters, call occupancy, refused requests, Ogg reading
cargo test -- --ignored     # real yt-dlp search and one autoplay pick per mode
cargo run --release --example autoplay_walk [artist|genre|random|all] [STEPS]
```

`examples/autoplay_walk.rs` walks 10 autoplay picks (or `STEPS`) from four seed songs in each mode with real yt-dlp, YouTube and
Deezer, no Kapi needed. It exits 0 only if no chain repeats a video or song, every artist pick is by the seed's artist, every
genre pick has the seed's Deezer genre, and every random chain has at least 8 different artists.

## The code

`kapi.rs` is the protocol, `stream.rs` turns a song into Opus packets (ffmpeg) and sends them 2 s ahead of what is heard, `source.rs`
finds songs, `player.rs` has the queue and one player per server, and `commands.rs` answers people.
