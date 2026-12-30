# Kapi bots

Bots for [Kapi](https://github.com/Ferid2003/Kapi). Each folder is a program of its own that talks to a Kapi server over
[Kapi's bot protocol](https://github.com/Ferid2003/Kapi/blob/main/docs/bots.md).

| Bot | What it does | Written in |
| --- | --- | --- |
| [`ddj`](ddj) | Plays YouTube, or anything yt-dlp can read, in voice channels | Rust |

## Run a bot

1. On the Kapi server, make its account. This prints a token, once:

   ```sh
   cd server && node tools/accounts.mjs bot DDJ
   ```

2. Start the bot with `KAPI_URL` (`wss://kapi.example.com`, or `ws://` on your own network) and `KAPI_TOKEN`. Its README has the rest.
3. In Kapi, add it to a server: **Server settings → Bots → Add**.

A bot can run on any machine that reaches the Kapi server. It needs no open ports. Run one copy of each: a second one with the
same token takes the first one's place.

## Add a bot

Make a folder with the bot, its README and its Dockerfile, and add a row above. Any language will do. Keep the token in `.env`,
which git ignores.
