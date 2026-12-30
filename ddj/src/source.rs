use std::{
    collections::{HashMap, HashSet},
    hash::{BuildHasher, Hasher, RandomState},
    process::Stdio,
    sync::{LazyLock, Mutex},
    time::Duration,
};

use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

use crate::player::Autoplay;

#[derive(Clone, Debug, PartialEq)]
pub struct Track {
    pub title: String,
    pub url: String,
    pub id: String,
    /// Who the title or channel credits, as written: "Billie Eilish, Khalid".
    pub artist: String,
    /// The upload's length, when the search or playlist gave one.
    pub secs: Option<u32>,
}

static HTTP: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);

/// A URL's video, or the first of a search's top 10 that is the Deezer record of the song searched for, else the
/// first: the top result is often the music video, whose skits or longer cut are not the record.
pub async fn resolve(query: &str) -> Option<Track> {
    if query.starts_with("https://") || query.starts_with("http://") {
        let j = ytdlp(&["--no-playlist", "--flat-playlist", query]).await?;
        return match j["entries"].as_array() {
            Some(entries) => track(entries.first()?),
            None => track(&j),
        };
    }
    // Deezer answers in under 1 s while yt-dlp searches for 1.6 s; the timeout keeps a slow Deezer off /play.
    let deezer = tokio::time::timeout(Duration::from_secs(2), search_deezer(query));
    let (found, d) = tokio::join!(search(query), deezer);
    let record = d.ok().flatten().and_then(|d| found.iter().position(|t| is_record(t, &d)));
    found.into_iter().nth(record.unwrap_or(0))
}

/// YouTube's top 10 for a search, which cost the same single request as the top 1.
async fn search(query: &str) -> Vec<Track> {
    // The `ytsearch10:` prefix also keeps a query starting with `-` from being read as a yt-dlp flag.
    let Some(j) = ytdlp(&["--flat-playlist", &format!("ytsearch10:{query}")]).await else { return vec![] };
    j["entries"].as_array().map_or(&[][..], Vec::as_slice).iter().filter_map(track).collect()
}

/// `t` is an upload of `d`'s song: by its artist and named after it.
fn of_song(t: &Track, d: &Deezer) -> bool {
    main_artist(&t.artist) == main_artist(&d.artist) && same_song(&words(&d.title), &words(&t.title))
}

/// `t` is `d`'s record: an upload of its song as long as the record, give or take `SAME_LENGTH`.
fn is_record(t: &Track, d: &Deezer) -> bool {
    of_song(t, d) && t.secs.is_some_and(|s| s.abs_diff(d.secs) <= SAME_LENGTH)
}

/// The record of `t`'s song when `t` is another cut of it, such as a music video with a skit or a remix. Keeps `t`
/// when Deezer matched another song (a cover, a karaoke take) or YouTube's top 10 has no record.
async fn record(t: Track, played: &[Track]) -> Track {
    let Some(d) = deezer(&t).await else { return t };
    if !of_song(&t, &d) || is_record(&t, &d) {
        return t;
    }
    let found = search(&format!("{} {}", d.artist, d.title)).await;
    found.into_iter().find(|r| is_record(r, &d) && is_new(r, played)).unwrap_or(t)
}

/// A song for autoplay to play after `played`, never one of them. `played` must end with the song that just ended.
/// - Artist: by the last song's artist, from its YouTube Mix, else from a search for the artist.
/// - Genre: with the last song's Deezer genre, from the Mix of the last song, else of the two before it.
/// - Random: any song whose artist none of the last `RECENT` songs had, from the same Mixes as Genre.
///
/// Each pick shares the last song's artist or genre, so a whole session stays on the first one. It plays the
/// song's record, not a Mix's music video cut.
pub async fn related(mode: Autoplay, played: &[Track]) -> Option<Track> {
    let t = pick(mode, played).await?;
    Some(record(t, played).await)
}

async fn pick(mode: Autoplay, played: &[Track]) -> Option<Track> {
    let last = played.last()?;
    match mode {
        Autoplay::Off => None,
        Autoplay::Artist => {
            let by = |t: &Track| main_artist(&t.artist) == main_artist(&last.artist);
            if let Some(t) = mix(last, played).await.into_iter().find(by) {
                return Some(t);
            }
            let search = format!("ytsearch50:{}", main_artist(&last.artist));
            songs(&[&search]).await.into_iter().find(|t| by(t) && is_new(t, played))
        },
        Autoplay::Genre => {
            let want = deezer(last).await?.genre;
            for seed in played.iter().rev().take(MIXES) {
                for t in mix(seed, played).await {
                    if deezer(&t).await.is_some_and(|d| d.genre == want) {
                        return Some(t);
                    }
                }
            }
            None
        },
        Autoplay::Random => {
            for seed in played.iter().rev().take(MIXES) {
                let fresh: Vec<_> = mix(seed, played).await.into_iter().filter(|t| new_artist(t, played)).collect();
                if !fresh.is_empty() {
                    // A fresh random seed per call: random enough to pick one of 24 without a dependency.
                    let i = RandomState::new().build_hasher().finish() as usize % fresh.len();
                    return fresh.into_iter().nth(i);
                }
            }
            None
        },
    }
}

/// Played songs whose Mixes Genre and Random mode look through, newest first, before giving up.
const MIXES: usize = 3;

/// The songs of `seed`'s YouTube Mix that `played` has not had.
async fn mix(seed: &Track, played: &[Track]) -> Vec<Track> {
    let mix = format!("https://www.youtube.com/watch?v={0}&list=RD{0}", seed.id);
    // 24 entries cost the same single request as 5.
    let mut found = songs(&["--playlist-items", "2-25", &mix]).await;
    found.retain(|t| is_new(t, played));
    found
}

/// Songs Random mode skips an artist for.
const RECENT: usize = 10;

/// Not by the artist of any of the last `RECENT` played songs.
fn new_artist(t: &Track, played: &[Track]) -> bool {
    let a = main_artist(&t.artist);
    played.iter().rev().take(RECENT).all(|p| main_artist(&p.artist) != a)
}

/// The first credited artist, as a key: "The Weeknd, JENNIE" and "Weeknd" are both "weeknd", "AC/DC" is "acdc".
pub fn main_artist(artist: &str) -> String {
    let a = artist.to_lowercase();
    let first = [",", " & ", " x ", " feat", " ft.", " ft ", " with "]
        .iter()
        .filter_map(|sep| a.find(sep))
        .min()
        .map_or(a.as_str(), |i| &a[..i]);
    let first = first.trim();
    first.strip_prefix("the ").unwrap_or(first).chars().filter(|c| c.is_alphanumeric()).collect()
}

/// "Artist - Song" credits the artist; a bare title credits the channel, minus what YouTube or labels append.
fn artist(title: &str, channel: &str) -> String {
    match split(title) {
        Some((artist, _)) => artist.trim().to_owned(),
        None => {
            let mut c = channel.trim();
            for suffix in [" - Topic", "VEVO", "Official", "Music"] {
                c = c.strip_suffix(suffix).unwrap_or(c).trim_end();
            }
            c.to_owned()
        },
    }
}

fn split(title: &str) -> Option<(&str, &str)> {
    [" - ", " – "].iter().find_map(|d| title.split_once(d))
}

/// Neither the same video nor another upload of the same song.
fn is_new(t: &Track, played: &[Track]) -> bool {
    let (ours, all) = (song(&t.title), words(&t.title));
    played.iter().all(|p| p.id != t.id && !same_song(&ours, &words(&p.title)) && !same_song(&song(&p.title), &all))
}

/// Every word of one title's song is in the other title: "bury a friend" is "Billie Eilish - bury a friend (Live
/// 2019)", and "Queen - We Will Rock You" is "WE WILL ROCK YOU - QUEEN ROCK MONTREAL 1981".
// ponytail: title heuristic. It misses re-uploads with extra words on both sides and skips a different song
// whose words contain a played one's, both cheap with 24 candidates. Compare durations if either bites.
fn same_song(song: &HashSet<String>, title: &HashSet<String>) -> bool {
    !song.is_empty() && song.is_subset(title)
}

/// The song's words: the title after "Artist - ".
/// Dropping the artist matches covers and live takes ("David Gilmour - High Hopes" is "Pink Floyd - High Hopes").
fn song(title: &str) -> HashSet<String> {
    words(split(title).map_or(title, |(_, song)| song))
}

/// Lowercase words outside brackets, without numbers or words every upload adds, in order.
fn words<C: FromIterator<String>>(text: &str) -> C {
    const NOISE: [&str; 17] = [
        "official", "video", "music", "audio", "lyrics", "lyric", "live", "hd", "4k", "remastered", "remaster",
        "full", "ft", "feat", "by", "version", "vertical",
    ];
    let mut depth = 0u32;
    let mut kept = String::new();
    for c in text.chars() {
        match c {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            c if depth == 0 => kept.extend(c.to_lowercase()),
            _ => {},
        }
    }
    kept.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty() && !w.chars().all(|c| c.is_ascii_digit()) && !NOISE.contains(w))
        .map(str::to_owned)
        .collect()
}

/// Seconds an upload may differ from the Deezer record and still be it: the official videos that are the record
/// ran up to 6 s longer, the shortest skit seen added 10 s (2026-12-15).
pub const SAME_LENGTH: u32 = 8;

/// Deezer's best match for a track. Deezer is free and keyless, and allows 50 requests per 5 s.
#[derive(Clone, Debug)]
pub struct Deezer {
    pub artist: String,
    pub title: String,
    /// The primary genre of the album the song is on, as Deezer files it: "Rock", "Pop", "Electro".
    pub genre: String,
    /// The record's length.
    pub secs: u32,
}

/// Looks the track's artist and song up on Deezer, then the genre of the album it came on.
pub async fn deezer(t: &Track) -> Option<Deezer> {
    // Mixes share most songs, so genre mode would look the same ones up again on every pick.
    // ponytail: never evicted, about 100 bytes a video. Cap it if a bot ever runs genre mode for weeks.
    static FOUND: LazyLock<Mutex<HashMap<String, Deezer>>> = LazyLock::new(Mutex::default);
    if let Some(d) = FOUND.lock().unwrap().get(&t.id) {
        return Some(d.clone());
    }
    let d = lookup_deezer(t).await?;
    FOUND.lock().unwrap().insert(t.id.clone(), d.clone());
    Some(d)
}

async fn lookup_deezer(t: &Track) -> Option<Deezer> {
    let song: Vec<String> = words(split(&t.title).map_or(t.title.as_str(), |(_, s)| s));
    search_deezer(&format!("{} {}", t.artist, song.join(" "))).await
}

/// Deezer's best match for a search, such as "queen bohemian rhapsody".
pub async fn search_deezer(q: &str) -> Option<Deezer> {
    let hit = &get(&format!("https://api.deezer.com/search?limit=1&q={}", encode(q))).await?["data"][0];
    let album = get(&format!("https://api.deezer.com/album/{}", hit["album"]["id"].as_u64()?)).await?;
    Some(Deezer {
        artist: hit["artist"]["name"].as_str()?.to_owned(),
        title: hit["title"].as_str()?.to_owned(),
        genre: album["genres"]["data"][0]["name"].as_str()?.to_owned(),
        secs: hit["duration"].as_u64()? as u32,
    })
}

/// A Deezer API response, waiting out its quota (code 4) a few times.
async fn get(url: &str) -> Option<Value> {
    for _ in 0..4 {
        let res = HTTP.get(url).send().await.inspect_err(|e| tracing::warn!("deezer: {e}")).ok()?;
        let v: Value = serde_json::from_slice(&res.bytes().await.ok()?).ok()?;
        if v["error"]["code"] != 4 {
            return Some(v);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    tracing::warn!("deezer quota exceeded: {url}");
    None
}

fn encode(q: &str) -> String {
    q.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Where a track's sound is, from a yt-dlp lookup, so playing it only opens the stream.
pub struct Resolved {
    pub url: String,
    /// HTTP headers the site wants, one `Name: value` a line.
    pub headers: String,
}

/// What the first `/play` plays, looked up for playing: a URL's video in one yt-dlp run, or `resolve`'s pick of a
/// search and then its lookup, so the first song is the record too.
pub async fn fetch(query: &str) -> Option<(Track, Resolved)> {
    if query.starts_with("https://") || query.starts_with("http://") {
        return video(query).await;
    }
    let t = resolve(query).await?;
    let (_, r) = video(&t.url).await?;
    Some((t, r))
}

// ponytail: YouTube stream URLs expire after about 6 h, so a lookup made before a longer track would fail to play.
pub async fn lookup(t: &Track) -> Option<Resolved> {
    Some(video(&t.url).await?.1)
}

/// A URL's video (a playlist's first), with its best sound-only stream.
async fn video(url: &str) -> Option<(Track, Resolved)> {
    let j = ytdlp(&["--no-playlist", "--playlist-items", "1", "-f", "ba[abr>0][vcodec=none]/best", url]).await?;
    let e = match j["entries"].as_array() {
        Some(entries) => entries.first()?,
        None => &j,
    };
    let headers = e["http_headers"].as_object().into_iter().flatten();
    let headers = headers.filter_map(|(k, v)| Some(format!("{k}: {}\r\n", v.as_str()?))).collect();
    Some((track(e)?, Resolved { url: e["url"].as_str()?.to_owned(), headers }))
}

/// Skips the work a lookup does that playing never uses: the HLS manifest; the `tv_samsung` client newer
/// yt-dlp adds by default, whose stream URLs need a deno JS challenge solve (about 2 s); and the YouTube
/// home page a search downloads first (about 1 s), which the search request does not need.
// ponytail: if YouTube ever serves audio only to tv_samsung, lookups fail; drop `-tv_samsung` then.
const EXTRACTOR_ARGS: [&str; 4] = [
    "--extractor-args",
    "youtube:skip=hls;player_client=default,-tv_samsung",
    "--extractor-args",
    "youtubetab:skip=webpage",
];

async fn ytdlp(args: &[&str]) -> Option<Value> {
    let mut child = Command::new("yt-dlp")
        .args(["-J", "--no-warnings"])
        .args(EXTRACTOR_ARGS)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .inspect_err(|e| tracing::error!("yt-dlp: {e}"))
        .ok()?;
    // `-J` prints one line, then yt-dlp spends about 0.15 s exiting: use the line without waiting for that.
    // On failure the line is `null` (or nothing; `{"entries":[null]}` for a playlist), and stderr says why.
    let mut line = String::new();
    BufReader::new(child.stdout.take()?).read_line(&mut line).await.ok()?;
    let j: Value = serde_json::from_str(&line).unwrap_or(Value::Null);
    if j.is_null() || j["entries"].as_array().is_some_and(|e| e.iter().any(Value::is_null)) {
        let out = child.wait_with_output().await.ok()?;
        tracing::warn!("yt-dlp {args:?}: {}", String::from_utf8_lossy(&out.stderr).trim());
        return None;
    }
    // Not killed: the single-file yt-dlp build cleans up its unpacked copy as it exits.
    tokio::spawn(async move { child.wait().await });
    Some(j)
}

/// The song-length entries (1 to 12 minutes) of a playlist or search, so no long mix or live stream.
async fn songs(args: &[&str]) -> Vec<Track> {
    let Some(j) = ytdlp(&[&["--flat-playlist"][..], args].concat()).await else { return vec![] };
    let entries = j["entries"].as_array().map_or(&[][..], Vec::as_slice);
    let song_length = |e: &&Value| e["duration"].as_f64().is_some_and(|d| (60.0..=720.0).contains(&d));
    entries.iter().filter(song_length).filter_map(track).collect()
}

fn track(e: &Value) -> Option<Track> {
    let id = e["id"].as_str()?.to_owned();
    let url = match e["webpage_url"].as_str().or(e["url"].as_str()) {
        Some(u) => u.to_owned(),
        None => format!("https://www.youtube.com/watch?v={id}"),
    };
    let title = e["title"].as_str().unwrap_or("Unknown").to_owned();
    let artist = artist(&title, e["channel"].as_str().or(e["uploader"].as_str()).unwrap_or(""));
    let secs = e["duration"].as_f64().map(|d| d as u32);
    Some(Track { title, url, id, artist, secs })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(id: &str, title: &str) -> Track {
        by(id, title, "")
    }

    fn by(id: &str, title: &str, channel: &str) -> Track {
        let e = serde_json::json!({ "id": id, "title": title, "channel": channel });
        track(&e).unwrap()
    }

    #[test]
    fn another_upload_of_a_played_song_is_not_new() {
        // Pairs autoplay served back to back before this check existed.
        let same = [
            ("Modern Talking - Cheri Cheri Lady (Official Video)", "Modern Talking - Cheri Cheri Lady (Goldene Europa 1985)"),
            ("Billie Eilish - bury a friend", "bury a friend"),
            ("Queen – Bohemian Rhapsody (Official Video Remastered)", "Queen - Bohemian Rhapsody 1981 Live Video Full HD"),
            ("Scorpions - Wind Of Change (Official Music Video)", "Wind of Change (LYRICS) by Scorpions ♪"),
            ("Scorpions - Holiday", "Holiday (lyrics) by Scorpions ♪"),
            ("Pink Floyd - High Hopes (PULSE Restored & Re-Edited)", "David Gilmour - High Hopes (Live At Pompeii)"),
            ("Queen - We Will Rock You (Live Aid 1985)", "WE WILL ROCK YOU - QUEEN ROCK MONTREAL 1981"),
        ];
        for (played, next) in same {
            assert!(!is_new(&t("b", next), &[t("a", played)]), "{next:?} should repeat {played:?}");
        }
        assert!(!is_new(&t("a", "anything"), &[t("a", "Modern Talking - Brother Louie")]));
    }

    #[test]
    fn a_different_song_by_the_same_artist_is_new() {
        let played = [t("a", "Billie Eilish - bad guy"), t("b", "Scorpions - Wind Of Change")];
        for next in ["Billie Eilish - bury a friend", "Billie Eilish, Khalid - lovely", "Scorpions - Still Loving You", "Holiday"] {
            assert!(is_new(&t("c", next), &played), "{next:?}");
        }
    }

    #[test]
    fn artist_mode_keeps_songs_whose_main_artist_is_the_last_ones() {
        let last = by("a", "Billie Eilish - bad guy", "Billie Eilish");
        let same = [
            by("b", "Billie Eilish, Khalid - lovely", "Billie Eilish"),
            by("c", "bury a friend", "Billie Eilish - Topic"),
            by("d", "ocean eyes", "BillieEilishVEVO"),
            by("e", "Billie Eilish - ocean eyes (Live)", "Some Fan"),
        ];
        let other = [
            by("f", "Khalid, Billie Eilish - lovely", "Khalid"),
            by("g", "Lady Gaga, Bruno Mars - Die With A Smile", "Lady Gaga"),
            by("h", "Billie Jean", "Michael Jackson"),
        ];
        for t in same {
            assert_eq!(main_artist(&t.artist), main_artist(&last.artist), "{t:?}");
        }
        for t in other {
            assert_ne!(main_artist(&t.artist), main_artist(&last.artist), "{t:?}");
        }
        assert_eq!(main_artist(&by("i", "Starboy", "The Weeknd").artist), main_artist("Weeknd ft. Daft Punk"));
        assert_eq!(main_artist(&by("j", "I Want To Break Free", "Queen Official").artist), "queen");
        assert_eq!(main_artist("AC/DC"), "acdc");
    }

    #[test]
    fn random_mode_skips_an_artist_heard_in_the_last_ten_songs() {
        let played: Vec<_> = (0..=RECENT).map(|i| t(&i.to_string(), &format!("Artist {i} - Song {i}"))).collect();
        assert!(!new_artist(&t("x", "Artist 10 - Another"), &played));
        assert!(!new_artist(&t("x", "Artist 1, Someone - Another"), &played));
        // Artist 0 is eleven songs back.
        assert!(new_artist(&t("x", "Artist 0 - Another"), &played));
        assert!(new_artist(&t("x", "Somebody New - Another"), &played));
    }

    #[test]
    fn the_record_is_an_upload_by_its_artist_named_after_it_and_as_long() {
        let d = Deezer { artist: "Michael Jackson".into(), title: "Thriller".into(), genre: "Pop".into(), secs: 358 };
        let up = |title, channel, secs| Track { secs: Some(secs), ..by("x", title, channel) };
        assert!(is_record(&up("Thriller", "Michael Jackson - Topic", 358), &d));
        assert!(is_record(&up("Michael Jackson - Thriller (Lyrics)", "LyricLandia", 360), &d));
        // The music video, a cover and another song of the same length.
        assert!(!is_record(&up("Michael Jackson - Thriller (Official 4K Video)", "Michael Jackson", 822), &d));
        assert!(!is_record(&up("Sing King - Thriller (Karaoke Version)", "Sing King", 358), &d));
        assert!(!is_record(&up("Michael Jackson - Beat It", "Michael Jackson", 358), &d));
        assert!(of_song(&up("Michael Jackson - Thriller (Official 4K Video)", "Michael Jackson", 822), &d));
    }

    /// Searches for songs whose music video is not the record (spoken or skit intros and outros, sound effects,
    /// longer cuts), then the autoplay walk's seeds.
    const SEARCHES: [&str; 9] = [
        "lady gaga telephone",
        "michael jackson thriller",
        "taylor swift blank space",
        "taylor swift look what you made me do",
        "psy gangnam style",
        "never gonna give you up",
        "daft punk one more time",
        "billie eilish bad guy",
        "queen bohemian rhapsody",
    ];

    #[tokio::test]
    #[ignore = "runs real yt-dlp against YouTube and Deezer"]
    async fn a_search_plays_the_record_not_a_music_video_cut() {
        let rows = SEARCHES.map(|q| {
            tokio::spawn(async move {
                let search = format!("ytsearch10:{q}");
                let args = ["--flat-playlist", search.as_str()];
                let (t, j) = tokio::join!(resolve(q), ytdlp(&args));
                let t = t.expect(q);
                // Track has no channel: read it off the same search, when it still ranks the pick.
                let e = j.as_ref().and_then(|j| j["entries"].as_array()?.iter().find(|e| e["id"] == t.id.as_str()));
                let channel = e.and_then(|e| e["channel"].as_str()).unwrap_or("?").to_owned();
                let d = search_deezer(q).await;
                (q, t, channel, d)
            })
        });
        let mut cuts = vec![];
        for row in rows {
            let (q, t, channel, d) = row.await.unwrap();
            let want = d.map(|d| d.secs);
            let cut = t.secs.zip(want).is_some_and(|(s, w)| s.abs_diff(w) > SAME_LENGTH);
            if cut {
                cuts.push(q);
            }
            let shown = |s: Option<u32>| s.map_or("?".into(), |s| s.to_string());
            let (secs, want) = (shown(t.secs), shown(want));
            let verdict = if cut { "VIDEO CUT" } else { "record" };
            println!("{q:<38} | {} | {channel:<20} | {secs:>4}s | deezer {want:>4}s | {verdict:<9} | {}", t.id, t.title);
        }
        assert!(cuts.is_empty(), "plays a video cut for {cuts:?}");
    }

    #[tokio::test]
    #[ignore = "runs real yt-dlp against YouTube and Deezer"]
    async fn resolves_a_search_and_finds_a_related_track_in_every_mode() {
        let t = resolve("queen bohemian rhapsody").await.expect("search result");
        assert!(!t.id.is_empty() && t.url.starts_with("https://"), "{t:?}");
        let genre = deezer(&t).await.expect("deezer match").genre;
        for mode in [Autoplay::Artist, Autoplay::Genre, Autoplay::Random] {
            let r = related(mode, std::slice::from_ref(&t)).await.expect("related track");
            assert_ne!(r.id, t.id);
            println!("{mode:?}: {r:?}");
        }
        assert!(related(Autoplay::Off, std::slice::from_ref(&t)).await.is_none());
        println!("resolved {t:?}, genre {genre}");
    }
}
