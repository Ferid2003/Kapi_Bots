FROM rust:1-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends curl unzip && rm -rf /var/lib/apt/lists/*
# yt-dlp_linux is x86_64 only; other machines (a Raspberry Pi is aarch64) get yt-dlp_linux_<arch>.
# The onedir build (a .zip) starts about twice as fast as the single-file one, which unpacks itself on every run.
RUN case "$(uname -m)" in x86_64) a=yt-dlp_linux ;; *) a="yt-dlp_linux_$(uname -m)" ;; esac \
 && curl -fsSL -o /yt-dlp.zip "https://github.com/yt-dlp/yt-dlp/releases/latest/download/$a.zip" \
 && unzip -q /yt-dlp.zip -d /yt-dlp && mv "/yt-dlp/$a" /yt-dlp/yt-dlp
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
# Parallel rustc jobs. On a Raspberry Pi use --build-arg JOBS=1 or 2: all cores at once can exhaust RAM or the power supply.
ARG JOBS=default
RUN cargo build --release --locked --bin ddj --jobs "$JOBS"

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates && rm -rf /var/lib/apt/lists/*
# yt-dlp needs a JavaScript runtime for YouTube; it finds deno on PATH.
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno
# ponytail: the onedir build cannot update itself (`yt-dlp -U`); rebuild the image for a newer yt-dlp.
COPY --from=build /yt-dlp /opt/yt-dlp
ENV PATH=/opt/yt-dlp:$PATH
COPY --from=build /src/target/release/ddj /usr/local/bin/ddj
RUN useradd --create-home ddj
USER ddj
ENTRYPOINT ["/usr/local/bin/ddj"]
