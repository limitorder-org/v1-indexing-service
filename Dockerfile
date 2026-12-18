# syntax=docker/dockerfile:1
# The indexing service's image. It is built for linux/arm64 on the builder's platform: natively on an arm64 machine, by
# cross-compiling on an x86 one, so nothing runs under emulation; the final stage only copies the binary. Base images
# and downloads are pinned by digest or checksum.
#
#   docker buildx build --platform linux/arm64 -t olobook-indexer .
#
# The dependencies build in steps of their own, keyed on the manifests and the lock file alone (cargo-chef's recipe):
# from a build cache, a change to this crate's source rebuilds only this crate. They are fetched in a step of their own,
# which compiles nothing, and every step after it runs offline. Queries are checked against .sqlx/ (SQLX_OFFLINE,
# .cargo/config.toml).
#
# The binary is built without features: the test-only fault-injection hooks are in no image (CONTRIBUTING.md R33).

# cargo-chef 0.1.78's static build for the builder's architecture (BUILDARCH, arm64 or amd64), from its release
FROM scratch AS cargo-chef-arm64
ADD --checksum=sha256:cd59b90fce5fa84c4189648fec33404ec5491791eebdb812df5e7fca8336408d \
    https://github.com/LukeMathWalker/cargo-chef/releases/download/v0.1.78/cargo-chef-aarch64-unknown-linux-musl.tar.xz \
    /cargo-chef.tar.xz
FROM scratch AS cargo-chef-amd64
ADD --checksum=sha256:aca691abfbfbbe00d482e0ed2249eec3091b65e96a0ce92947fb5b254d48b16d \
    https://github.com/LukeMathWalker/cargo-chef/releases/download/v0.1.78/cargo-chef-x86_64-unknown-linux-musl.tar.xz \
    /cargo-chef.tar.xz
FROM cargo-chef-${BUILDARCH} AS cargo-chef

FROM --platform=$BUILDPLATFORM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS toolchain
ARG BUILDARCH
# The image's own toolchain, the 1.100.0 that rust-toolchain.toml pins: named here, rustup takes it as it is and
# downloads none of the file's components (rustfmt, clippy), which a build does not use. On an arm64 builder the
# image's gcc is aarch64-linux-gnu-gcc, the linker below.
ENV RUSTUP_TOOLCHAIN=1.100.0 \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc
# On an x86 builder only: the cross toolchain from Debian's mirror and Rust's arm64 standard library. Each download is
# retried and each call ends within 3 minutes, so a slow mirror fails the build instead of hanging it.
RUN if [ "$BUILDARCH" != arm64 ]; then \
      apt="apt-get -o Acquire::Retries=3 -o Acquire::http::Timeout=30" \
   && timeout 180 $apt update \
   && timeout 180 $apt install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross \
   && rm -rf /var/lib/apt/lists/* \
   && timeout 180 rustup target add aarch64-unknown-linux-gnu; \
    fi
RUN --mount=from=cargo-chef,source=/cargo-chef.tar.xz,target=/tmp/cargo-chef.tar.xz \
    tar -xJf /tmp/cargo-chef.tar.xz -C /usr/local/cargo/bin --strip-components=1 --no-same-owner \
      --wildcards '*/cargo-chef'
WORKDIR /src

# The recipe: the manifests, the lock file, .cargo/config.toml and the targets' paths, without this crate's version
FROM toolchain AS recipe
COPY . .
RUN cargo chef prepare --recipe-path /recipe.json

FROM toolchain AS build
COPY --from=recipe /recipe.json /recipe.json
# The recipe's skeleton (an empty file for each target), enough for cargo to fetch
RUN cargo chef cook --no-build --recipe-path /recipe.json
# Every dependency, olobook-core from v1-sdk's git repository among them: git gives up on a transfer slower than 1 kB/s
# for a minute, and the whole fetch ends within 10 minutes.
RUN GIT_HTTP_LOW_SPEED_LIMIT=1000 GIT_HTTP_LOW_SPEED_TIME=60 timeout 600 cargo fetch --locked
# Every dependency, as the build below compiles it. The skeleton's own crate is not reused: cargo-chef removes its
# library, and the recipe's masked version gives it other artifacts' names than the real crate's.
RUN cargo chef cook --release --locked --offline --target aarch64-unknown-linux-gnu --bin olobook-indexer \
    --recipe-path /recipe.json
COPY . .
RUN cargo build --release --locked --offline --target aarch64-unknown-linux-gnu

# Debian 13, newer than the build stage's Debian 12: a binary runs on the glibc it was linked against or a newer one,
# never on an older one.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
COPY --from=build /src/target/aarch64-unknown-linux-gnu/release/olobook-indexer /usr/local/bin/olobook-indexer
# What a deploy compares to tell a rolling release from a rebuild (SYNC.md 7.7): olobook-core's REDUCER_VERSION and the
# number of rebuild migrations. A test holds them to the code (tests/integration/image.rs).
LABEL olobook.reducer_version="5" \
      olobook.rebuild_epoch="1"
# What a rebuild's switch reads to tell an image that defers to the stack the switch makes the publishing one (SYNC.md
# 7.7 step 4): its exports write the published snapshot pointer only while it names their own stack's manifest, or,
# with publish set, while there is none, and the pointer moves from one stack to another only by publish-stack
# (STATE.md 8.2, "Publishing"). A test holds it (tests/integration/image.rs).
LABEL olobook.switch_fence="1"
# The release this image is, which /v1/info reports (API.md 2.1): the build argument OLOBOOK_VERSION, 0.0.0-dev
# without it. Last, after every step that makes a layer, so that no layer depends on it and a release's image shares
# every layer with the same commit's build without a version. A test holds this to the code
# (tests/integration/image.rs).
ARG OLOBOOK_VERSION=0.0.0-dev
ENV OLOBOOK_VERSION=$OLOBOOK_VERSION
# The service's command, `run` by default; its configuration comes from OLOBOOK_CONFIG (CONFIG.md 1). It writes only
# /tmp, so the root file system may be read-only.
ENTRYPOINT ["/usr/local/bin/olobook-indexer"]
CMD ["run"]
