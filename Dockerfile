FROM rust:1.93.1-slim-bookworm AS build
# install some required dependencies
RUN USER=root apt-get update && apt-get install -y libssl-dev pkg-config && rm -rf /var/lib/apt/lists/*
# create a new rust application
RUN USER=root cargo new --bin data_ja_koneoppiminen
WORKDIR /data_ja_koneoppiminen
# copy the manifest
COPY ./Cargo.lock ./Cargo.lock
COPY ./Cargo.toml ./Cargo.toml
# build the dependencies only so they get cached
RUN cargo build --release && rm src/*.rs && rm ./target/release/deps/data_ja_koneoppiminen*
# copy the source code
COPY ./src ./src
# build the application
RUN cargo build --release

FROM debian:bookworm-slim
# install ca certificates
RUN USER=root apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
# create config file from build argument
ARG CONFIG_JSON_KEY
RUN echo ${CONFIG_JSON_KEY}
RUN if [ -n "${CONFIG_JSON_KEY}" ]; then echo ${CONFIG_JSON_KEY} | base64 --decode > ./config.json; fi
# copy the application from the build stage
COPY --from=build /data_ja_koneoppiminen/target/release/data_ja_koneoppiminen usr/src/data_ja_koneoppiminen

CMD ["/usr/src/data_ja_koneoppiminen"]
