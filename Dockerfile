FROM rust:slim-trixie AS build
WORKDIR /f5
COPY Cargo.toml Cargo.lock ./
RUN cargo clean && cargo build --release && mkdir tmp_data/ && chown sever:server tmp_data
ENTRYPOINT ["target/release/file-syncer"]

FROM build AS server
ENV MAX_RAM=${MAX_RAM:-1}
USER server
EXPOSE 8080
CMD ["server"]

FROM build AS client
ENV MAX_RAM=${MAX_RAM:-2}
USER client
EXPOSE 1467
CMD ["client"]
