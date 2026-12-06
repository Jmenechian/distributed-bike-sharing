FROM rust:1-slim-bookworm AS build
WORKDIR /app
COPY tp/ .
RUN cargo build --bins

FROM debian:bookworm-slim
WORKDIR /app/tp
COPY tp/src ./src
COPY tp/scripts ./scripts
COPY --from=build /app/target/debug/procesador_pagos /app/target/debug/sede /app/target/debug/cliente /app/target/debug/dashboard ./target/debug/
ENV DASHBOARD_ADDR=0.0.0.0:8000
EXPOSE 8000
CMD ["bash", "scripts/demo.sh"]
