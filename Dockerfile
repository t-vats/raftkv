FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.20
RUN adduser -D raftkv && mkdir /data && chown raftkv /data
COPY --from=build /out/raftkvd /out/raftkv-bench /usr/local/bin/
USER raftkv
VOLUME /data
ENTRYPOINT ["raftkvd", "-data", "/data"]
