# 岗亭（x86_64 Ubuntu 24.04）构建：
#   docker build --platform linux/amd64 -t dwcgames/keyrelay:0.1.0 .
# 或本机直接编译（go ≥1.23）：
#   CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o keyrelay .
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/keyrelay .

FROM alpine:3.20
# 上游是 https，CA 证书必须有
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 keyrelay
COPY --from=build /out/keyrelay /usr/local/bin/keyrelay
USER keyrelay
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/keyrelay", "-config", "/etc/keyrelay/keyrelay.json"]
