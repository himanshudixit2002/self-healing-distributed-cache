FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/shcache ./cmd/shcache

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /bin/shcache /usr/local/bin/shcache
EXPOSE 8080 7946 9090
ENTRYPOINT ["/usr/local/bin/shcache"]
