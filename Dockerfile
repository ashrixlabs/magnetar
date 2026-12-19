FROM golang:alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/magnetar-server ./cmd/magnetar-server

FROM alpine:3.21

RUN apk add --no-cache ca-certificates wget

WORKDIR /app

COPY --from=builder /out/magnetar-server /usr/local/bin/magnetar-server
COPY configs/magnetar.docker.yaml /app/configs/magnetar.yaml

RUN mkdir -p /var/lib/magnetar/staging

EXPOSE 8080 9090

ENTRYPOINT ["magnetar-server", "start", "--config", "/app/configs/magnetar.yaml"]
