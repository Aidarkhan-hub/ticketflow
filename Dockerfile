# Один образ со всеми бинарниками; сервис выбирается через `command` в compose.
FROM golang:1.24-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0
# Не обращаться к sum.golang.org: на нестабильной сети проверка падает с "unexpected EOF"
ENV GOSUMDB=off
COPY go.mod go.sum* ./
COPY . .

# go mod tidy скачает зависимости и сформирует go.sum (если его ещё нет)
RUN go mod tidy && go mod download
RUN go build -o /out/booking-service      ./cmd/booking-service \
 && go build -o /out/payment-service      ./cmd/payment-service \
 && go build -o /out/notification-service ./cmd/notification-service \
 && go build -o /out/loadtest             ./cmd/loadtest

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/ /usr/local/bin/
