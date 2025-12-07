FROM golang:1.21-alpine AS builder

WORKDIR /app

COPY . .
RUN go mod tidy
RUN go mod download
RUN go build -o producer .

FROM alpine:latest

WORKDIR /app
COPY --from=builder /app/producer .

CMD ["./producer"]
