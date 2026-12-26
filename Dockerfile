FROM golang:1.26-alpine AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /tomato-server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -o /tomato-worker ./cmd/worker

FROM alpine:3.21
RUN apk --no-cache add ca-certificates tzdata
WORKDIR /app
COPY --from=builder /tomato-server /usr/local/bin/tomato-server
COPY --from=builder /tomato-worker /usr/local/bin/tomato-worker

EXPOSE 8080
CMD ["tomato-server"]
