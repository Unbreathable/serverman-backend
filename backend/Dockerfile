FROM golang:1.27-alpine AS builder

WORKDIR /src

COPY blockbucket/go.mod blockbucket/go.sum ./blockbucket/
COPY backend/go.mod backend/go.sum ./backend/

WORKDIR /src/backend
RUN go mod download

WORKDIR /src
COPY blockbucket ./blockbucket
COPY backend ./backend

WORKDIR /src/backend
RUN CGO_ENABLED=0 go build -tags release -o /serverman-backend .

FROM alpine:3.22

RUN apk add --no-cache ca-certificates && mkdir -p /data

COPY --from=builder /serverman-backend /usr/local/bin/serverman-backend

WORKDIR /data
EXPOSE 80

ENTRYPOINT ["/usr/local/bin/serverman-backend"]
