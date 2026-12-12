# syntax=docker/dockerfile:1

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# modernc.org/sqlite is pure Go, so the binary is fully static.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/engine .

# distroless/static has CA certificates (for wss:// and https://) and nothing else.
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/engine /engine
ENV PORT=8080 DB_PATH=/data/engine.db
EXPOSE 8080
VOLUME /data
ENTRYPOINT ["/engine"]
CMD ["serve"]
