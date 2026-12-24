# Build from the repository root:
#
#   docker build -f examples/todo/Dockerfile -t kmsql-todo .

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/todo ./examples/todo
# SQLite uses /tmp for temporary files of large queries.
RUN mkdir -p /out/data /out/tmp && chmod 1777 /out/tmp

FROM scratch
COPY --from=build /out/todo /todo
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build /out/tmp /tmp
USER 65532:65532
EXPOSE 7000 8080
ENTRYPOINT ["/todo"]
