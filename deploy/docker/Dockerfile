# Every Cairn binary in one small image. Build it with `make image`, which
# sends the committed tree (git archive HEAD) as the build context, so the
# image holds exactly one commit and never the working tree. With no
# repository to read, the build stamps that commit into the binaries.

FROM golang:1.27.4-bookworm@sha256:4fa7c968ba93f1635670522dbb01a2c78150443e1385746924566079f36570ea AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG GIT_COMMIT
RUN test -n "$GIT_COMMIT" || { echo "GIT_COMMIT build argument is required (use make image)" >&2; exit 1; }
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false \
      -ldflags "-X github.com/ritikmahy5/cairn/internal/results.stampCommit=${GIT_COMMIT} -X github.com/ritikmahy5/cairn/internal/results.stampModified=false" \
      -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/ /usr/local/bin/
USER nonroot
