# Every Cairn binary in one small image. Build it with `make image`, which
# sends the committed tree (git archive HEAD) as the build context, so the
# image holds exactly one commit and never the working tree. With no
# repository to read, the build stamps that commit into the binaries.

FROM golang:1.27.3-bookworm@sha256:5c3e9b43cfd3bb95c7937462e29d87ada57b481a96fa23ad0eb61778d7a00110 AS build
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
