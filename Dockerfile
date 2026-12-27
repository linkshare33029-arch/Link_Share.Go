# Native Docker deployment for Render's blank build/start command mode.
# Select Runtime: Docker and leave the Build Command and Docker Command empty.
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/link-share .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /out/link-share /app/link-share
USER 10001:10001
EXPOSE 10000
ENTRYPOINT ["/app/link-share"]
