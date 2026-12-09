# Build the dashboard (static export).
FROM node:22-alpine AS dashboard
WORKDIR /dashboard
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/ ./
RUN npm run build

# Build the Go server.
FROM golang:1.27-alpine AS server
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /goqueued ./cmd/goqueued

FROM gcr.io/distroless/static-debian12
COPY --from=server /goqueued /goqueued
COPY --from=dashboard /dashboard/out /dashboard
ENV ADDR=:8080 DASHBOARD_DIR=/dashboard
EXPOSE 8080
ENTRYPOINT ["/goqueued"]
