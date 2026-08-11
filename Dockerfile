FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /qmax ./cmd/qmax

FROM alpine:3.20
COPY --from=build /qmax /usr/local/bin/qmax
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["qmax", "-addr", ":8080", "-data", "/data"]
