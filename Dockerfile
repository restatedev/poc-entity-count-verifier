FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN go mod tidy && CGO_ENABLED=0 go build -o /service . && CGO_ENABLED=0 go build -o /dashboard ./internal/dashboard && CGO_ENABLED=0 go build -o /bootstrap ./cmd/bootstrap

FROM gcr.io/distroless/static
COPY --from=build /service /dashboard /bootstrap /
ENTRYPOINT ["/service"]
