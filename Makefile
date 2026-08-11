.PHONY: build run demo test test-short bench clean docker

build:
	go build -o bin/qmax ./cmd/qmax
	go build -o bin/demo ./cmd/demo

run:
	go run ./cmd/qmax -addr :8080 -data ./qmax-data

demo:
	go run ./cmd/demo -server http://localhost:8080

test:
	go test ./... -race -count=1

test-short:
	go test ./... -race -count=1 -short

bench:
	go test ./internal/broker -bench=. -benchtime=3s -run='^$$'

docker:
	docker build -t qmax .

clean:
	rm -rf bin qmax-data
