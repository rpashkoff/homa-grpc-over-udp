.PHONY: all build run test bench tidy clean

APP_NAME := homa-example
CMD_DIR  := ./cmd/example

all: tidy build

tidy:
	go mod tidy

build:
	go build -o bin/$(APP_NAME) $(CMD_DIR)

run:
	go run $(CMD_DIR)

test:
	go test -v -race ./...

bench:
	go test -v -bench=. -benchmem ./bench/...

clean:
	rm -rf bin/
