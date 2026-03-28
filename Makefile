.PHONY: test bench run clean

test:
	go test ./... -race -count=1

bench:
	go test ./... -race -bench=. -benchmem -short

run:
	go run main.go

clean:
	go clean -testcache
