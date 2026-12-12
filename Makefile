.PHONY: build test chaos chaos-bug demo clean
build:
	go build -o bin/kvnode ./cmd/kvnode
	go build -o bin/chaos ./cmd/chaos
test:
	go vet ./... && go test -race -count=1 ./...
chaos: build        ## 3-node cluster, 30s of kills/partitions/delays, then verify linearizability
	./bin/chaos -duration 30s
chaos-bug: build    ## same, with a deliberate stale-read bug: the checker must catch it
	./bin/chaos -duration 10s -stale-reads -faults ""; test $$? -eq 1
demo: build
	./scripts/demo.sh
clean:
	rm -rf bin history*.json
