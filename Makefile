.PHONY: test bench vet
vet:
	go vet ./...
test:
	go test -race -count=3 ./...
bench:
	go test -run xxx -bench 'CommitLatency' -benchtime=3000x ./raft/
	go test -run xxx -bench 'Throughput' -benchtime=20000x ./raft/
	go test -run xxx -bench 'Put' -benchtime=20000x ./kv/
