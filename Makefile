.PHONY: generate-sbe build-aeronmd build-hot build-rust build-warm build test-hot test-rust test-warm test-conformance test-all bench-hot bench-hot-aeronmd bench-rust bench-rust-multiprocess bench-isolated bench-warm test-kafka-outage test-rebalance up down clean

generate-sbe:
	cd hot-plane && ./gradlew generateSbe

build-aeronmd:
	./scripts/build-aeronmd.sh

build-hot:
	cd hot-plane && ./gradlew compileJava compileTestJava

build-rust:
	cargo build --release --manifest-path hot-plane-rust/Cargo.toml

build-warm:
	cd warm-plane && go build ./...

build: generate-sbe build-hot build-rust build-warm

test-hot:
	cd hot-plane && ./gradlew test

test-rust:
	cargo clippy --manifest-path hot-plane-rust/Cargo.toml --all-targets -- -D warnings
	cargo test --manifest-path hot-plane-rust/Cargo.toml

test-warm:
	cd warm-plane && go vet ./... && go test -race -v -count=1 ./...

test-conformance: build-aeronmd build-rust
	./scripts/run-with-aeronmd.sh ./hot-plane/gradlew -p hot-plane rustConformanceTest

test-all: generate-sbe test-hot test-rust test-warm

bench-hot:
	cd hot-plane && ./gradlew ipcLatencyBench

bench-hot-aeronmd: build-aeronmd
	./scripts/run-with-aeronmd.sh ./hot-plane/gradlew -p hot-plane ipcLatencyBench

bench-rust: build-aeronmd build-rust
	./scripts/run-with-aeronmd.sh ./hot-plane-rust/target/release/tme_ipc_bench --mode threads

bench-rust-multiprocess: build-aeronmd build-rust
	./scripts/run-with-aeronmd.sh ./scripts/bench-rust-multiprocess.sh

bench-isolated: build-aeronmd build-rust
	./scripts/bench-isolated-cores.sh

bench-warm:
	cd warm-plane && go test -bench=. -benchmem -run='^$$' ./internal/engine/...

test-kafka-outage:
	cd hot-plane && ./gradlew kafkaOutageTest

test-rebalance:
	cd warm-plane && RUN_LIVE_KAFKA_TESTS=1 go test -race -v -count=1 -run TestLiveRedpandaRebalanceIdempotency ./internal/kafka/...

up:
	docker compose up -d

down:
	docker compose down -v

clean:
	cd hot-plane && ./gradlew clean
	rm -rf warm-plane/pkg/sbe
