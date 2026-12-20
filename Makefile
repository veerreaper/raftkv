.PHONY: dev test check
dev:
	cargo run --locked
test:
	cargo test --locked
check:
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo test --locked
	cargo build --locked --release
