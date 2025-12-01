_default:
	@just --list

alias c := clippy

fmt:
	cargo +nightly fmt

clippy:
	cargo clippy
