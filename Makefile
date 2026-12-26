.PHONY: build

build:
ifeq ($(shell cargo locate-project --workspace --message-format plain),$(abspath ../Cargo.toml))
	$(MAKE) -C .. update-framework
else
	cargo update -p sandbox-framework
endif
	cargo build --locked --bins
