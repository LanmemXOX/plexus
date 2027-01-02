# Plexus build entry point.
#
#   make debug    build library, daemon and demos
#   make release  build libplexus.so and plexusd (no demos)
#   make clean    remove the complete build tree
#
# CC/CFLAGS/CPPFLAGS/LDFLAGS/LDLIBS accept caller flags; mandatory project
# flags stay in internal variables so command-line overrides cannot drop them.
# No generated source, configure step or external build-system dependency.

CC ?= cc
BUILD_DIR := build
LIB_DIR := $(BUILD_DIR)/lib
BIN_DIR := $(BUILD_DIR)/bin
OBJ_DIR := $(BUILD_DIR)/obj

CPPFLAGS ?=
CFLAGS ?= -O2
LDFLAGS ?=
LDLIBS ?=

PLEXUS_CPPFLAGS := -Iinc -Isrc -D_POSIX_C_SOURCE=200809L
PLEXUS_CFLAGS := -std=c11 -Wall -Wextra -Wpedantic -fPIC -pthread
PLEXUS_MODE_CPPFLAGS :=
PLEXUS_MODE_CFLAGS :=

PLEXUS_VERSION := 0.32.0
LIB_MAJOR := 0
LIB_NAME := libplexus.so
LIB_SONAME := $(LIB_NAME).$(LIB_MAJOR)
LIB_VERSION := $(LIB_NAME).$(PLEXUS_VERSION)
LIB := $(LIB_DIR)/$(LIB_VERSION)
LIB_ABI := $(LIB_DIR)/$(LIB_SONAME)
LIB_DEV := $(LIB_DIR)/$(LIB_NAME)
DAEMON := $(BIN_DIR)/plexusd
DEMOS := $(BIN_DIR)/procTX $(BIN_DIR)/procRX $(BIN_DIR)/plxsync

LIB_SRCS := $(sort $(wildcard src/lib/*.c))
DAEMON_SRCS := $(sort $(wildcard src/daemon/*.c))
ifeq ($(WITH_DPDK),1)
DPDK_CFLAGS ?= $(shell pkg-config --cflags libdpdk)
DPDK_LIBS ?= $(shell pkg-config --libs libdpdk)
DAEMON_SRCS += src/pmd/dpdk.c
PLEXUS_CPPFLAGS += -DPLX_DPDK
$(OBJ_DIR)/src/pmd/dpdk.o: PLEXUS_CFLAGS += $(DPDK_CFLAGS) -Wno-pedantic
endif
PROCTX_SRCS := $(sort $(wildcard demo/procTX/*.c))
PROCRX_SRCS := $(sort $(wildcard demo/procRX/*.c))

LIB_OBJS := $(patsubst %.c,$(OBJ_DIR)/%.o,$(LIB_SRCS))
DAEMON_OBJS := $(patsubst %.c,$(OBJ_DIR)/%.o,$(DAEMON_SRCS))
PROCTX_OBJS := $(patsubst %.c,$(OBJ_DIR)/%.o,$(PROCTX_SRCS))
PROCRX_OBJS := $(patsubst %.c,$(OBJ_DIR)/%.o,$(PROCRX_SRCS))
OBJS := $(LIB_OBJS) $(DAEMON_OBJS) $(PROCTX_OBJS) $(PROCRX_OBJS) $(OBJ_DIR)/demo/pair/main.o
DEPS := $(OBJS:.o=.d)

RPATH := -Wl,-rpath,'$$ORIGIN/../lib'
LIB_LINK := -L$(LIB_DIR) -lplexus
COMMON_LIBS := $(LIB_LINK) -pthread -lrt

.PHONY: all debug release clean dpdk check
.DELETE_ON_ERROR:

.DEFAULT_GOAL := all
all: debug

dpdk:
	$(MAKE) release build-dpdk/bin/plxsync BUILD_DIR=build-dpdk WITH_DPDK=1

debug: PLEXUS_MODE_CFLAGS += -O0 -g3
debug: PLEXUS_MODE_CPPFLAGS += -DPLEXUS_DEBUG=1
debug: $(LIB_DEV) $(DAEMON) $(DEMOS)
	@printf 'Debug artifacts: %s %s %s\n' '$(LIB_DIR)' '$(BIN_DIR)' '(includes procTX, procRX and plxsync)'

release: PLEXUS_MODE_CFLAGS += -O2 -DNDEBUG
release: PLEXUS_MODE_CPPFLAGS += -DPLEXUS_RELEASE=1
release: $(LIB_DEV) $(DAEMON)
	@printf 'Release artifacts: %s %s\n' '$(LIB_DIR)' '$(BIN_DIR)'

$(LIB): $(LIB_OBJS) | $(LIB_DIR)
	@test -n '$(LIB_SRCS)' || { \
		printf 'error: no C sources in src/lib; add the library implementation first.\n' >&2; \
		exit 1; \
	}
	$(CC) -shared -Wl,-soname,$(LIB_SONAME) $(LDFLAGS) -o $@ $(LIB_OBJS) $(LDLIBS) -pthread -lrt

$(LIB_ABI): $(LIB)
	ln -sfn $(LIB_VERSION) $@

$(LIB_DEV): $(LIB_ABI)
	ln -sfn $(LIB_SONAME) $@

$(DAEMON): $(DAEMON_OBJS) $(LIB_DEV) | $(BIN_DIR)
	@test -n '$(DAEMON_SRCS)' || { \
		printf 'error: no C sources in src/daemon; add the plexusd implementation first.\n' >&2; \
		exit 1; \
	}
	$(CC) $(LDFLAGS) -o $@ $(DAEMON_OBJS) $(RPATH) $(COMMON_LIBS) $(DPDK_LIBS) $(LDLIBS)

$(BIN_DIR)/procTX: $(PROCTX_OBJS) $(LIB_DEV) | $(BIN_DIR)
	@test -n '$(PROCTX_SRCS)' || { \
		printf 'error: no C sources in demo/procTX; add the publisher demo first.\n' >&2; \
		exit 1; \
	}
	$(CC) $(LDFLAGS) -o $@ $(PROCTX_OBJS) $(RPATH) $(COMMON_LIBS) $(LDLIBS)

$(BIN_DIR)/procRX: $(PROCRX_OBJS) $(LIB_DEV) | $(BIN_DIR)
	@test -n '$(PROCRX_SRCS)' || { \
		printf 'error: no C sources in demo/procRX; add the subscriber demo first.\n' >&2; \
		exit 1; \
	}
	$(CC) $(LDFLAGS) -o $@ $(PROCRX_OBJS) $(RPATH) $(COMMON_LIBS) $(LDLIBS)

$(BIN_DIR)/plxsync: $(OBJ_DIR)/demo/pair/main.o $(LIB_DEV) | $(BIN_DIR)
	$(CC) $(LDFLAGS) -o $@ $< $(RPATH) $(COMMON_LIBS) $(LDLIBS)

$(OBJ_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	$(CC) $(CPPFLAGS) $(PLEXUS_CPPFLAGS) $(PLEXUS_MODE_CPPFLAGS) \
		$(CFLAGS) $(PLEXUS_CFLAGS) $(PLEXUS_MODE_CFLAGS) -MMD -MP -c $< -o $@

$(LIB_DIR) $(BIN_DIR):
	@mkdir -p $@

check: debug
	python3 tests/encoding.py
	sh script/run_demo.sh
	sh tests/run_regress.sh
	python3 tests/cluster.py
	python3 tests/flow.py
	python3 tests/mesh.py
	python3 tests/capacity.py
	python3 tests/scale.py
	python3 tests/demand.py
	python3 tests/fabric.py

clean:
	rm -rf -- $(BUILD_DIR)

-include $(DEPS)
