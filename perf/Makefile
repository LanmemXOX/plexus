# 创建日期: 2026-11-10
# 功能: 构建 perfTX、perfRX 及其私有 Plexus 共享库。
# 历史:
#   2026-11-10 新增 perf 延迟与吞吐对比 demo 的构建配置。

CC ?= cc
CFLAGS ?= -std=c11 -O2 -g -Wall -Wextra -Wpedantic
LDFLAGS ?=
BUILD_DIR := build
LIB_DIR := $(BUILD_DIR)/lib
BIN_DIR := $(BUILD_DIR)/bin
OBJ_DIR := $(BUILD_DIR)/obj
PERF_CPPFLAGS := -D_POSIX_C_SOURCE=200809L -Iinclude -I../inc $(CPPFLAGS)
PERF_CFLAGS := $(CFLAGS) -fPIC -pthread
PERF_LDLIBS := -pthread -lrt
LIB_SRCS := $(wildcard ../src/lib/*.c)
LIB_OBJS := $(patsubst ../src/lib/%.c,$(OBJ_DIR)/lib/%.o,$(LIB_SRCS))

.PHONY: all clean

all: $(BIN_DIR)/perfTX $(BIN_DIR)/perfRX

$(LIB_DIR)/libplexus.so: $(LIB_OBJS) | $(LIB_DIR)
	$(CC) -shared -o $@ $(LIB_OBJS) $(LDFLAGS) $(PERF_LDLIBS)

$(BIN_DIR)/perfTX: $(OBJ_DIR)/perfTX_main.o $(OBJ_DIR)/perf_common.o \
		$(LIB_DIR)/libplexus.so | $(BIN_DIR)
	$(CC) -o $@ $(OBJ_DIR)/perfTX_main.o $(OBJ_DIR)/perf_common.o \
		-L$(LIB_DIR) -lplexus -Wl,-rpath,'$$ORIGIN/../lib' $(LDFLAGS) \
		$(PERF_LDLIBS)

$(BIN_DIR)/perfRX: $(OBJ_DIR)/perfRX_main.o $(OBJ_DIR)/perf_common.o \
		$(LIB_DIR)/libplexus.so | $(BIN_DIR)
	$(CC) -o $@ $(OBJ_DIR)/perfRX_main.o $(OBJ_DIR)/perf_common.o \
		-L$(LIB_DIR) -lplexus -Wl,-rpath,'$$ORIGIN/../lib' $(LDFLAGS) \
		$(PERF_LDLIBS)

LIB_HDRS := $(wildcard ../src/lib/*.h) ../inc/plexus/plexus.h

$(OBJ_DIR)/lib/%.o: ../src/lib/%.c $(LIB_HDRS) | $(OBJ_DIR)
	@mkdir -p $(dir $@)
	$(CC) $(PERF_CFLAGS) $(PERF_CPPFLAGS) -c $< -o $@

$(OBJ_DIR)/perf_common.o: common/perf_common.c include/perf_common.h \
		../inc/plexus/plexus.h | $(OBJ_DIR)
	$(CC) $(PERF_CFLAGS) $(PERF_CPPFLAGS) -c $< -o $@

$(OBJ_DIR)/perfTX_main.o: perfTX/main.c include/perf_common.h \
		../inc/plexus/plexus.h | $(OBJ_DIR)
	$(CC) $(PERF_CFLAGS) $(PERF_CPPFLAGS) -c $< -o $@

$(OBJ_DIR)/perfRX_main.o: perfRX/main.c include/perf_common.h \
		../inc/plexus/plexus.h | $(OBJ_DIR)
	$(CC) $(PERF_CFLAGS) $(PERF_CPPFLAGS) -c $< -o $@

$(BUILD_DIR) $(LIB_DIR) $(BIN_DIR) $(OBJ_DIR):
	mkdir -p $@

clean:
	rm -rf $(BUILD_DIR)
