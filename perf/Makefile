# 创建日期: 2026-11-10
# 功能: 构建 perfTX、perfRX、plexusd 及其私有 Plexus 共享库。
# 历史:
#   2026-11-10 新增 perf 延迟与吞吐对比 demo 的构建配置。
#   2026-11-16 增加 plexusd 目标，支持 shared memory 后端压测。
#   2026-11-25 强制镜像警告与 -Werror，新增 -MMD -MP 头文件依赖跟踪；
#              调用方只能追加参数，不能覆盖基础编译选项。

CC ?= cc
CFLAGS ?=
LDFLAGS ?=
BUILD_DIR := build
LIB_DIR := $(BUILD_DIR)/lib
BIN_DIR := $(BUILD_DIR)/bin
OBJ_DIR := $(BUILD_DIR)/obj

# 基础选项强制生效；CFLAGS/CPPFLAGS 由调用方追加，用于临时收紧或放宽检查。
PERF_CPPFLAGS := -D_POSIX_C_SOURCE=200809L -Iinclude -I../inc -I../src
PERF_CFLAGS := -std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -fPIC -pthread
PERF_LDLIBS := -pthread -lrt

LIB_SRCS := $(wildcard ../src/lib/*.c)
LIB_OBJS := $(patsubst ../src/lib/%.c,$(OBJ_DIR)/lib/%.o,$(LIB_SRCS))
DAEMON_OBJ := $(patsubst ../src/daemon/%.c,$(OBJ_DIR)/daemon_%.o,$(wildcard ../src/daemon/*.c))
PERF_OBJS := $(OBJ_DIR)/perf_common.o $(OBJ_DIR)/perfTX_main.o \
	$(OBJ_DIR)/perfRX_main.o $(DAEMON_OBJ)
DEPS := $(LIB_OBJS:.o=.d) $(PERF_OBJS:.o=.d)
DAEMON := $(BIN_DIR)/plexusd

.PHONY: all clean

all: $(BIN_DIR)/perfTX $(BIN_DIR)/perfRX $(DAEMON)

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

$(DAEMON): $(DAEMON_OBJ) $(LIB_DIR)/libplexus.so | $(BIN_DIR)
	$(CC) -o $@ $(DAEMON_OBJ) \
		-L$(LIB_DIR) -lplexus -Wl,-rpath,'$$ORIGIN/../lib' $(LDFLAGS) \
		$(PERF_LDLIBS)

LIB_HDRS := $(wildcard ../src/lib/*.h) ../inc/plexus/plexus.h

$(OBJ_DIR)/lib/%.o: ../src/lib/%.c $(LIB_HDRS) | $(OBJ_DIR)
	@mkdir -p $(dir $@)
	$(CC) $(PERF_CPPFLAGS) $(CPPFLAGS) $(PERF_CFLAGS) $(CFLAGS) -MMD -MP \
		-c $< -o $@

$(OBJ_DIR)/perf_common.o: common/perf_common.c include/perf_common.h \
		$(LIB_HDRS) | $(OBJ_DIR)
	$(CC) $(PERF_CPPFLAGS) $(CPPFLAGS) $(PERF_CFLAGS) $(CFLAGS) -MMD -MP \
		-c $< -o $@

$(OBJ_DIR)/perfTX_main.o: perfTX/main.c include/perf_common.h \
		$(LIB_HDRS) | $(OBJ_DIR)
	$(CC) $(PERF_CPPFLAGS) $(CPPFLAGS) $(PERF_CFLAGS) $(CFLAGS) -MMD -MP \
		-c $< -o $@

$(OBJ_DIR)/perfRX_main.o: perfRX/main.c include/perf_common.h \
		$(LIB_HDRS) | $(OBJ_DIR)
	$(CC) $(PERF_CPPFLAGS) $(CPPFLAGS) $(PERF_CFLAGS) $(CFLAGS) -MMD -MP \
		-c $< -o $@

$(OBJ_DIR)/daemon_%.o: ../src/daemon/%.c $(LIB_HDRS) | $(OBJ_DIR)
	$(CC) $(PERF_CPPFLAGS) $(CPPFLAGS) $(PERF_CFLAGS) $(CFLAGS) -MMD -MP \
		-c $< -o $@

$(BUILD_DIR) $(LIB_DIR) $(BIN_DIR) $(OBJ_DIR):
	mkdir -p $@

clean:
	rm -rf $(BUILD_DIR)

-include $(DEPS)
