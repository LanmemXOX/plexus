# Plexus 回归测试构建入口。
#
#   make -C tests            构建带停顿钩子的库、daemon 与回归程序
#   make -C tests clean      清理 tests/build
#
# 测试库固定打开 PLX_TEST_HOOKS，仅用于确定性构造多写者时序；
# 正式构建（根 Makefile）不定义该宏，钩子在编译期消失。

CC ?= cc
BUILD := build
LIB_DIR := $(BUILD)/lib
BIN_DIR := $(BUILD)/bin
OBJ_DIR := $(BUILD)/obj

CPPFLAGS ?=
CFLAGS ?=
LDFLAGS ?=

TEST_CPPFLAGS := -D_POSIX_C_SOURCE=200809L -DPLX_TEST_HOOKS=1 -I../inc -I../src -I../src/lib
TEST_CFLAGS := -std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -fPIC -pthread
TEST_LDLIBS := -pthread -lrt

LIB_SRCS := $(sort $(wildcard ../src/lib/*.c))
LIB_OBJS := $(patsubst ../src/lib/%.c,$(OBJ_DIR)/lib/%.o,$(LIB_SRCS))
DAEMON_OBJ := $(patsubst ../src/daemon/%.c,$(OBJ_DIR)/daemon_%.o,$(wildcard ../src/daemon/*.c))
TESTS := regress_segments regress_loop regress_mesh regress_review regress_baseline regress_writers regress_waiters regress_notify regress_fanout
TEST_OBJS := $(patsubst %,$(OBJ_DIR)/%.o,$(TESTS))
DEPS := $(LIB_OBJS:.o=.d) $(DAEMON_OBJ:.o=.d) $(TEST_OBJS:.o=.d)

LIB := $(LIB_DIR)/libplexus.so
DAEMON := $(BIN_DIR)/plexusd

.PHONY: all clean
.DELETE_ON_ERROR:

all: $(LIB) $(DAEMON) $(addprefix $(BIN_DIR)/,$(TESTS))

$(LIB): $(LIB_OBJS) | $(LIB_DIR)
	$(CC) -shared -o $@ $(LIB_OBJS) $(LDFLAGS) $(TEST_LDLIBS)

$(DAEMON): $(DAEMON_OBJ) $(OBJ_DIR)/control_faults.o $(LIB) | $(BIN_DIR)
	$(CC) -o $@ $(DAEMON_OBJ) $(OBJ_DIR)/control_faults.o -Wl,--wrap=send,--wrap=sendmsg -L$(LIB_DIR) -lplexus \
		-Wl,-rpath,'$$ORIGIN/../lib' $(LDFLAGS) $(TEST_LDLIBS)

$(BIN_DIR)/regress_mesh: $(OBJ_DIR)/daemon_flow.o $(OBJ_DIR)/daemon_mesh.o

$(BIN_DIR)/regress_review: $(OBJ_DIR)/daemon_set.o

$(BIN_DIR)/%: $(OBJ_DIR)/%.o $(LIB) | $(BIN_DIR)
	$(CC) -o $@ $(filter %.o,$^) -L$(LIB_DIR) -lplexus \
		-Wl,-rpath,'$$ORIGIN/../lib' $(LDFLAGS) $(TEST_LDLIBS)

$(OBJ_DIR)/lib/%.o: ../src/lib/%.c | $(OBJ_DIR)
	@mkdir -p $(dir $@)
	$(CC) $(TEST_CPPFLAGS) $(CPPFLAGS) $(TEST_CFLAGS) $(CFLAGS) -MMD -MP -c $< -o $@

$(OBJ_DIR)/daemon_%.o: ../src/daemon/%.c | $(OBJ_DIR)
	@mkdir -p $(dir $@)
	$(CC) $(TEST_CPPFLAGS) $(CPPFLAGS) $(TEST_CFLAGS) $(CFLAGS) -MMD -MP -c $< -o $@

$(OBJ_DIR)/%.o: %.c | $(OBJ_DIR)
	@mkdir -p $(dir $@)
	$(CC) $(TEST_CPPFLAGS) $(CPPFLAGS) $(TEST_CFLAGS) $(CFLAGS) -MMD -MP -c $< -o $@

$(LIB_DIR) $(BIN_DIR) $(OBJ_DIR):
	@mkdir -p $@

clean:
	rm -rf -- $(BUILD)

-include $(DEPS)
