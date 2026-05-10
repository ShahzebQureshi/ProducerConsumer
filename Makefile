CC      = gcc
CFLAGS  = -std=c11 -Wall -Wextra -g -Iinclude
LDFLAGS = -lpthread

SRC_DIR  = src
OBJ_DIR  = obj
LOG_DIR  = logs

SRCS     = $(SRC_DIR)/main.c \
           $(SRC_DIR)/buffer.c \
           $(SRC_DIR)/threads.c \
           $(SRC_DIR)/logger.c \
           $(SRC_DIR)/visualizer.c

OBJS     = $(patsubst $(SRC_DIR)/%.c, $(OBJ_DIR)/%.o, $(SRCS))

TARGET   = prod_cons
TEST_BIN = test_runner

.PHONY: all clean test dirs

all: dirs $(TARGET)

dirs:
	@mkdir -p $(OBJ_DIR) $(LOG_DIR)

$(OBJ_DIR)/%.o: $(SRC_DIR)/%.c
	$(CC) $(CFLAGS) -c $< -o $@

$(TARGET): $(OBJS)
	$(CC) $(OBJS) $(LDFLAGS) -o $@

TEST_SRCS = tests/test_runner.c \
            $(SRC_DIR)/buffer.c \
            $(SRC_DIR)/threads.c \
            $(SRC_DIR)/visualizer.c

$(TEST_BIN): dirs $(TEST_SRCS)
	$(CC) $(CFLAGS) $(TEST_SRCS) $(LDFLAGS) -o $(TEST_BIN)

test: $(TEST_BIN)
	./$(TEST_BIN)

clean:
	rm -rf $(OBJ_DIR) $(TARGET) $(TEST_BIN) $(LOG_DIR)/*.log

valgrind: $(TARGET)
	valgrind --tool=memcheck --leak-check=full ./$(TARGET) -p 2 -c 2 -b 4 -n 5

helgrind: $(TARGET)
	valgrind --tool=helgrind ./$(TARGET) -p 2 -c 2 -b 4 -n 5
