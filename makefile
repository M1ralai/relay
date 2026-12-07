CC := clang

SANFLAGS := -fsanitize=address,undefined

CCFLAGS := -Iinclude -MMD -MP -Werror -Wextra -Wall \
           -Wpedantic -Wconversion -std=c99 -g -O0 \
           $(SANFLAGS) -fno-omit-frame-pointer -pthread

LDFLAGS := $(SANFLAGS) -pthread

SRCDIR := src
BINDIR := bin
LIBDIR := lib

SRC := $(wildcard $(SRCDIR)/*.c)
OBJ := $(patsubst $(SRCDIR)/%.c,$(LIBDIR)/%.o,$(SRC))

$(BINDIR)/relay: $(OBJ)
	mkdir -p $(BINDIR)
	$(CC) $(LDFLAGS) $^ -o $@

$(LIBDIR)/%.o: $(SRCDIR)/%.c
	mkdir -p $(LIBDIR)
	$(CC) $(CCFLAGS) -c $< -o $@

.PHONY: clean
clean:
	rm -rf $(LIBDIR)/* $(BINDIR)/*

-include $(OBJ:.o=.d)
