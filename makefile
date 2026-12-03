CC := clang
CCFLAGS := -Iinclude -MMD -MP -Werror -Wextra -Wall -Wpedantic -Wconversion -std=c99 

SRCDIR := src
BINDIR := bin
LIBDIR := lib

SRC := $(wildcard $(SRCDIR)/*.c)
OBJ := $(patsubst $(SRCDIR)/%.c,$(LIBDIR)/%.o,$(SRC))

$(LIBDIR)/%.o: $(SRCDIR)/%.c
	mkdir -p $(LIBDIR)
	$(CC) $(CCFLAGS) -c $< -o $@

$(BINDIR)/mredis: $(OBJ)
	mkdir -p $(BINDIR)
	$(CC) $^ -o $@

clean:
	rm -rf $(LIBDIR)/* $(BINDIR)/*

-include $(OBJ:.o=.d)
