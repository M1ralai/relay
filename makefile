CC := clang

SANFLAGS := -fsanitize=address,undefined

CCFLAGS := -Iinclude -MMD -MP -Werror -Wextra -Wall \
           -Wpedantic -Wconversion -std=c99 -g -O0 \
           $(SANFLAGS) -fno-omit-frame-pointer -pthread

LDFLAGS := $(SANFLAGS) -pthread

# no sanitizers, use this one for benchmarks
RELEASEFLAGS := -Iinclude -MMD -MP -Werror -Wextra -Wall \
                -Wpedantic -Wconversion -std=c99 -O2 -pthread

# extra defines for both builds, normal settings are options (see config.h).
# objects do not track this, so clean first:
# make clean && make release DEFS="-DRELAY_TEST_NO_MEMORY"
DEFS ?=

SRCDIR := src
BINDIR := bin
LIBDIR := lib

SRC := $(wildcard $(SRCDIR)/*.c)
OBJ := $(patsubst $(SRCDIR)/%.c,$(LIBDIR)/%.o,$(SRC))
RELEASEOBJ := $(patsubst $(SRCDIR)/%.c,$(LIBDIR)/release/%.o,$(SRC))

$(BINDIR)/relay: $(OBJ)
	mkdir -p $(BINDIR)
	$(CC) $(LDFLAGS) $^ -o $@

$(LIBDIR)/%.o: $(SRCDIR)/%.c
	mkdir -p $(LIBDIR)
	$(CC) $(CCFLAGS) $(DEFS) -c $< -o $@

.PHONY: release
release: $(BINDIR)/relay-release

$(BINDIR)/relay-release: $(RELEASEOBJ)
	mkdir -p $(BINDIR)
	$(CC) -pthread $^ -o $@

$(LIBDIR)/release/%.o: $(SRCDIR)/%.c
	mkdir -p $(LIBDIR)/release
	$(CC) $(RELEASEFLAGS) $(DEFS) -c $< -o $@

# needs python3. builds its own binaries under lib/test
.PHONY: test
test:
	CC=$(CC) python3 tests/relay_test.py

# go does not notice changes under src and include, the define makes it rebuild
.PHONY: go-test
go-test:
	CGO_CFLAGS="-O2 -g -DRELAY_BUILD=$$(cat src/*.c include/*.h | cksum | cut -d' ' -f1)" \
		go test -race -count=1 -timeout 120s .

.PHONY: bench
bench: release
	$(CC) -std=c11 -O2 -Wall -Wextra -pthread tests/bench.c -o $(BINDIR)/bench
	python3 tests/bench.py

.PHONY: clean
clean:
	rm -rf $(LIBDIR)/* $(BINDIR)/*

-include $(OBJ:.o=.d) $(RELEASEOBJ:.o=.d)
