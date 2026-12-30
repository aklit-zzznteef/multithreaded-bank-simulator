CC = gcc
CFLAGS = -O2 -Wall -Wextra -std=gnu11

build/bank: src/bank.c src/bank.h
	mkdir -p build
	$(CC) $(CFLAGS) src/bank.c -o $@ -pthread

.PHONY: test
test: build/bank
	@set -e; for n in 1 2 4; do \
	    timeout 15s ./build/bank examples/transfers.txt $$n > build/run-$$n.txt; \
	    head -n 4 build/run-$$n.txt > build/result.txt; \
	    diff -u examples/expected.txt build/result.txt; \
	    echo "PASS ($$n threads)"; \
	done
