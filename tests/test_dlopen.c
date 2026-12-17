/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * libtsdb.so loaded with dlopen by a program that does not link it, as Java FFM (SymbolLookup.libraryLookup),
 * Python ctypes and the Python extension load the engine. test_shared links -ltsdb, so the library is there before
 * main and a load-time refusal never shows there. A thread-local of the library with the initial-exec model marks it
 * STATIC_TLS, and glibc then refuses every dlopen of it ("cannot allocate memory in static TLS block": its TLS does
 * not fit the static surplus): src/busguard.c's frame pointer had it once.
 *
 * Usage: test_dlopen SCRATCH PATH-TO-LIBTSDB
 */
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>

#include "watchdog.h"

int main(int argc, char **argv)
{
    th_watchdog("test_dlopen", 60);
    if (argc < 3) {
        fprintf(stderr, "usage: %s SCRATCH LIBTSDB\n", argv[0]);
        return 2;
    }
    void *h = dlopen(argv[2], RTLD_NOW | RTLD_LOCAL);
    if (!h) {
        fprintf(stderr, "test_dlopen: FAILED: dlopen %s: %s\n", argv[2], dlerror());
        return 1;
    }
    int (*abi)(void) = (int (*)(void))dlsym(h, "tsdb_abi_version");
    const char *(*ver)(void) = (const char *(*)(void))dlsym(h, "tsdb_version");
    int (*guard)(void) = (int (*)(void))dlsym(h, "tsdb_sigbus_guard_install");
    if (!abi || !ver || !guard) {
        fprintf(stderr, "test_dlopen: FAILED: a public symbol is missing: %s\n", dlerror());
        return 1;
    }
    /* the guard's install is a call into the library that touches its thread-local frame pointer's module; it may
     * refuse (TSan, a sanitizer keeping SIGBUS), which is not what this test is about */
    int g = guard();
    printf("test_dlopen: OK: %s loaded with dlopen (version %s, abi %d, guard %d)\n", argv[2], ver(), abi(), g);
    return 0;
}
