# Makefile wrapper for tcmake build system
# Author: tca
# Date:   2026-07-03

TCMAKE_BUILD  := ../tcmake/bin/tcmake_build.sh
RSYNC         := rsync -av
MKDIR         := mkdir -p

# TCMAKE_PREFIX has no default: installing into the source tree would nest
# include/trinoquery inside include/ on every install.
ifdef TCMAKE_PREFIX
export TCMAKE_PREFIX
endif


.PHONY: all build clean distclean test install config help

all: build

build:
	@$(TCMAKE_BUILD) all
	@echo

test:
	@$(TCMAKE_BUILD) test
	@echo

install:
ifndef TCMAKE_PREFIX
	$(error TCMAKE_PREFIX is not set, e.g. 'make install TCMAKE_PREFIX=/usr/local')
endif
	@if [ "$$(cd "$(TCMAKE_PREFIX)" 2>/dev/null && pwd -P)" = "$$(pwd -P)" ]; then \
		echo "TCMAKE_PREFIX must not be the source tree"; exit 1; fi
	@echo "Installing trino-query to $(TCMAKE_PREFIX)/{bin,include/trinoquery,lib}"
	$(MKDIR) $(TCMAKE_PREFIX)/include/trinoquery
	$(MKDIR) $(TCMAKE_PREFIX)/lib
	$(RSYNC) build/bin/ $(TCMAKE_PREFIX)/bin/
	$(RSYNC) include/ $(TCMAKE_PREFIX)/include/trinoquery/
	$(RSYNC) build/lib/ $(TCMAKE_PREFIX)/lib/
	@echo

clean:
	@$(TCMAKE_BUILD) clean
	@echo

distclean:
	@$(TCMAKE_BUILD) distclean
	rm -rf bin lib include/trinoquery   # leftovers from old in-tree installs

	@echo

# Reconfigure (useful after changing CMakeLists.txt)
config:
	@$(TCMAKE_BUILD) config

help:
	@echo "tcmake build wrapper - Available targets:"
	@echo ""
	@echo "  make              - Build the project (same as 'make build')"
	@echo "  make build        - Configure and build"
	@echo "  make config       - Reconfigure CMake"
	@echo "  make test         - Build and run tests"
	@echo "  make install      - Install to TCMAKE_PREFIX (required)"
	@echo "  make clean        - Remove build artifacts"
	@echo "  make distclean    - Remove entire build directory"
	@echo "  make help         - Show this help message"
	@echo ""
	@echo "Variables:"
	@echo "  TCMAKE_PREFIX=/path - Install prefix; also where tcajson is found"
	@echo "                        (no default; may be set in the environment)"
	@echo ""
	@echo "Examples:"
	@echo "  make"
	@echo "  make test"
	@echo "  make install TCMAKE_PREFIX=/opt/local"
