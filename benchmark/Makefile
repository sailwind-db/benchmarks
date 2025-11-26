.PHONY: all build clean

# Binary names
BINARY=benchmark
ROCKS_BINARY=rocksdb_benchmark

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get

# C++ parameters
CC=gcc
CXX=g++
CXXFLAGS=-std=c++20 -O3 -march=native -pthread -Wall
ROCKSDB_LIBS=-lrocksdb -lz -lbz2 -llz4 -lzstd -lsnappy

# Profiling support (set ENABLE_PROFILING=1 to enable)
ifdef ENABLE_PROFILING
CXXFLAGS+=-DENABLE_PROFILING
ROCKSDB_LIBS+=-lprofiler
endif

# Go build flags
LDFLAGS=-ldflags "-s -w"

# Source files
GO_SOURCES=benchmark.go sql_load.go sql_insert.go sql_update.go sql_read.go common.go
ROCKS_SOURCES=common.cpp config.cpp rocksdb_benchmark.cpp rocksdb_insert.cpp rocksdb_load.cpp rocksdb_update.cpp rocksdb_read.cpp

all: build

build: $(BINARY) $(ROCKS_BINARY)

extend_csv: extend_csv.cpp
	$(CC) -o extend_csv -O3 extend_csv.cpp

generate: generate.go
	$(GOBUILD) -o generate generate.go

$(BINARY): $(GO_SOURCES)
	$(GOBUILD) $(LDFLAGS) -o $(BINARY) $(GO_SOURCES)

$(ROCKS_BINARY): $(ROCKS_SOURCES)
	$(CXX) $(CXXFLAGS) -o $(ROCKS_BINARY) $(ROCKS_SOURCES) $(ROCKSDB_LIBS)

clean:
	$(GOCLEAN)
	rm -f $(BINARY)
	rm -f d1.db
	rm -f $(ROCKS_BINARY)
	rm -f extend_csv
	rm -f generate
	rm -f generated_data.csv
	rm -f rocksdb_benchmark.prof
	rm -rf rocksdb_data

test:
	$(GOTEST) -v ./...

deps:
	$(GOGET) github.com/mattn/go-sqlite3
