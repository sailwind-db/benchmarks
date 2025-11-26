# SailWind benchmarks

This repository implements basic SQL storage engine benchmarks, for three databases: SQLite, PostgreSQL, and SailWind prototype (RocksDB).
To use a benchmark, you must first generate a dataset using the `generate` tool below.

The dataset will be a time series of the following form:

```
timestamp,station id,sensor0,...,sensor99
```

The timeseries will give numeric values for 100 sensors, for 10 stations (labeled `st0`, ..., `st9`), for a range of time readings. The dataset is initially generated as a CSV file and can be loaded into any of the three systems above. When loaded, the dataset is represented as a table with `(time, station id)` primary key, with time stored as a formatted string.

It is possible to run the following benchmarks:
* `--load` - sequentially bulk-loads data into the database, 10k rows at a time
* `--insert` - performs random INSERTs into the dataset, performing 10 inserts in one transaction
* `--update` - performs range UPDATE queries, each affecting approximately 300 rows
* `--read-interval` - performs an aggregation over an interval of keys, each including approximately 300 rows
* `--read-point` - performs random lookups of keys that are guaranteed to exist

Each benchmark reports throughput in rows-per-second. For datasets that don't fit in memory, these benchmarks represent I/O-bound workloads.

# Prerequisites
Install gcc, golang, RocksDB, PostgreSQL.

On Ubuntu, install required libraries and tools:

```bash
sudo apt update
sudo apt install build-essential sudo liblz4-dev zstd librocksdb-dev wget
```

To install golang, follow instructions in https://go.dev/doc/install

or (on `x86_64` linux), run
```bash
wget https://go.dev/dl/go1.25.4.linux-amd64.tar.gz
tar xzvf go1.25.4.linux-amd64.tar.gz
export PATH=${PATH}:$(pwd)/go/bin
```

# Install PostgreSQL for benchmarking

On Ubuntu, run

```bash
sudo apt install postgresql
service postgresql start
echo "CREATE ROLE username WITH LOGIN PASSWORD 'password'; CREATE DATABASE benchmark; GRANT ALL PRIVILEGES ON DATABASE benchmark TO username;" | sudo -u postgres psql
echo "GRANT ALL ON SCHEMA public TO username;" | sudo -u postgres psql benchmark
```

# To build benchmarks and generate the dataset

```bash
cd benchmark
make generate benchmark rocksdb_benchmark

# Generate 1GB
./generate --size 1073741824 > /tmp/data.csv
```

# To run benchmarks
```bash

# Run sqlite benchmark
./benchmark --db-type sqlite --csv /tmp/data.csv --db /tmp/db.db --load --insert --update --read-point --read-interval --name 1GB-sqlite --report report.csv

# Run RocksDB (SailWind prototype) benchmark
./rocksdb_benchmark --csv /tmp/data.csv --db /tmp/rocks.db --preset leveled --name 1GB-rocksdb --report report.csv

# Run postgres benchmark
./benchmark --db-type postgres --pg-url "postgresql://username:password@localhost:5432/benchmark?sslmode=disable" --csv /tmp/data.csv --name 1GB-postgres --report postgres-report.csv --load --insert --update --read-point --read-interval

```
