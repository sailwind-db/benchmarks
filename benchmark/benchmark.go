package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/mattn/go-sqlite3"
)

func main() {
	// Command-line flags
	dbType := flag.String("db-type", "sqlite", "Database type: sqlite or postgres")
	csvPath := flag.String("csv", "/media/data/repo/TSM-Bench/datasets/d1.csv", "Path to CSV file")
	dbPath := flag.String("db", "./d1.db", "Path to SQLite database file")
	pgURL := flag.String("pg-url", "postgresql://postgres:password@localhost:5432/benchmark?sslmode=disable", "PostgreSQL connection string")
	loadBatchSize := flag.Int("load-batch-size", 10000, "Number of rows per transaction (0 = all in one transaction)")
	insertBatchSize := flag.Int("insert-batch-size", 10, "Number of rows per transaction for INSERT benchmark")
	updateBatchSize := flag.Int("update-batch-size", 10, "Number of updates per transaction for UPDATE benchmark")
	inputBatchSize := flag.Int("input-batch-size", 1000, "Number of rows per batch for concurrent loading")
	concurrency := flag.Int("concurrency", 4, "Number of concurrent workers")
	doLoad := flag.Bool("load", false, "Load data from CSV file")
	doInsert := flag.Bool("insert", false, "Run INSERT benchmark with random data")
	doUpdate := flag.Bool("update", false, "Run UPDATE benchmark")
	doReadPoint := flag.Bool("read-point", false, "Run point read benchmark")
	doReadInterval := flag.Bool("read-interval", false, "Run interval read benchmark")
	insertCount := flag.Int("insert-count", 1000000, "Number of rows to insert in benchmark mode")
	updateCount := flag.Int("update-count", 100000, "Number of update operations to perform")
	readPointCount := flag.Int("read-point-count", 1000000, "Number of read operations to perform")
	readIntervalCount := flag.Int("read-interval-count", 100000, "Number of interval read operations to perform")
	runName := flag.String("name", "", "Name for this benchmark run (used in CSV report)")
	reportPath := flag.String("report", "", "Output CSV report file path")
	flag.Parse()

	if !*doLoad && !*doInsert && !*doUpdate && !*doReadPoint && !*doReadInterval {
		fmt.Println("Error: Please specify at least one of --load, --insert, --update, --read-point, or --read-interval")
		flag.Usage()
		os.Exit(1)
	}

	// Validate database type
	if *dbType != "sqlite" && *dbType != "postgres" {
		fmt.Printf("Error: Invalid database type '%s'. Must be 'sqlite' or 'postgres'\n", *dbType)
		os.Exit(1)
	}

	var db *sql.DB
	var err error
	var connectionString string
	writeConcurrency := *concurrency

	// Ensure PostgreSQL database exists if using postgres
	if *dbType == "postgres" {
		_, err := ensurePostgresDB(*pgURL)
		if err != nil {
			log.Fatalf("Failed to ensure database exists: %v", err)
		}
	} else if *dbType == "sqlite" {
		log.Print("Using SQLite database. Setting write concurrency to 1.")
		writeConcurrency = 1
	}

	// Collect results
	var results []BenchmarkResult

	if *doLoad {
		loadResult := loadFromCSV(*dbType, *dbPath, *pgURL, *csvPath, *loadBatchSize, *inputBatchSize, writeConcurrency)
		db = loadResult.db
		results = append(results, BenchmarkResult{*dbType, "load", loadResult.rowsPerSecond})
	} else {
		// Open database based on type
		if *dbType == "sqlite" {
			connectionString = *dbPath
			db, err = sql.Open("sqlite3", connectionString)
		} else {
			connectionString = *pgURL
			db, err = sql.Open("pgx", connectionString)
		}
		if err != nil {
			log.Fatal(err)
		}
	}

	defer db.Close()

	// Get time range from database if running any benchmark
	var timeRange TimeRange
	if *doInsert || *doUpdate || *doReadPoint || *doReadInterval {
		timeRange = getTimeRangeFromDB(*dbType, db)
		fmt.Printf("Database time range: %s to %s\n",
			timeRange.minTime.Format("2006-01-02T15:04:05"),
			timeRange.maxTime.Format("2006-01-02T15:04:05"))
	}

	if *doInsert {
		throughput := runInsertBenchmark(db, *dbType, *insertCount, *insertBatchSize, writeConcurrency, connectionString, timeRange)
		results = append(results, BenchmarkResult{*dbType, "insert", throughput})
	}

	if *doUpdate {
		throughput := runUpdateBenchmark(db, *dbType, *updateCount, *updateBatchSize, writeConcurrency, connectionString, timeRange)
		results = append(results, BenchmarkResult{*dbType, "update", throughput})
	}

	if *doReadPoint {
		throughput := runReadPointBenchmark(db, *dbType, *readPointCount, *concurrency, connectionString, timeRange)
		results = append(results, BenchmarkResult{*dbType, "read-point", throughput})
	}

	if *doReadInterval {
		throughput := runReadIntervalBenchmark(db, *dbType, *readIntervalCount, *concurrency, connectionString, timeRange)
		results = append(results, BenchmarkResult{*dbType, "read-interval", throughput})
	}

	// Write CSV report if requested
	if *reportPath != "" {
		fmt.Printf("\nAppending results to: %s\n", *reportPath)
		if err := writeCSVReport(*reportPath, *runName, results); err != nil {
			log.Fatalf("Error writing report: %v", err)
		}
		fmt.Println("Report appended successfully")
	}
}
