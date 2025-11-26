
#include "rocksdb_insert.h"
#include "common.h"

#include <iomanip>
#include <iostream>
#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

void insertBenchmarkWorker(rocksdb::DB* db,
                           int insertCount,
                           int batchSize,
                           int64_t minTime,
                           int64_t timeDiff,
                           const std::vector<std::string>& stations,
                           std::atomic<int64_t>& totalRowsInserted,
                           int workerID,
                           int report_interval) {
    std::mt19937_64 rng(std::chrono::high_resolution_clock::now().time_since_epoch().count() + workerID);
    std::uniform_int_distribution<int64_t> timeDist(0, timeDiff);
    std::uniform_int_distribution<int64_t> nanoDist(0, 999999999);
    std::uniform_int_distribution<size_t> stationDist(0, stations.size() - 1);
    std::uniform_real_distribution<double> sensorDist(0.0, 1.0);

    rocksdb::WriteBatch writeBatch;
    int batchCount = 0;

    for (int i = 0; i < insertCount; i++) {
        // Generate random timestamp with nanosecond precision
        int64_t randomSeconds = timeDist(rng);
        int64_t randomNanos = nanoDist(rng);
        int64_t timestamp = minTime + randomSeconds;

        // Format timestamp as ISO 8601 with nanoseconds
        time_t t = timestamp;
        struct tm tm_info;
        if (localtime_r(&t, &tm_info) == nullptr) {
            std::cerr << "Error converting time" << std::endl;
            continue;
        }
        char timeStr[40];
        strftime(timeStr, sizeof(timeStr), "%Y-%m-%dT%H:%M:%S", &tm_info);

        // Append nanoseconds
        char fullTimeStr[64];
        snprintf(fullTimeStr, sizeof(fullTimeStr), "%s.%09ld", timeStr, randomNanos);

        // Generate random station
        std::string stationID = stations[stationDist(rng)];

        // Generate key
        std::string key = makeKey(std::string(fullTimeStr), stationID);

        // Generate random sensor values (binary format)
        double sensor_values[k_num_sensors];
        for (int j = 0; j < k_num_sensors; j++) {
            sensor_values[j] = sensorDist(rng);
        }

        writeBatch.Put(key, rocksdb::Slice(reinterpret_cast<const char*>(sensor_values), sizeof(double) * k_num_sensors));
        batchCount++;

        // Commit batch if we reach the batch size
        if (batchSize > 0 && batchCount >= batchSize) {
            rocksdb::Status status = db->Write(rocksdb::WriteOptions(), &writeBatch);
            if (!status.ok()) {
                std::cerr << "Error writing batch: " << status.ToString() << std::endl;
                return;
            }
            writeBatch.Clear();
            batchCount = 0;
        }

        // Report progress
        int64_t totalRows = totalRowsInserted.fetch_add(1) + 1;
        if (totalRows % report_interval == 0) {
            std::cout << time_string() << "Inserted " << totalRows << " rows..." << std::endl;
        }
    }

    // Commit any remaining items
    if (batchCount > 0) {
        rocksdb::Status status = db->Write(rocksdb::WriteOptions(), &writeBatch);
        if (!status.ok()) {
            std::cerr << "Error writing final batch: " << status.ToString() << std::endl;
        }
    }
}


double runInsertBenchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range) {
    std::cout << "\n" << time_string() << "=== Starting INSERT Benchmark (concurrency: " << config.concurrency
              << ", insert-count: " << config.insertCount
              << ", insert-batch-size: " << config.insertBatchSize << ") ===" << std::endl;

    // Use time range from database
    int64_t timeDiff = time_range.max_time_seconds - time_range.min_time_seconds;

    // Station IDs
    std::vector<std::string> stations = {"st0", "st1", "st2", "st3", "st4",
                                        "st5", "st6", "st7", "st8", "st9"};

    // Start timing
    auto startTime = std::chrono::high_resolution_clock::now();

    std::vector<std::thread> workers;
    std::atomic<int64_t> totalRowsInserted{0};

    // Distribute work among workers
    int rowsPerWorker = config.insertCount / config.concurrency;
    int remainder = config.insertCount % config.concurrency;

    for (int workerID = 0; workerID < config.concurrency; workerID++) {
        int workerInsertCount = rowsPerWorker;
        if (workerID < remainder) {
            workerInsertCount++;
        }

        workers.emplace_back(insertBenchmarkWorker, db, workerInsertCount,
                           config.insertBatchSize, time_range.min_time_seconds, timeDiff,
                           std::cref(stations), std::ref(totalRowsInserted), workerID, config.report_interval);
    }

    // Wait for all workers to finish
    for (auto& worker : workers) {
        worker.join();
    }

    // End timing
    auto endTime = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

    double seconds = duration.count() / 1000.0;
    double rows_per_second = config.insertCount / seconds;

    std::cout << "\n" << time_string() << "=== INSERT Benchmark Complete ===" << std::endl;
    std::cout << time_string() << "Total rows inserted: " << totalRowsInserted.load() << std::endl;
    std::cout << time_string() << "Time taken: " << std::fixed << std::setprecision(2) << seconds << "s" << std::endl;
    std::cout << time_string() << "Rows per second: " << std::fixed << std::setprecision(2)
              << rows_per_second << std::endl;

    // Get database size
    uint64_t dbSize = 0;
    db->GetAggregatedIntProperty("rocksdb.total-sst-files-size", &dbSize);
    std::cout << time_string() << "Database size: " << std::fixed << std::setprecision(2)
              << (dbSize / (1024.0 * 1024.0)) << " MB" << std::endl;

    return rows_per_second;
}

