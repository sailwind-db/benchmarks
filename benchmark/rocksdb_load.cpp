
#include "common.h"
#include "rocksdb_load.h"

#include <iostream>
#include <fstream>
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/table.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/cache.h>
#include <vector>
#include <string>
#include <thread>
#include <atomic>
#include <chrono>
#include <iomanip>

std::vector<std::string> splitCSV(const std::string& line) {
    std::vector<std::string> result;
    std::stringstream ss(line);
    std::string item;

    while (std::getline(ss, item, ',')) {
        result.push_back(item);
    }

    return result;
}

void loadWorker(rocksdb::DB* db,
                ThreadSafeQueue<RowBatch>& queue,
                int batchSize,
                int report_interval,
                std::atomic<int64_t>& totalRowsInserted) {
    RowBatch batch;
    int batchCount = 0;
    rocksdb::WriteBatch writeBatch;
    std::vector<std::array<double, k_num_sensors>> sensor_values;

    while (queue.pop(batch)) {
      if (batch.rows.size() > sensor_values.capacity()) {
        sensor_values.reserve(batch.rows.size());
      }
      for (const auto& record : batch.rows) {
          if (record.size() < 2) continue;

          // Extract time and station (first two columns)
          std::string key = makeKey(record[0], record[1]);

          // Convert CSV sensor values to binary format
          sensor_values.emplace_back();
          assert(record.size() == k_num_sensors + 2);
          for (int i = 0; i < k_num_sensors; i++) {
              sensor_values.back()[i] = std::stod(record[i + 2]);
          }

          writeBatch.Put(key, rocksdb::Slice(reinterpret_cast<const char*>(&sensor_values.back()[0]),
             k_num_sensors * sizeof(double)));
          batchCount++;

          // Commit batch if we reach the batch size
          if (batchSize > 0 && batchCount >= batchSize) {
              rocksdb::Status status = db->Write(rocksdb::WriteOptions(), &writeBatch);
              if (!status.ok()) {
                  std::cerr << "Error writing batch: " << status.ToString() << std::endl;
                  return;
              }
              writeBatch.Clear();
              sensor_values.clear();
              batchCount = 0;
          }
      }

      // Update total count and report progress
      int64_t totalRows = totalRowsInserted.fetch_add(batch.rows.size()) + batch.rows.size();
      if (totalRows % report_interval < static_cast<int64_t>(batch.rows.size()) || totalRows % report_interval == 0) {
          std::cout << time_string() << "Loaded " << totalRows << " rows..." << std::endl;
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

LoadResult loadFromCSV(const Config& config, const std::string& dbPath, const std::string& preset) {
    // Remove existing database if present
    int ret = system(("rm -rf " + dbPath).c_str());
    if (ret != 0) {
        std::cerr << "Warning: Failed to remove existing database directory" << std::endl;
    }

    rocksdb::Options options = createRocksDBOptions(config, preset);
    rocksdb::DB* db;
    rocksdb::Status status = rocksdb::DB::Open(options, dbPath, &db);
    if (!status.ok()) {
        std::cerr << "Error opening RocksDB: " << status.ToString() << std::endl;
        exit(1);
    }

    std::cout << "\n" << time_string() << "=== Starting CSV Load (concurrency: " << config.concurrency
              << ", input-batch-size: " << config.inputBatchSize
              << ", load-batch-size: " << config.loadBatchSize << ") ===" << std::endl;

    // Open CSV file
    std::ifstream file(config.csvPath);
    if (!file.is_open()) {
        std::cerr << "Error opening CSV file: " << config.csvPath << std::endl;
        exit(1);
    }

    // Skip header
    std::string line;
    std::getline(file, line);

    // Start timing
    auto startTime = std::chrono::high_resolution_clock::now();

    // Create queues for workers (one per worker)
    std::vector<ThreadSafeQueue<RowBatch>> queues(config.concurrency);
    std::vector<std::thread> workers;
    std::atomic<int64_t> totalRowsInserted{0};

    // Start worker threads
    for (int i = 0; i < config.concurrency; i++) {
        workers.emplace_back(loadWorker, db, std::ref(queues[i]),
                           config.loadBatchSize, config.report_interval, std::ref(totalRowsInserted));
    }

    // Read CSV and distribute batches in round-robin fashion
    int batchID = 0;
    std::vector<std::vector<std::string>> currentBatch;
    currentBatch.reserve(config.inputBatchSize);

    while (std::getline(file, line)) {
        std::vector<std::string> record = splitCSV(line);
        currentBatch.push_back(record);

        if (currentBatch.size() >= static_cast<size_t>(config.inputBatchSize)) {
            int workerID = batchID % config.concurrency;
            queues[workerID].push(RowBatch{currentBatch, batchID});
            batchID++;
            currentBatch.clear();
            currentBatch.reserve(config.inputBatchSize);
        }
    }

    // Send remaining batch if any
    if (!currentBatch.empty()) {
        int workerID = batchID % config.concurrency;
        queues[workerID].push(RowBatch{currentBatch, batchID});
        batchID++;
    }

    file.close();

    // Close all queues and wait for workers to finish
    for (auto& queue : queues) {
        queue.close();
    }

    for (auto& worker : workers) {
        worker.join();
    }

    // End timing
    auto endTime = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

    int64_t rowCount = totalRowsInserted.load();
    double seconds = duration.count() / 1000.0;
    double rows_per_second = rowCount / seconds;

    std::cout << "\n" << time_string() << "=== CSV Loading Complete ===" << std::endl;
    std::cout << time_string() << "Total rows inserted: " << rowCount << std::endl;
    std::cout << time_string() << "Time taken: " << std::fixed << std::setprecision(2) << seconds << "s" << std::endl;
    std::cout << time_string() << "Rows per second: " << std::fixed << std::setprecision(2)
              << rows_per_second << std::endl;

    return LoadResult{db, rows_per_second};
}

