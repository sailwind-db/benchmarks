
#include "rocksdb_read.h"
#include "common.h"

#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <iostream>
#include <thread>
#include <atomic>
#include <random>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>
#include <vector>
#include <algorithm>
#include <cstdlib>
#include <cstring>

// Station IDs
const std::vector<std::string> k_stations = {
  "st0", "st1", "st2", "st3", "st4", "st5", "st6", "st7", "st8", "st9"
};

void read_point_worker(rocksdb::DB* db, int read_count, int64_t min_time_seconds,
                       int64_t time_diff_seconds, std::atomic<int64_t>& total_reads_successful,
                       std::atomic<int64_t>& total_reads_failed, int worker_id, int report_interval) {
  // Create worker-specific random source
  std::mt19937_64 rng(std::chrono::system_clock::now().time_since_epoch().count() + worker_id);
  std::uniform_int_distribution<int64_t> time_dist(0, time_diff_seconds);
  std::uniform_int_distribution<size_t> station_dist(0, k_stations.size() - 1);

  for (int i = 0; i < read_count; i++) {
    // Select random station
    std::string station_id = k_stations[station_dist(rng)];

    // Generate random timestamp aligned to 10-second boundary
    int64_t random_seconds = time_dist(rng);
    random_seconds = (random_seconds / 10) * 10;  // Align to 10-second boundary
    int64_t timestamp_seconds = min_time_seconds + random_seconds;
    std::string time_str = time_to_string(timestamp_seconds);

    // Create key
    std::string key = makeKey(time_str, station_id);

    // Read from RocksDB
    rocksdb::PinnableSlice value;
    rocksdb::Status status = db->Get(rocksdb::ReadOptions(), db->DefaultColumnFamily(), key, &value);

    if (status.ok()) {
      total_reads_successful.fetch_add(1, std::memory_order_relaxed);
    } else if (status.IsNotFound()) {
      std::cerr << "Key missing: " << key << "\n";
      total_reads_failed.fetch_add(1, std::memory_order_relaxed);
    } else {
      std::cerr << "Error reading point (worker " << worker_id << "): "
                << status.ToString() << std::endl;
      total_reads_failed.fetch_add(1, std::memory_order_relaxed);
    }

    // Report progress
    if ((i + 1) % report_interval == 0) {
      std::cout << time_string() << "Completed " << (i + 1) << " reads (worker " << worker_id << ")..." << std::endl;
    }
  }
}

double run_read_point_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range) {
  std::cout << "\n" << time_string() << "=== Starting Point Read Benchmark (concurrency: " << config.concurrency
            << ", read-count: " << config.read_point_count << ") ===" << std::endl;

  // Use time range from database
  int64_t time_diff_seconds = time_range.max_time_seconds - time_range.min_time_seconds;

  // Start timing
  auto start_time = std::chrono::high_resolution_clock::now();

  std::atomic<int64_t> total_reads_successful{0};
  std::atomic<int64_t> total_reads_failed{0};

  // Distribute work among workers
  int reads_per_worker = config.read_point_count / config.concurrency;
  int remainder = config.read_point_count % config.concurrency;

  std::vector<std::thread> workers;
  for (int worker_id = 0; worker_id < config.concurrency; worker_id++) {
    int worker_read_count = reads_per_worker;
    if (worker_id < remainder) {
      worker_read_count++;
    }

    workers.emplace_back(read_point_worker, db, worker_read_count, time_range.min_time_seconds,
                         time_diff_seconds, std::ref(total_reads_successful),
                         std::ref(total_reads_failed), worker_id, config.report_interval);
  }

  // Wait for all workers to finish
  for (auto& worker : workers) {
    worker.join();
  }

  // End timing
  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

  double seconds = duration.count() / 1000.0;
  double reads_per_second = config.read_point_count / seconds;

  std::cout << "\n" << time_string() << "=== Point Read Benchmark Complete ===" << std::endl;
  std::cout << time_string() << "Total reads attempted: " << config.read_point_count << std::endl;
  std::cout << time_string() << "Successful reads: " << total_reads_successful.load() << std::endl;
  std::cout << time_string() << "Failed reads: " << total_reads_failed.load() << std::endl;
  std::cout << time_string() << "Time taken: " << std::fixed << std::setprecision(2) << seconds << "s" << std::endl;
  std::cout << time_string() << "Reads per second: " << std::fixed << std::setprecision(2)
            << reads_per_second << std::endl;

  return reads_per_second;
}

void read_interval_worker(rocksdb::DB* db, int read_count, int64_t min_time_seconds,
                          int64_t time_diff_seconds, std::atomic<int64_t>& total_rows_read,
                          int worker_id, int report_interval) {
  // Create worker-specific random source
  std::mt19937_64 rng(std::chrono::system_clock::now().time_since_epoch().count() + worker_id);
  std::uniform_int_distribution<size_t> station_dist(0, k_stations.size() - 1);

  const int64_t interval_seconds = 1800;  // 30 minutes

  for (int i = 0; i < read_count; i++) {
    // Select random station
    std::string station_id = k_stations[station_dist(rng)];

    // Generate random time interval start (with 30 minutes margin from the end)
    int64_t max_start_seconds = time_diff_seconds - interval_seconds;
    if (max_start_seconds < 0) {
      max_start_seconds = time_diff_seconds / 2;
    }
    std::uniform_int_distribution<int64_t> start_dist(0, max_start_seconds);
    int64_t random_start_seconds = start_dist(rng);
    int64_t start_timestamp = min_time_seconds + random_start_seconds;
    int64_t end_timestamp = start_timestamp + interval_seconds;

    std::string start_time_str = time_to_string(start_timestamp);
    std::string end_time_str = time_to_string(end_timestamp);

    // Create key range
    std::string start_key = makeKey(start_time_str, station_id);
    std::string end_key = makeKey(end_time_str, station_id);

    // Iterate through the range and compute averages
    std::vector<double> sensor_sums(k_num_sensors, 0.0);
    int64_t row_count = 0;

    rocksdb::ReadOptions read_options;

    //read_options.readahead_size = 16 * 1024 * 1024;  // 4MB readahead for iterators
    //read_options.fill_cache = true;  // Populate block cache during iteration
    //read_options.async_io = true;  // Use async I/O if available
    //read_options.optimize_multiget_for_io = true;  // If using MultiGet

    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(read_options));

    for (it->Seek(start_key); it->Valid(); it->Next()) {
      // Compare keys without calling ToString()
      rocksdb::Slice key_slice = it->key();
      if (key_slice.compare(rocksdb::Slice(end_key)) > 0) {
        break;
      }

      // Check if station matches (key format: "time|station")
      const char* key_data = key_slice.data();
      size_t key_size = key_slice.size();

      // Find the '|' separator
      size_t pipe_pos = 0;
      while (pipe_pos < key_size && key_data[pipe_pos] != '|') {
        pipe_pos++;
      }

      // Compare station part (after '|') with station_id
      if (pipe_pos < key_size) {
        size_t station_len = key_size - pipe_pos - 1;
        if (station_len != station_id.size() ||
            memcmp(key_data + pipe_pos + 1, station_id.data(), station_len) != 0) {
          continue;  // Skip this row - wrong station
        }
      }

      // Get value as raw data without allocation
      rocksdb::Slice value_slice = it->value();
      const char* value_data = value_slice.data();

      // Parse binary sensor values (just memcpy - no strtod!)
      const double* sensor_values = reinterpret_cast<const double*>(value_data);

      // Add to sums
      for (int j = 0; j < k_num_sensors; j++) {
        sensor_sums[j] += sensor_values[j];
      }
      row_count++;
    }

    if (!it->status().ok()) {
      std::cerr << "Error reading interval (worker " << worker_id << "): "
                << it->status().ToString() << std::endl;
      continue;
    }

    total_rows_read.fetch_add(row_count, std::memory_order_relaxed);

    // Report progress
    if ((i + 1) % report_interval == 0) {
      std::cout << time_string()
                << "Completed " << (i + 1) << " interval reads (worker " << worker_id
                << ", last scanned " << row_count << " rows)..." << std::endl;
    }
  }
}

double run_read_interval_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range) {
  std::cout << "\n" << time_string() << "=== Starting Interval Read Benchmark (concurrency: " << config.concurrency
            << ", read-count: " << config.read_interval_count << ") ===" << std::endl;

  // Use time range from database
  int64_t time_diff_seconds = time_range.max_time_seconds - time_range.min_time_seconds;

  // Start timing
  auto start_time = std::chrono::high_resolution_clock::now();

  std::atomic<int64_t> total_rows_read{0};

  // Distribute work among workers
  int reads_per_worker = config.read_interval_count / config.concurrency;
  int remainder = config.read_interval_count % config.concurrency;

  std::vector<std::thread> workers;
  for (int worker_id = 0; worker_id < config.concurrency; worker_id++) {
    int worker_read_count = reads_per_worker;
    if (worker_id < remainder) {
      worker_read_count++;
    }

    workers.emplace_back(read_interval_worker, db, worker_read_count, time_range.min_time_seconds,
                         time_diff_seconds, std::ref(total_rows_read), worker_id, config.report_interval);
  }

  // Wait for all workers to finish
  for (auto& worker : workers) {
    worker.join();
  }

  // End timing
  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

  double seconds = duration.count() / 1000.0;
  double rows_per_second = total_rows_read.load() / seconds;

  std::cout << "\n" << time_string() << "=== Interval Read Benchmark Complete ===" << std::endl;
  std::cout << time_string() << "Total interval queries: " << config.read_interval_count << std::endl;
  std::cout << time_string() << "Total rows scanned: " << total_rows_read.load() << std::endl;
  std::cout << time_string() << "Time taken: " << std::fixed << std::setprecision(2) << seconds << "s" << std::endl;
  std::cout << time_string() << "Rows per second: " << std::fixed << std::setprecision(2)
            << rows_per_second << std::endl;

  return rows_per_second;
}
