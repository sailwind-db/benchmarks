
#include "config.h"
#include "common.h"
#include "rocksdb_load.h"
#include "rocksdb_insert.h"
#include "rocksdb_update.h"
#include "rocksdb_read.h"

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/table.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/cache.h>
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <cstring>
#include <sys/stat.h>
#include <iomanip>
#include <ctime>

#ifdef ENABLE_PROFILING
#include <gperftools/profiler.h>
#endif

int main(int argc, char* argv[]) {
  Config config;
  parseArgs(argc, argv, config);

  if (!config.doLoad && !config.doInsert && !config.doUpdate && !config.do_read_point && !config.do_read_interval && !config.do_read_point_initial && !config.do_read_interval_initial) {
    std::cout << time_string() << "Will run all benchmarks\n";
    config.doLoad = config.doInsert = config.doUpdate = config.do_read_point = config.do_read_interval = config.do_read_point_initial = config.do_read_interval_initial = true;
  }

  // Vector to collect benchmark results
  std::vector<BenchmarkResult> results;

  // Loop through each preset
  for (const std::string& preset : config.presets) {
    std::cout << "\n" << time_string() << "========================================" << std::endl;
    std::cout << time_string() << "Running benchmarks with preset: " << preset << std::endl;
    std::cout << time_string() << "========================================\n" << std::endl;

    // Add preset suffix to dbPath
    std::string dbPath = config.dbPath + "." + preset;

    rocksdb::DB* db = nullptr;

    if (config.doLoad) {
      LoadResult load_result = loadFromCSV(config, dbPath, preset);
      db = load_result.db;
      results.push_back({preset, "load", load_result.rows_per_second});
    } else {
      rocksdb::Options options = createRocksDBOptions(config, preset);
      rocksdb::Status status = rocksdb::DB::Open(options, dbPath, &db);
      if (!status.ok()) {
        std::cerr << "Error opening RocksDB: " << status.ToString() << std::endl;
        return 1;
      }
    }

    if (config.major_compaction) {
      std::cout << time_string() << "Performing major compaction before benchmarks..." << std::endl;
      rocksdb::CompactRangeOptions compact_options;
      compact_options.exclusive_manual_compaction = true;
      auto status = db->CompactRange(compact_options, nullptr, nullptr);
      if (!status.ok()) {
        std::cerr << "Error during major compaction: " << status.ToString() << std::endl;
        delete db;
        return 1;
      }
      std::cout << time_string() << "Major compaction completed." << std::endl;
    }

    // Get time range from database if running any benchmark
    TimeRange time_range;
    time_range = get_time_range_from_db(db);
    std::time_t min_time = static_cast<std::time_t>(time_range.min_time_seconds);
    std::time_t max_time = static_cast<std::time_t>(time_range.max_time_seconds);

    std::cout << time_string() << "min_time = " << min_time << ", max_time = " << max_time << std::endl;

    auto min_time_str = time_to_string(min_time);
    auto max_time_str = time_to_string(max_time);

    std::cout << time_string() << "Database time range: " << min_time_str << " to " << max_time_str << std::endl;

#ifdef ENABLE_PROFILING
    if (config.profile) {
      std::cout << time_string() << "Starting CPU profiler (output: rocksdb_benchmark.prof)" << std::endl;
      ProfilerStart("rocksdb_benchmark.prof");
    }
#endif

    if (config.do_read_point_initial) {
      double throughput = run_read_point_benchmark(db, config, time_range);
      results.push_back({preset, "read-point-initial", throughput});
    }

    if (config.do_read_interval_initial) {
      double throughput = run_read_interval_benchmark(db, config, time_range);
      results.push_back({preset, "read-interval-initial", throughput});
    }

    if (config.doUpdate) {
      double throughput = run_update_benchmark(db, config, time_range);
      results.push_back({preset, "update", throughput});
    }

    if (config.doInsert) {
      double throughput = runInsertBenchmark(db, config, time_range);
      results.push_back({preset, "insert", throughput});
    }

    if (config.do_read_point) {
      double throughput = run_read_point_benchmark(db, config, time_range);
      results.push_back({preset, "read-point", throughput});
    }

    if (config.do_read_interval) {
      double throughput = run_read_interval_benchmark(db, config, time_range);
      results.push_back({preset, "read-interval", throughput});
    }

#ifdef ENABLE_PROFILING
    if (config.profile) {
      ProfilerStop();
      std::cout << time_string() << "CPU profiler stopped. Run: pprof --text rocksdb_benchmark rocksdb_benchmark.prof" << std::endl;
    }
#endif

    delete db;
  }  // End preset loop

  // Write CSV report if requested
  if (!config.report_path.empty()) {
    // Check if file exists to determine if we need to write header
    bool file_exists = false;
    {
      std::ifstream check_file(config.report_path);
      file_exists = check_file.good();
    }

    // Open file in append mode
    std::ofstream report_file(config.report_path, std::ios::app);
    if (!report_file.is_open()) {
      std::cerr << "Error: Could not open report file: " << config.report_path << std::endl;
      return 1;
    }

    std::cout << "\n" << time_string() << "Appending results to: " << config.report_path << std::endl;

    // Write CSV header only if file is new
    if (!file_exists) {
      report_file << "run_name,preset,benchmark,rows_per_second\n";
    }

    // Write results
    for (const auto& result : results) {
      report_file << config.run_name << ","
                  << result.preset_name << ","
                  << result.benchmark_name << ","
                  << std::fixed << std::setprecision(2) << result.rows_per_second << "\n";
    }

    report_file.close();
    std::cout << time_string() << "Report appended successfully" << std::endl;
  }

  return 0;
}
