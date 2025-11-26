
#include "config.h"
#include "common.h"
#include <iostream>
#include <sstream>
#include <rocksdb/table.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/cache.h>

// Split a comma-separated string into a vector of strings
std::vector<std::string> split_csv(const std::string& str) {
  std::vector<std::string> result;
  std::stringstream ss(str);
  std::string item;
  while (std::getline(ss, item, ',')) {
    // Trim whitespace
    size_t start = item.find_first_not_of(" \t");
    size_t end = item.find_last_not_of(" \t");
    if (start != std::string::npos && end != std::string::npos) {
      result.push_back(item.substr(start, end - start + 1));
    } else if (start != std::string::npos) {
      result.push_back(item.substr(start));
    }
  }
  return result;
}

void parseArgs(int argc, char* argv[], Config& config) {
  for (int i = 1; i < argc; i++) {
    std::string arg = argv[i];

    if (arg == "--load") {
      config.doLoad = true;
    } else if (arg == "--insert") {
      config.doInsert = true;
    } else if (arg == "--update") {
      config.doUpdate = true;
    } else if (arg == "--read-point") {
      config.do_read_point = true;
    } else if (arg == "--read-interval") {
      config.do_read_interval = true;
    } else if (arg == "--read-point-initial") {
      config.do_read_point_initial = true;
    } else if (arg == "--read-interval-initial") {
      config.do_read_interval_initial = true;
    } else if (arg == "--preset" && i + 1 < argc) {
      config.presets = split_csv(argv[++i]);
    } else if (arg == "--name" && i + 1 < argc) {
      config.run_name = argv[++i];
    } else if (arg == "--report" && i + 1 < argc) {
      config.report_path = argv[++i];
    } else if (arg == "--csv" && i + 1 < argc) {
      config.csvPath = argv[++i];
    } else if (arg == "--db" && i + 1 < argc) {
      config.dbPath = argv[++i];
    } else if (arg == "--load-batch-size" && i + 1 < argc) {
      config.loadBatchSize = std::stoi(argv[++i]);
    } else if (arg == "--insert-batch-size" && i + 1 < argc) {
      config.insertBatchSize = std::stoi(argv[++i]);
    } else if (arg == "--update-batch-size" && i + 1 < argc) {
      config.update_batch_size = std::stoi(argv[++i]);
    } else if (arg == "--input-batch-size" && i + 1 < argc) {
      config.inputBatchSize = std::stoi(argv[++i]);
    } else if (arg == "--concurrency" && i + 1 < argc) {
      config.concurrency = std::stoi(argv[++i]);
    } else if (arg == "--insert-count" && i + 1 < argc) {
      config.insertCount = std::stoi(argv[++i]);
    } else if (arg == "--update-count" && i + 1 < argc) {
      config.update_count = std::stoi(argv[++i]);
    } else if (arg == "--read-point-count" && i + 1 < argc) {
      config.read_point_count = std::stoi(argv[++i]);
    } else if (arg == "--read-interval-count" && i + 1 < argc) {
      config.read_interval_count = std::stoi(argv[++i]);
    } else if (arg == "--report-interval" && i + 1 < argc) {
      config.report_interval = std::stoi(argv[++i]);
    } else if (arg == "--major-compaction") {
      config.major_compaction = true;
    } else if (arg == "--profile") {
      config.profile = true;
    } else if (arg == "--help" || arg == "-h") {
      std::cout << "Usage: " << argv[0] << " [options]\n"
                << "Options:\n"
                << "  --load                    Load data from CSV file\n"
                << "  --insert                  Run INSERT benchmark\n"
                << "  --update                  Run UPDATE benchmark\n"
                << "  --read-point              Run point read benchmark\n"
                << "  --read-interval           Run interval read benchmark\n"
                << "  --preset PRESETS          Comma-separated list of RocksDB presets to test\n"
                << "                            Available: default, read-optimized, leveled, universal, iterator\n"
                << "                            (default: default)\n"
                << "  --name NAME               Name for this benchmark run (used in CSV report)\n"
                << "  --report PATH             Output CSV report file path\n"
                << "  --major-compaction        Perform major compaction before benchmarks\n"
                << "  --profile                 Enable CPU profiling with pprof\n"
                << "  --csv PATH                Path to CSV file (default: /media/data/repo/TSM-Bench/datasets/d1.csv)\n"
                << "  --db PATH                 Path to RocksDB directory (default: ./rocksdb_data)\n"
                << "  --load-batch-size N       Batch size for loading (default: 10000)\n"
                << "  --insert-batch-size N     Batch size for insert benchmark (default: 10)\n"
                << "  --update-batch-size N     Batch size for update benchmark (default: 10)\n"
                << "  --input-batch-size N      Input batch size for concurrent loading (default: 1000)\n"
                << "  --concurrency N           Number of worker threads (default: 4)\n"
                << "  --insert-count N          Number of rows to insert in benchmark (default: 1000000)\n"
                << "  --update-count N          Number of update operations (default: 100000)\n"
                << "  --read-count N            Number of read operations (default: 1000000)\n"
                << "  --report-interval N       Report progress every N operations (default: 10000)\n";
      exit(0);
    } else {
      std::cerr << "Unknown flag " << arg << "\n";
      exit(1);
    }
  }
}

void set_options_read_optimized_default(rocksdb::Options& options) {
  std::cout << time_string() << "Creating database with read-optimized RocksDB configuration" << std::endl;

  // Configure block-based table with bloom filter
  rocksdb::BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
  table_options.block_cache = rocksdb::NewLRUCache(512 * 1024 * 1024);  // 512 MB cache
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;

  options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

  // Optimize for reads
  options.optimize_filters_for_hits = true;
  options.level_compaction_dynamic_level_bytes = true;

  // Increase read-ahead
  options.compaction_readahead_size = 2 * 1024 * 1024;  // 2 MB
}

void set_options_read_optimized_leveled(rocksdb::Options& options) {
    std::cout << time_string() << "Creating database with read-optimized RocksDB configuration (Option 1: Leveled + Large Blocks)" << std::endl;

  // Block-based table options optimized for sequential scans
  rocksdb::BlockBasedTableOptions table_options;
  table_options.block_size = 64 * 1024;  // 64KB blocks (larger for sequential reads)
  table_options.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
  table_options.block_cache = rocksdb::NewLRUCache(2048LL * 1024 * 1024);  // 2GB cache
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;
  table_options.pin_top_level_index_and_filter = true;  // Pin top-level index
  table_options.block_align = true;  // Align blocks for better sequential reads
  table_options.enable_index_compression = false;  // Faster index access

  // Consider using compressed block cache for more effective cache usage
  //table_options.block_cache_compressed = rocksdb::NewLRUCache(512 * 1024 * 1024);

  options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

  // Leveled compaction (best for read-heavy uniform workloads)
  options.compaction_style = rocksdb::kCompactionStyleLevel;
  options.level_compaction_dynamic_level_bytes = true;
  options.max_bytes_for_level_base = 512 * 1024 * 1024;  // 512MB
  options.target_file_size_base = 128 * 1024 * 1024;  // 128MB files

  // Aggressive compaction triggers to maintain read performance
  options.level0_file_num_compaction_trigger = 2;  // Start compaction early
  options.level0_slowdown_writes_trigger = 8;
  options.level0_stop_writes_trigger = 12;

  // Aggressive read-ahead for sequential scans
  options.compaction_readahead_size = 4 * 1024 * 1024;  // 4MB
  options.advise_random_on_open = false;  // We're doing sequential scans

  // Iterator optimizations
  options.optimize_filters_for_hits = true;
  options.skip_stats_update_on_db_open = true;  // Faster opens

  // More parallelism for compactions
  options.max_background_compactions = 6;  // Increased from 4
  options.max_background_flushes = 2;
  options.max_subcompactions = 4;  // Parallelize compactions

  // Memtable optimizations
  options.memtable_prefix_bloom_size_ratio = 0.1;  // Bloom filter for memtable
  options.max_write_buffer_number = 4;  // More memtables for read parallelism
  options.write_buffer_size = 128 * 1024 * 1024;  // 128MB write buffer
}

void set_options_read_optimized_universal(rocksdb::Options& options) {
  std::cout << time_string() << "Creating database with read-optimized RocksDB configuration (Option 2: Universal Compaction)" << std::endl;

  // Block-based table options
  rocksdb::BlockBasedTableOptions table_options;
  table_options.block_size = 32 * 1024;  // 32KB blocks (balance between random and sequential)
  table_options.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
  table_options.block_cache = rocksdb::NewLRUCache(1536 * 1024 * 1024);  // 1.5GB cache
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;

  // Prefetch optimizations
  //table_options.prepopulate_block_cache = rocksdb::BlockBasedTableOptions::PrepopulateBlockCache::kFlushOnly;

  // Two-level index for better scan performance
  table_options.index_type = rocksdb::BlockBasedTableOptions::kTwoLevelIndexSearch;
  table_options.partition_filters = true;
  table_options.metadata_block_size = 4096;

  options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

  // Universal compaction (fewer levels, better for reads)
  options.compaction_style = rocksdb::kCompactionStyleUniversal;
  options.compaction_options_universal.size_ratio = 1;
  options.compaction_options_universal.min_merge_width = 2;
  options.compaction_options_universal.max_merge_width = UINT_MAX;
  options.compaction_options_universal.compression_size_percent = -1;

  // Aggressive compaction triggers for universal compaction
  options.level0_file_num_compaction_trigger = 2;
  options.level0_slowdown_writes_trigger = 8;
  options.level0_stop_writes_trigger = 12;

  // Increase compaction parallelism
  options.max_background_compactions = 6;
  options.max_background_flushes = 2;
  options.max_subcompactions = 4;

  // Read optimizations
  options.optimize_filters_for_hits = true;
  options.compaction_readahead_size = 8 * 1024 * 1024;  // 8MB read-ahead

  // Allow more open files for better read performance
  options.max_open_files = 5000;

  // Larger write buffers
  options.write_buffer_size = 128 * 1024 * 1024;
  options.max_write_buffer_number = 4;

  // Compression settings (consider disabling for pure read performance)
  //options.compression = rocksdb::kLZ4Compression;  // Fast compression
  //options.bottommost_compression = rocksdb::kLZ4Compression;
}

void set_options_read_optimized_iterator(rocksdb::Options& options) {
    std::cout << time_string() << "Creating database with read-optimized RocksDB configuration (Option 3: Iterator Optimized)" << std::endl;
  // Block-based table options
  rocksdb::BlockBasedTableOptions table_options;
  table_options.block_size = 128 * 1024;  // 128KB blocks for large sequential reads
  table_options.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
  table_options.block_cache = rocksdb::NewLRUCache(2048LL * 1024 * 1024);  // 2GB cache

  // Optimize for iterator scans
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = true;
  table_options.pin_top_level_index_and_filter = true;

  // Use hash index for faster seeks (if key space allows)
  // table_options.index_type = rocksdb::BlockBasedTableOptions::kHashSearch;
  // table_options.hash_index_allow_collision = false;

  // Or use binary search with restart interval optimization
  table_options.index_type = rocksdb::BlockBasedTableOptions::kBinarySearch;
  table_options.block_restart_interval = 32;  // Larger restart interval for sequential reads

  options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

  // Leveled compaction with optimizations
  options.compaction_style = rocksdb::kCompactionStyleLevel;
  options.num_levels = 4;  // Fewer levels for faster reads
  options.level_compaction_dynamic_level_bytes = true;

  // File size optimizations
  options.target_file_size_base = 256 * 1024 * 1024;  // Larger files
  options.max_bytes_for_level_base = 1024 * 1024 * 1024;  // 1GB

  // Iterator read-ahead
  options.compaction_readahead_size = 16 * 1024 * 1024;  // 16MB

  // Disable features that slow down reads
  options.paranoid_checks = false;
  //options.track_and_verify_wals_in_manifest = false;

  // Memory optimizations
  options.write_buffer_size = 128 * 1024 * 1024;  // Larger memtable
  options.max_write_buffer_number = 6;
  options.min_write_buffer_number_to_merge = 2;
}

/*
void set_options_read_optimized_ribbon_filter(rocksdb::Options& options) {
    std::cout << time_string() << "Creating database with read-optimized RocksDB configuration (Option 4: Ribbon Filter)" << std::endl;

    rocksdb::BlockBasedTableOptions table_options;
    table_options.block_size = 64 * 1024;

    // Use Ribbon filter (more memory efficient than Bloom)
    table_options.filter_policy.reset(rocksdb::NewRibbonFilterPolicy(10));

    // Large cache with temperature-aware eviction
    rocksdb::LRUCacheOptions cache_opts;
    cache_opts.capacity = 2048 * 1024 * 1024;
    cache_opts.num_shard_bits = 6;
    cache_opts.high_pri_pool_ratio = 0.5;  // Reserve 50% for high-priority blocks
    table_options.block_cache = rocksdb::NewLRUCache(cache_opts);

    table_options.cache_index_and_filter_blocks = true;
    table_options.cache_index_and_filter_blocks_with_high_priority = true;
    table_options.pin_l0_filter_and_index_blocks_in_cache = true;

    options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

    // Use leveled compaction with TTL optimization if applicable
    options.compaction_style = rocksdb::kCompactionStyleLevel;
    options.ttl = 0;  // Set if data has TTL

    // Adaptive rate limiting
    options.rate_limiter = rocksdb::NewGenericRateLimiter(
      100 * 1024 * 1024,  // 100MB/s
      100 * 1000,  // refill_period_us
      10,  // fairness
      rocksdb::RateLimiter::Mode::kReadsOnly  // Only limit reads
    );
} */

rocksdb::Options createRocksDBOptions(const Config& config, const std::string& preset) {
  rocksdb::Options options;
  options.create_if_missing = true;
  options.max_background_jobs = config.concurrency;

  // Disable compression
  options.compression = rocksdb::kNoCompression;

  // Apply preset-specific settings
  if (preset == "read-optimized") {
    set_options_read_optimized_default(options);
  } else if (preset == "leveled") {
    set_options_read_optimized_leveled(options);
  } else if (preset == "universal") {
    set_options_read_optimized_universal(options);
  } else if (preset == "iterator") {
    set_options_read_optimized_iterator(options);
  } else if (preset == "default") {
    std::cout << time_string() << "Creating database with default RocksDB configuration (with compaction tuning)" << std::endl;

    // Aggressive compaction settings to keep up with writes
    // Level 0 compaction triggers - start compacting earlier
    options.level0_file_num_compaction_trigger = 2;  // Start compaction with just 2 files (default: 4)
    options.level0_slowdown_writes_trigger = 8;      // Slowdown writes at 8 files (default: 20)
    options.level0_stop_writes_trigger = 12;         // Stop writes at 12 files (default: 36)

    // Increase compaction parallelism
    options.max_background_compactions = std::max(config.concurrency, 4);  // At least 4 compaction threads
    options.max_background_flushes = 2;              // Dedicated flush threads

    // Allow more subcompactions for faster compaction
    options.max_subcompactions = config.concurrency; // Parallelize single compaction across threads

    // Larger write buffer to batch writes before flushing
    options.write_buffer_size = 128 * 1024 * 1024;   // 128MB (default: 64MB)
    options.max_write_buffer_number = 4;             // Allow 4 memtables (default: 2)
    options.min_write_buffer_number_to_merge = 2;    // Merge 2 memtables before flush

    // Compaction readahead for sequential I/O
    options.compaction_readahead_size = 4 * 1024 * 1024;  // 4MB readahead

    // Increase file sizes to reduce number of files
    options.target_file_size_base = 128 * 1024 * 1024;    // 128MB per file (default: 64MB)
    options.max_bytes_for_level_base = 512 * 1024 * 1024; // 512MB for level 1 (default: 256MB)

    // Enable dynamic level bytes for better space amplification
    options.level_compaction_dynamic_level_bytes = true;
  } else {
    std::cerr << "Unknown preset: " << preset << ". Using default configuration." << std::endl;
  }

  return options;
}
