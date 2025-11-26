#pragma once

#include <rocksdb/db.h>
#include "config.h"
#include "common.h"

double run_read_point_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range);
double run_read_interval_benchmark(rocksdb::DB* db, const Config& config, const TimeRange& time_range);
