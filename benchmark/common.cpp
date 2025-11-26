
#include "common.h"
#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <sstream>
#include <iostream>
#include <iomanip>
#include <ctime>
#include <cstring>

std::string time_to_string(std::time_t time) {
  std::tm min_tm;
  if (gmtime_r(&time, &min_tm) == nullptr) {
    std::cerr << "Error calling local time\n";
    return "";
  }
  std::ostringstream min_ss;
  min_ss << std::put_time(&min_tm, "%Y-%m-%dT%H:%M:%S");
  return min_ss.str();
}

std::string time_string() {
  // Create time string with microsecond precision
  auto now = std::chrono::system_clock::now();
  auto now_time_t = std::chrono::system_clock::to_time_t(now);
  auto now_us = std::chrono::duration_cast<std::chrono::microseconds>(now.time_since_epoch()) % 1000000;
  std::ostringstream oss;
  oss << "." << std::setw(6) << std::setfill('0') << now_us.count() << " ";
  return time_to_string(now_time_t) + oss.str();
}

std::string makeKey(const std::string& time, const std::string& station) {
    return time + "|" + station;
}

std::string makeValue(const std::vector<std::string>& sensorValues) {
    std::stringstream ss;
    for (size_t i = 0; i < sensorValues.size(); i++) {
        if (i > 0) ss << ",";
        ss << sensorValues[i];
    }
    return ss.str();
}

// Create binary value from array of doubles (avoids strtod on read)
std::string makeValueBinary(const double* sensor_values, int num_sensors) {
  std::string result;
  result.resize(num_sensors * sizeof(double));
  std::memcpy(&result[0], sensor_values, num_sensors * sizeof(double));
  return result;
}

// Parse binary value into array of doubles (no parsing needed, just memcpy)
void parseValueBinary(const char* data, size_t size, double* sensor_values, int num_sensors) {
  size_t expected_size = num_sensors * sizeof(double);
  if (size >= expected_size) {
    std::memcpy(sensor_values, data, expected_size);
  }
}

// Helper function to parse timestamp to seconds since epoch
int64_t parse_time_to_seconds(const std::string& time_str) {
  std::tm tm = {};
  std::istringstream ss(time_str);
  
  ss >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%S");
  auto result = timegm(&tm);

  return result;
}

TimeRange get_time_range_from_db(rocksdb::DB* db) {
  TimeRange range;

  // Create iterator
  rocksdb::ReadOptions read_options;
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(read_options));

  // Get first key (minimum time)
  it->SeekToFirst();
  if (!it->Valid()) {
    std::cerr << "Error: Database is empty" << std::endl;
    range.min_time_seconds = 0;
    range.max_time_seconds = 0;
    return range;
  }

  std::string first_key = it->key().ToString();

  // Extract time part (everything before '|')
  size_t pipe_pos = first_key.find('|');
  std::string min_time_str = first_key.substr(0, pipe_pos);
  range.min_time_seconds = parse_time_to_seconds(min_time_str);

  // Get last key (maximum time)
  it->SeekToLast();
  if (!it->Valid()) {
    std::cerr << "Error: Cannot seek to last key" << std::endl;
    range.max_time_seconds = range.min_time_seconds;
    return range;
  }

  std::string last_key = it->key().ToString();
  pipe_pos = last_key.find('|');
  std::string max_time_str = last_key.substr(0, pipe_pos);
  range.max_time_seconds = parse_time_to_seconds(max_time_str);

  return range;
}
