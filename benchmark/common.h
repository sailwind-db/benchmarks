#pragma once

#include <condition_variable>
#include <mutex>
#include <queue>
#include <string>
#include <vector>
#include <ctime>

namespace rocksdb {
  class DB;
}

struct TimeRange {
  int64_t min_time_seconds;
  int64_t max_time_seconds;
};

std::string time_string();
std::string time_to_string(std::time_t time);

std::string makeKey(const std::string& time, const std::string& station);
std::string makeValue(const std::vector<std::string>& sensorValues);

// Binary double storage functions (avoids strtod)
std::string makeValueBinary(const double* sensor_values, int num_sensors);
void parseValueBinary(const char* data, size_t size, double* sensor_values, int num_sensors);

TimeRange get_time_range_from_db(rocksdb::DB* db);

struct RowBatch {
    std::vector<std::vector<std::string>> rows;
    int id;
};

// Thread-safe queue for worker communication
template<typename T>
class ThreadSafeQueue {
private:
    std::queue<T> queue_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool closed_ = false;

public:
    void push(T item) {
        std::lock_guard<std::mutex> lock(mutex_);
        queue_.push(std::move(item));
        cv_.notify_one();
    }

    bool pop(T& item) {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return !queue_.empty() || closed_; });

        if (closed_ && queue_.empty()) {
            return false;
        }

        item = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        cv_.notify_all();
    }
};
