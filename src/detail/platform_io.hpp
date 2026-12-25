// Cross-Cluster State Fabric - durable file primitives.
// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.
//
// The durable control plane depends on three primitives: a flush that reaches
// stable storage, an append that is ordered, and a replacement that is atomic
// on Windows without relying on POSIX rename semantics.

#ifndef CCSF_DETAIL_PLATFORM_IO_HPP
#define CCSF_DETAIL_PLATFORM_IO_HPP

#include <cstdint>
#include <string>
#include <vector>

#include "ccsf/bytes.hpp"
#include "ccsf/result.hpp"

namespace ccsf::detail {

std::string join_path(const std::string& directory, const std::string& name);

Result<bool> file_exists(const std::string& path);
Result<std::uint64_t> file_size(const std::string& path);
Result<std::vector<std::byte>> read_file(const std::string& path);

/// Creates the directory (and parents) if it does not exist.
Status ensure_directory(const std::string& path);

/// The largest control plane file that is ever read back, and therefore the
/// largest one that may be written.
inline constexpr std::uint64_t kMaxControlPlaneFileBytes = 1ULL << 32U;

/// Exclusive ownership of one file for as long as the object lives. The
/// operating system releases it when the process ends, however it ends.
class FileLock {
 public:
  FileLock() = default;
  ~FileLock();
  FileLock(const FileLock&) = delete;
  FileLock& operator=(const FileLock&) = delete;

  /// Fails with SPLIT_BRAIN_RISK while another holder exists.
  Status acquire(const std::string& path);

 private:
  std::intptr_t handle_{-1};
};

/// Writes the whole file, flushes it to stable storage and closes it.
Status write_file_durable(const std::string& path, ByteSpan data);

/// Appends bytes to an existing file, flushing them to stable storage before
/// returning. After a failure any part of them may have been written.
Status append_file_durable(const std::string& path, ByteSpan data);

/// Cuts a file to "size" bytes and flushes it.
Status truncate_file_durable(const std::string& path, std::uint64_t size);

/// Atomically replaces "target" with the contents of "source". On Windows this
/// uses MoveFileExW with MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH.
Status atomic_replace(const std::string& source, const std::string& target);

Status remove_file(const std::string& path);

}  // namespace ccsf::detail

#endif  // CCSF_DETAIL_PLATFORM_IO_HPP
