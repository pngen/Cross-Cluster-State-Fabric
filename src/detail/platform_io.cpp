// Cross-Cluster State Fabric - durable file primitives.
// Copyright 2026 Summon Software Labs.
// Licensed under the Apache License, Version 2.0.

#include "detail/platform_io.hpp"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <string>
#include <system_error>
#include <vector>

#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#endif

namespace ccsf::detail {
namespace {

Error io_error(const std::string& message, const std::string& path) {
  return Error(ErrorCode::PERSISTENCE_IO, message, path);
}

#if defined(_WIN32)

std::wstring to_wide(const std::string& text) {
  if (text.empty()) {
    return std::wstring();
  }
  const int required = ::MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.c_str(),
                                             static_cast<int>(text.size()), nullptr, 0);
  if (required <= 0) {
    return std::wstring();
  }
  std::wstring wide(static_cast<std::size_t>(required), L'\0');
  const int written = ::MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.c_str(),
                                            static_cast<int>(text.size()), wide.data(), required);
  if (written != required) {
    return std::wstring();
  }
  return wide;
}

/// Repeats an attempt for half a second while the file is held by another
/// program. A virus scanner or an indexer opens a file for a moment right after
/// it was written; a save must not fail over that.
template <class Attempt>
bool with_patience(Attempt&& attempt) {
  constexpr int kAttempts = 20;
  constexpr DWORD kDelayMilliseconds = 25;
  for (int index = 1; !attempt(); ++index) {
    const DWORD error = ::GetLastError();
    if ((error != ERROR_SHARING_VIOLATION && error != ERROR_ACCESS_DENIED) || index == kAttempts) {
      ::SetLastError(error);
      return false;
    }
    ::Sleep(kDelayMilliseconds);
  }
  return true;
}

HANDLE open_file(const std::wstring& path, DWORD access, DWORD sharing, DWORD disposition) {
  HANDLE handle = INVALID_HANDLE_VALUE;
  (void)with_patience([&]() {
    handle = ::CreateFileW(path.c_str(), access, sharing, nullptr, disposition,
                           FILE_ATTRIBUTE_NORMAL, nullptr);
    return handle != INVALID_HANDLE_VALUE;
  });
  return handle;
}

Status write_all(HANDLE handle, ByteSpan data, const std::string& path) {
  std::size_t offset = 0;
  while (offset < data.size()) {
    const std::size_t remaining = data.size() - offset;
    const DWORD chunk = remaining > 0x40000000ULL ? 0x40000000U
                                                  : static_cast<DWORD>(remaining);
    DWORD written = 0;
    if (::WriteFile(handle, data.data() + offset, chunk, &written, nullptr) == 0) {
      return io_error("WriteFile failed with error " + std::to_string(::GetLastError()), path);
    }
    if (written == 0) {
      return io_error("WriteFile reported no progress", path);
    }
    offset += static_cast<std::size_t>(written);
  }
  if (::FlushFileBuffers(handle) == 0) {
    return io_error("FlushFileBuffers failed with error " + std::to_string(::GetLastError()),
                    path);
  }
  return Status{};
}

#else

std::string errno_text(const char* what) {
  return std::string(what) + " failed: " + std::strerror(errno);
}

Status write_all(int fd, ByteSpan data, const std::string& path) {
  std::size_t offset = 0;
  while (offset < data.size()) {
    const ssize_t written = ::write(fd, data.data() + offset, data.size() - offset);
    if (written < 0) {
      if (errno == EINTR) {
        continue;
      }
      return io_error(errno_text("write"), path);
    }
    offset += static_cast<std::size_t>(written);
  }
  if (::fsync(fd) != 0) {
    return io_error(errno_text("fsync"), path);
  }
  return Status{};
}

#endif

/// Every primitive reads a path the same way: as UTF-8. A path that one of them
/// took for text in the system code page would name a different file, and state
/// that exists would be reported missing.
std::filesystem::path native_path(const std::string& path) {
#if defined(_WIN32)
  return std::filesystem::path(to_wide(path));
#else
  return std::filesystem::path(path);
#endif
}

#if !defined(_WIN32)
/// Makes a new or replaced directory entry durable.
Status sync_directory_of(const std::string& path) {
  const std::size_t separator = path.find_last_of('/');
  const std::string directory = separator == std::string::npos ? std::string(".")
                                : separator == 0U              ? std::string("/")
                                                               : path.substr(0, separator);
  const int fd = ::open(directory.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return io_error(errno_text("open"), directory);
  }
  const int synced = ::fsync(fd);
  const Status status = synced == 0 ? Status{} : Status{io_error(errno_text("fsync"), directory)};
  ::close(fd);
  return status;
}
#endif

}  // namespace

FileLock::~FileLock() {
  if (handle_ == -1) {
    return;
  }
#if defined(_WIN32)
  ::CloseHandle(reinterpret_cast<HANDLE>(handle_));
#else
  ::close(static_cast<int>(handle_));
#endif
}

Status FileLock::acquire(const std::string& path) {
#if defined(_WIN32)
  const std::wstring wide = to_wide(path);
  if (wide.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  HANDLE handle = open_file(wide, GENERIC_WRITE, 0, OPEN_ALWAYS);
  if (handle == INVALID_HANDLE_VALUE) {
    const DWORD error = ::GetLastError();
    if (error == ERROR_SHARING_VIOLATION) {
      return Error(ErrorCode::SPLIT_BRAIN_RISK,
                   "another runtime already owns this durable control plane", path);
    }
    return io_error("CreateFileW(OPEN_ALWAYS) failed with error " + std::to_string(error), path);
  }
  handle_ = reinterpret_cast<std::intptr_t>(handle);
#else
  const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (fd < 0) {
    return io_error(errno_text("open"), path);
  }
  if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
    const bool held = errno == EWOULDBLOCK;
    const Error error = held ? Error(ErrorCode::SPLIT_BRAIN_RISK,
                                     "another runtime already owns this durable control plane",
                                     path)
                             : io_error(errno_text("flock"), path);
    ::close(fd);
    return error;
  }
  handle_ = fd;
#endif
  return Status{};
}

std::string join_path(const std::string& directory, const std::string& name) {
  if (directory.empty()) {
    return name;
  }
  const char last = directory.back();
  if (last == '/' || last == '\\') {
    return directory + name;
  }
  return directory + "/" + name;
}

Result<bool> file_exists(const std::string& path) {
  if (path.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "empty path");
  }
  const std::filesystem::path native = native_path(path);
  if (native.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  std::error_code code;
  const bool exists = std::filesystem::exists(native, code);
  if (code) {
    return io_error("existence check failed: " + code.message(), path);
  }
  return exists;
}

Result<std::uint64_t> file_size(const std::string& path) {
  std::error_code code;
  const auto size = std::filesystem::file_size(native_path(path), code);
  if (code) {
    return io_error("file size query failed: " + code.message(), path);
  }
  return static_cast<std::uint64_t>(size);
}

Result<std::vector<std::byte>> read_file(const std::string& path) {
  std::error_code code;
  const std::uintmax_t size = std::filesystem::file_size(native_path(path), code);
  if (code) {
    return io_error("file size query failed: " + code.message(), path);
  }
  if (size > kMaxControlPlaneFileBytes) {
    return Error(ErrorCode::RESOURCE_EXHAUSTED,
                 "control plane file exceeds the bounded read limit", path);
  }
  std::vector<std::byte> data(static_cast<std::size_t>(size));
  std::size_t read_bytes = 0;
#if defined(_WIN32)
  const std::wstring wide = to_wide(path);
  if (wide.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  // Every kind of sharing is granted: an inspection of the control plane must
  // not make a write or a replacement by the runtime that owns it fail.
  HANDLE handle = open_file(wide, GENERIC_READ,
                            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, OPEN_EXISTING);
  if (handle == INVALID_HANDLE_VALUE) {
    return io_error("open for read failed with error " + std::to_string(::GetLastError()), path);
  }
  while (read_bytes < data.size()) {
    const std::size_t remaining = data.size() - read_bytes;
    const DWORD chunk = remaining > 0x40000000ULL ? 0x40000000U : static_cast<DWORD>(remaining);
    DWORD received = 0;
    if (::ReadFile(handle, data.data() + read_bytes, chunk, &received, nullptr) == 0 ||
        received == 0) {
      break;
    }
    read_bytes += static_cast<std::size_t>(received);
  }
  ::CloseHandle(handle);
#else
  std::FILE* file = std::fopen(path.c_str(), "rb");
  if (file == nullptr) {
    return io_error("open for read failed", path);
  }
  if (!data.empty()) {
    read_bytes = std::fread(data.data(), 1, data.size(), file);
  }
  std::fclose(file);
#endif
  if (read_bytes != data.size()) {
    return Error(ErrorCode::PERSISTENCE_TRUNCATED, "short read while loading file", path);
  }
  return data;
}

Status ensure_directory(const std::string& path) {
  const std::filesystem::path native = native_path(path);
  if (native.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  std::error_code code;
  const auto status = std::filesystem::status(native, code);
  if (!code && std::filesystem::exists(status)) {
    if (!std::filesystem::is_directory(status)) {
      return Error(ErrorCode::PERSISTENCE_IO, "path exists and is not a directory", path);
    }
    return Status{};
  }
  code.clear();
  std::filesystem::create_directories(native, code);
  if (code) {
    return io_error("directory creation failed: " + code.message(), path);
  }
#if defined(_WIN32)
  return Status{};
#else
  return sync_directory_of(path);
#endif
}

Status write_file_durable(const std::string& path, ByteSpan data) {
#if defined(_WIN32)
  const std::wstring wide = to_wide(path);
  if (wide.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  HANDLE handle = open_file(wide, GENERIC_WRITE, 0, CREATE_ALWAYS);
  if (handle == INVALID_HANDLE_VALUE) {
    return io_error("CreateFileW(CREATE_ALWAYS) failed with error " +
                        std::to_string(::GetLastError()),
                    path);
  }
  Status status = write_all(handle, data, path);
  ::CloseHandle(handle);
  return status;
#else
  const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return io_error(errno_text("open"), path);
  }
  Status status = write_all(fd, data, path);
  ::close(fd);
  return status;
#endif
}

Status append_file_durable(const std::string& path, ByteSpan data) {
#if defined(_WIN32)
  const std::wstring wide = to_wide(path);
  if (wide.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  HANDLE handle = open_file(wide, FILE_APPEND_DATA, FILE_SHARE_READ, OPEN_EXISTING);
  if (handle == INVALID_HANDLE_VALUE) {
    return io_error("CreateFileW(OPEN_EXISTING) failed with error " +
                        std::to_string(::GetLastError()),
                    path);
  }
  Status status = write_all(handle, data, path);
  ::CloseHandle(handle);
  return status;
#else
  const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC);
  if (fd < 0) {
    return io_error(errno_text("open"), path);
  }
  Status status = write_all(fd, data, path);
  ::close(fd);
  return status;
#endif
}

Status truncate_file_durable(const std::string& path, std::uint64_t size) {
#if defined(_WIN32)
  const std::wstring wide = to_wide(path);
  if (wide.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8: " + path);
  }
  HANDLE handle = open_file(wide, GENERIC_WRITE, FILE_SHARE_READ, OPEN_EXISTING);
  if (handle == INVALID_HANDLE_VALUE) {
    return io_error("CreateFileW(OPEN_EXISTING) failed with error " +
                        std::to_string(::GetLastError()),
                    path);
  }
  LARGE_INTEGER position{};
  position.QuadPart = static_cast<LONGLONG>(size);
  const bool cut = ::SetFilePointerEx(handle, position, nullptr, FILE_BEGIN) != 0 &&
                   ::SetEndOfFile(handle) != 0 && ::FlushFileBuffers(handle) != 0;
  const DWORD error = ::GetLastError();
  ::CloseHandle(handle);
  if (!cut) {
    return io_error("cutting the file failed with error " + std::to_string(error), path);
  }
  return Status{};
#else
  const int fd = ::open(path.c_str(), O_WRONLY | O_CLOEXEC);
  if (fd < 0) {
    return io_error(errno_text("open"), path);
  }
  const bool cut = ::ftruncate(fd, static_cast<off_t>(size)) == 0 && ::fsync(fd) == 0;
  const Status status = cut ? Status{} : Status{io_error(errno_text("cutting the file"), path)};
  ::close(fd);
  return status;
#endif
}

Status atomic_replace(const std::string& source, const std::string& target) {
#if defined(_WIN32)
  const std::wstring wide_source = to_wide(source);
  const std::wstring wide_target = to_wide(target);
  if (wide_source.empty() || wide_target.empty()) {
    return make_error(ErrorCode::INVALID_ARGUMENT, "path is not valid UTF-8");
  }
  const bool replaced = with_patience([&]() {
    return ::MoveFileExW(wide_source.c_str(), wide_target.c_str(),
                         MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
  });
  if (!replaced) {
    return io_error("MoveFileExW failed with error " + std::to_string(::GetLastError()),
                    target);
  }
  return Status{};
#else
  if (::rename(source.c_str(), target.c_str()) != 0) {
    return io_error(errno_text("rename"), target);
  }
  return sync_directory_of(target);
#endif
}

Status remove_file(const std::string& path) {
  std::error_code code;
  std::filesystem::remove(native_path(path), code);
  if (code) {
    return io_error("file removal failed: " + code.message(), path);
  }
  return Status{};
}

}  // namespace ccsf::detail
