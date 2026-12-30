#include "data/file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <utility>

namespace ostore::data {
namespace {

std::unexpected<Error> io_error(const std::string& action) {
    return std::unexpected(Error{ErrorCode::io, action + ": " + std::strerror(errno)});
}

// Owns a file descriptor and closes it when destroyed.
class Descriptor {
public:
    explicit Descriptor(int fd) : fd_(fd) {}
    Descriptor(Descriptor&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Descriptor& operator=(Descriptor&&) = delete;
    ~Descriptor() {
        if (fd_ >= 0) ::close(fd_);
    }
    int get() const { return fd_; }

private:
    int fd_;
};

class LinuxFile : public File {
public:
    explicit LinuxFile(Descriptor fd) : fd_(std::move(fd)) {}

    Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
        // pwrite() may accept only part of the bytes, so continue until all are taken.
        while (!bytes.empty()) {
            const ssize_t n =
                ::pwrite(fd_.get(), bytes.data(), bytes.size(), static_cast<off_t>(offset));
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return io_error("write");
            if (n == 0) return std::unexpected(Error{ErrorCode::io, "write took no bytes"});
            bytes = bytes.subspan(static_cast<std::size_t>(n));
            offset += static_cast<std::uint64_t>(n);
        }
        return {};
    }

    Result<std::vector<std::byte>> read(std::uint64_t offset, std::size_t size) override {
        std::vector<std::byte> bytes(size);
        std::size_t done = 0;
        while (done < size) {
            const ssize_t n = ::pread(fd_.get(), bytes.data() + done, size - done,
                                      static_cast<off_t>(offset + done));
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return io_error("read");
            if (n == 0) return std::unexpected(Error{ErrorCode::corrupt, "file ends too early"});
            done += static_cast<std::size_t>(n);
        }
        return bytes;
    }

    Result<std::uint64_t> size() override {
        struct stat status;
        if (::fstat(fd_.get(), &status) != 0) return io_error("fstat");
        return static_cast<std::uint64_t>(status.st_size);
    }

    Result<void> flush() override {
        // Never retry: after a failure, a second fsync can succeed without saving the data.
        if (::fsync(fd_.get()) != 0) return io_error("fsync");
        return {};
    }

private:
    Descriptor fd_;
};

}  // namespace

Result<std::unique_ptr<File>> create_file(const std::string& directory, const std::string& name) {
    Descriptor parent(::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (parent.get() < 0) return io_error("open directory " + directory);
    // Not O_APPEND: on Linux, pwrite() would then ignore the offset and write at the end.
    Descriptor fd(::openat(parent.get(), name.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644));
    if (fd.get() < 0) return io_error("create " + name);
    // Without this, a power failure could remove the name, and every object in the file with it.
    if (::fsync(parent.get()) != 0) return io_error("fsync directory " + directory);
    return std::make_unique<LinuxFile>(std::move(fd));
}

Result<std::unique_ptr<File>> open_file(const std::string& directory, const std::string& name) {
    Descriptor fd(::open((directory + "/" + name).c_str(), O_RDONLY | O_CLOEXEC));
    if (fd.get() < 0) return io_error("open " + name);
    return std::make_unique<LinuxFile>(std::move(fd));
}

Result<void> remove_file(const std::string& directory, const std::string& name) {
    if (::unlink((directory + "/" + name).c_str()) != 0 && errno != ENOENT) {
        return io_error("delete " + name);
    }
    return {};
}

Result<double> used_share(const std::string& directory) {
    struct statvfs disk {};
    if (::statvfs(directory.c_str(), &disk) != 0) return io_error("statvfs " + directory);
    return 1 - static_cast<double>(disk.f_bavail) / static_cast<double>(disk.f_blocks);
}

Result<void> create_directory(const std::string& parent, const std::string& name) {
    Descriptor fd(::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (fd.get() < 0) return io_error("open directory " + parent);
    if (::mkdirat(fd.get(), name.c_str(), 0755) != 0 && errno != EEXIST) {
        return io_error("create directory " + name);
    }
    // Also if it was there: an earlier start may have stopped before this.
    if (::fsync(fd.get()) != 0) return io_error("fsync directory " + parent);
    return {};
}

}  // namespace ostore::data
