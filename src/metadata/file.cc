#include "metadata/file.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <sys/file.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace ostore {
namespace {

std::unexpected<Error> io_error(const std::string& action) {
    return std::unexpected(Error{ErrorCode::io, action + ": " + std::strerror(errno)});
}

// Owns a file descriptor and closes it exactly once.
class Descriptor {
public:
    explicit Descriptor(int fd) : fd_(fd) {}
    ~Descriptor() {
        if (fd_ >= 0) ::close(fd_);
    }
    Descriptor(const Descriptor&) = delete;
    Descriptor& operator=(const Descriptor&) = delete;
    Descriptor(Descriptor&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Descriptor& operator=(Descriptor&& other) noexcept {
        std::swap(fd_, other.fd_);
        return *this;
    }

    int get() const { return fd_; }

private:
    int fd_;
};

class LinuxFile : public File {
public:
    explicit LinuxFile(Descriptor fd) : fd_(std::move(fd)) {} //explicit forces us to pass Descriptor into constructor

    Result<std::vector<std::byte>> read_all() override { //reads a bytestream
        std::vector<std::byte> bytes;
        std::vector<std::byte> chunk(1 << 20);
        while (true) {
            ssize_t n = ::pread(fd_.get(), chunk.data(), chunk.size(),
                                static_cast<off_t>(bytes.size()));
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return io_error("read");
            if (n == 0) return bytes;
            bytes.insert(bytes.end(), chunk.begin(), chunk.begin() + n);
        }
    }

    Result<std::uint64_t> size() override {
        struct stat info;
        if (::fstat(fd_.get(), &info) != 0) return io_error("fstat");
        return static_cast<std::uint64_t>(info.st_size);
    }

    Result<std::vector<std::byte>> read(std::uint64_t offset, std::size_t size) override {
        std::vector<std::byte> bytes(size);
        std::size_t done = 0;
        while (done < size) {
            ssize_t n = ::pread(fd_.get(), bytes.data() + done, size - done,
                                static_cast<off_t>(offset + done));
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return io_error("read");
            if (n == 0) {
                return std::unexpected(Error{ErrorCode::corrupt, "file ends too early"});
            }
            done += static_cast<std::size_t>(n);
        }
        return bytes;
    }

    Result<void> append(std::span<const std::byte> bytes) override {
        // write() may accept only part of the bytes, so continue until all are taken.
        while (!bytes.empty()) {
            ssize_t n = ::write(fd_.get(), bytes.data(), bytes.size());
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) return io_error("write");
            bytes = bytes.subspan(static_cast<std::size_t>(n));
        }
        return {};
    }

    Result<void> flush() override { //try fsync
        // Never retry: after a failure, a second fsync can succeed without saving the data.
        if (::fsync(fd_.get()) != 0) return io_error("fsync");
        return {};
    }

    Result<void> truncate(std::uint64_t size) override {
        if (::ftruncate(fd_.get(), static_cast<off_t>(size)) != 0) return io_error("ftruncate");
        return {};
    }

private:
    Descriptor fd_;
};

class LinuxDirectory : public Directory {
public:
    LinuxDirectory(Descriptor fd, std::string path) : fd_(std::move(fd)), path_(std::move(path)) {}

    Result<std::vector<std::string>> list() override {
        std::vector<std::string> names;
        std::error_code error;
        std::filesystem::directory_iterator entry(path_, error);
        for (; !error && entry != std::filesystem::directory_iterator(); entry.increment(error)) {
            names.push_back(entry->path().filename().string());
        }
        if (error) {
            return std::unexpected(Error{ErrorCode::io, "list " + path_ + ": " + error.message()});
        }
        return names;
    }

    Result<std::unique_ptr<File>> open(const std::string& name) override {
        return open_with(name, 0);
    }

    Result<std::unique_ptr<File>> create(const std::string& name) override {
        auto file = open_with(name, O_CREAT | O_EXCL);
        if (!file) return file;
        if (auto done = flush(); !done) return std::unexpected(done.error());
        return file;
    }

    Result<void> replace(const std::string& from, const std::string& to) override {
        if (::renameat(fd_.get(), from.c_str(), fd_.get(), to.c_str()) != 0) {
            return io_error("rename " + from);
        }
        return flush();
    }

    Result<void> remove(const std::string& name) override {
        if (::unlinkat(fd_.get(), name.c_str(), 0) != 0) return io_error("remove " + name);
        return {};
    }

private:
    Result<std::unique_ptr<File>> open_with(const std::string& name, int flags) {
        Descriptor fd(::openat(fd_.get(), name.c_str(), O_RDWR | O_APPEND | O_CLOEXEC | flags, 0644));
        if (fd.get() < 0) return io_error("open " + name);
        return std::make_unique<LinuxFile>(std::move(fd));
    }

    // Makes changes to the names permanent.
    Result<void> flush() {
        if (::fsync(fd_.get()) != 0) return io_error("fsync directory " + path_);
        return {};
    }

    Descriptor fd_;
    std::string path_;
};

}  // namespace

Result<std::unique_ptr<Directory>> open_directory(const std::string& path) {
    Descriptor fd(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (fd.get() < 0) return io_error("open directory " + path);
    if (::flock(fd.get(), LOCK_EX | LOCK_NB) != 0) return io_error("lock " + path);
    return std::make_unique<LinuxDirectory>(std::move(fd), path);
}

Result<std::unique_ptr<File>> open_file(const std::string& path) {
    Descriptor fd(::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644));
    if (fd.get() < 0) return io_error("open " + path);
    // Two processes adding to one log would each miss the other's changes.
    if (::flock(fd.get(), LOCK_EX | LOCK_NB) != 0) return io_error("lock " + path);

    // The file's name lives in its directory, which needs its own flush. Do this even if the
    // file already existed: an earlier run may have crashed between creating and flushing.
    std::string parent = std::filesystem::path(path).parent_path().string();
    if (parent.empty()) parent = ".";
    Descriptor directory(::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (directory.get() < 0) return io_error("open directory " + parent);
    if (::fsync(directory.get()) != 0) return io_error("fsync directory " + parent);

    return std::make_unique<LinuxFile>(std::move(fd));
}

}  // namespace ostore
