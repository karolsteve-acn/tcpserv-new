#pragma once
#include <cstdint>
#include <cstddef>
#include <map>
#include <linux/io_uring.h>
#include <sys/syscall.h>
#include <linux/time_types.h>
#include <sys/mman.h>
#include <netinet/in.h>
#include <unistd.h>

enum class OpType : uint32_t {
    ACCEPT  = 0,
    RECV    = 1,
    SEND    = 2,
    CLOSE   = 3,
    TIMEOUT = 4,
};

inline uint64_t encode_user_data(OpType op, int32_t fd) {
    return (uint64_t)static_cast<uint32_t>(op) << 32 | (uint32_t)fd;
}

inline OpType decode_op(uint64_t user_data) {
    return static_cast<OpType>(user_data >> 32);
}

inline int32_t decode_fd(uint64_t user_data) {
    return static_cast<int32_t>(user_data & 0xFFFFFFFF);
}

class IoUring {
public:
    void setup(uint32_t entries);
    ~IoUring();

    bool prep_multishot_accept(int fd, sockaddr_in* addr, socklen_t* addrlen, uint64_t user_data);
    bool prep_recv(int fd, void* buf, size_t len, uint64_t user_data);
    bool prep_send(int fd, const void* buf, size_t len, uint64_t user_data);
    bool prep_close(int fd, uint64_t user_data);
    bool prep_timeout(uint64_t nanoseconds, uint64_t user_data);

    int  submit();
    int  submit_and_wait(unsigned wait_nr, int timeout_ms);
    int  peek_completions(io_uring_cqe** cqes, unsigned max);
    void advance_cq(unsigned count);

    uint32_t sq_capacity() const;

private:
    int ring_fd_{-1};

    uint32_t* sq_head_{nullptr};
    uint32_t* sq_tail_{nullptr};
    uint32_t* sq_mask_{nullptr};
    uint32_t  sq_entries_{0};
    uint32_t* sq_array_{nullptr};
    io_uring_sqe* sqes_{nullptr};
    uint32_t sq_pending_{0};
    void* sq_mmap_{MAP_FAILED};
    size_t sq_mmap_size_{0};

    uint32_t* cq_head_{nullptr};
    uint32_t* cq_tail_{nullptr};
    uint32_t* cq_mask_{nullptr};
    io_uring_cqe* cqes_{nullptr};
    void* cq_mmap_{MAP_FAILED};
    size_t cq_mmap_size_{0};

    void* sqes_mmap_{MAP_FAILED};
    size_t sqes_mmap_size_{0};

    std::map<uint64_t, __kernel_timespec*> timeout_storage_;

    io_uring_sqe* get_sqe();
};
