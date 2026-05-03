#include "io_uring.h"

#include <stdexcept>
#include <cstring>
#include <cerrno>
#include <cassert>
#include <sys/mman.h>
#include <fcntl.h>
#include <linux/io_uring.h>
#include <sys/syscall.h>
#include <linux/time_types.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

static int io_uring_setup(unsigned entries, struct io_uring_params* p) {
    return (int)syscall(__NR_io_uring_setup, entries, p);
}

static int io_uring_enter(int fd, unsigned to_submit, unsigned min_complete,
                          unsigned flags, void* sig) {
    return (int)syscall(__NR_io_uring_enter, fd, to_submit, min_complete,
                        flags, sig, 0);
}

void IoUring::setup(uint32_t entries) {
    io_uring_params params{};
    params.flags = 0;

    ring_fd_ = io_uring_setup(entries, &params);
    if (ring_fd_ < 0) {
        throw std::runtime_error(std::string("io_uring_setup failed: ") +
                                 strerror(errno));
    }

    sq_mmap_size_ = params.sq_off.array +
                    params.sq_entries * sizeof(uint32_t);
    sq_mmap_ = mmap(nullptr, sq_mmap_size_,
                    PROT_READ | PROT_WRITE,
                    MAP_SHARED | MAP_POPULATE,
                    ring_fd_, IORING_OFF_SQ_RING);
    if (sq_mmap_ == MAP_FAILED) {
        close(ring_fd_); ring_fd_ = -1;
        throw std::runtime_error(std::string("mmap SQ ring failed: ") +
                                 strerror(errno));
    }

    auto* sq_base = static_cast<uint8_t*>(sq_mmap_);
    sq_head_    = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.head);
    sq_tail_    = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.tail);
    sq_mask_    = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.ring_mask);
    sq_array_   = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.array);
    sq_entries_ = params.sq_entries;

    sqes_mmap_size_ = params.sq_entries * sizeof(io_uring_sqe);
    sqes_mmap_ = mmap(nullptr, sqes_mmap_size_,
                      PROT_READ | PROT_WRITE,
                      MAP_SHARED | MAP_POPULATE,
                      ring_fd_, IORING_OFF_SQES);
    if (sqes_mmap_ == MAP_FAILED) {
        munmap(sq_mmap_, sq_mmap_size_); sq_mmap_ = MAP_FAILED;
        close(ring_fd_); ring_fd_ = -1;
        throw std::runtime_error(std::string("mmap SQEs failed: ") +
                                 strerror(errno));
    }
    sqes_ = static_cast<io_uring_sqe*>(sqes_mmap_);

    cq_mmap_size_ = params.cq_off.cqes +
                    params.cq_entries * sizeof(io_uring_cqe);
    cq_mmap_ = mmap(nullptr, cq_mmap_size_,
                    PROT_READ | PROT_WRITE,
                    MAP_SHARED | MAP_POPULATE,
                    ring_fd_, IORING_OFF_CQ_RING);
    if (cq_mmap_ == MAP_FAILED) {
        munmap(sqes_mmap_, sqes_mmap_size_); sqes_mmap_ = MAP_FAILED;
        munmap(sq_mmap_, sq_mmap_size_);     sq_mmap_   = MAP_FAILED;
        close(ring_fd_); ring_fd_ = -1;
        throw std::runtime_error(std::string("mmap CQ ring failed: ") +
                                 strerror(errno));
    }

    auto* cq_base = static_cast<uint8_t*>(cq_mmap_);
    cq_head_  = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.head);
    cq_tail_  = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.tail);
    cq_mask_  = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.ring_mask);
    cqes_     = reinterpret_cast<io_uring_cqe*>(cq_base + params.cq_off.cqes);
}

IoUring::~IoUring() {
    for (auto& [ud, ts] : timeout_storage_) delete ts;
    timeout_storage_.clear();

    if (cq_mmap_   != MAP_FAILED) munmap(cq_mmap_,   cq_mmap_size_);
    if (sqes_mmap_ != MAP_FAILED) munmap(sqes_mmap_, sqes_mmap_size_);
    if (sq_mmap_   != MAP_FAILED) munmap(sq_mmap_,   sq_mmap_size_);
    if (ring_fd_   >= 0)          close(ring_fd_);
}

io_uring_sqe* IoUring::get_sqe() {
    uint32_t head = __atomic_load_n(sq_head_, __ATOMIC_ACQUIRE);
    uint32_t current_tail = *sq_tail_;
    if ((current_tail + sq_pending_ - head) >= sq_entries_) {
        return nullptr;
    }
    uint32_t idx = (current_tail + sq_pending_) & *sq_mask_;
    ++sq_pending_;
    return &sqes_[idx];
}

int IoUring::submit() {
    if (sq_pending_ == 0) return 0;

    uint32_t tail = *sq_tail_;
    for (uint32_t i = 0; i < sq_pending_; ++i) {
        sq_array_[(tail + i) & *sq_mask_] = (tail + i) & *sq_mask_;
    }
    __atomic_store_n(sq_tail_, tail + sq_pending_, __ATOMIC_RELEASE);

    int submitted = (int)sq_pending_;
    sq_pending_ = 0;

    int ret = io_uring_enter(ring_fd_, (unsigned)submitted, 0, 0, nullptr);
    if (ret < 0) return -errno;
    return ret;
}

int IoUring::submit_and_wait(unsigned wait_nr, int /*timeout_ms*/) {
    if (sq_pending_ > 0) {
        uint32_t tail = *sq_tail_;
        for (uint32_t i = 0; i < sq_pending_; ++i) {
            sq_array_[(tail + i) & *sq_mask_] = (tail + i) & *sq_mask_;
        }
        __atomic_store_n(sq_tail_, tail + sq_pending_, __ATOMIC_RELEASE);
        sq_pending_ = 0;
    }
    int ret = io_uring_enter(ring_fd_, 0, wait_nr, IORING_ENTER_GETEVENTS, nullptr);
    if (ret < 0) return -errno;
    return ret;
}

int IoUring::peek_completions(io_uring_cqe** cqes_out, unsigned max) {
    uint32_t head = __atomic_load_n(cq_head_, __ATOMIC_ACQUIRE);
    uint32_t tail = __atomic_load_n(cq_tail_, __ATOMIC_ACQUIRE);
    unsigned count = tail - head;
    if (count > max) count = max;
    for (unsigned i = 0; i < count; ++i) {
        cqes_out[i] = &cqes_[(head + i) & *cq_mask_];
    }
    return (int)count;
}

void IoUring::advance_cq(unsigned count) {
    __atomic_fetch_add(cq_head_, count, __ATOMIC_RELEASE);
}

uint32_t IoUring::sq_capacity() const {
    return sq_entries_;
}

bool IoUring::prep_multishot_accept(int fd, sockaddr_in* addr,
                                    socklen_t* addrlen, uint64_t user_data) {
    io_uring_sqe* sqe = get_sqe();
    if (!sqe) return false;
    memset(sqe, 0, sizeof(*sqe));
    sqe->opcode    = IORING_OP_ACCEPT;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)addr;
    sqe->addr2     = (uint64_t)addrlen;
    sqe->accept_flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
    sqe->ioprio    = IORING_ACCEPT_MULTISHOT;
    sqe->user_data = user_data;
    return true;
}

bool IoUring::prep_recv(int fd, void* buf, size_t len, uint64_t user_data) {
    io_uring_sqe* sqe = get_sqe();
    if (!sqe) return false;
    memset(sqe, 0, sizeof(*sqe));
    sqe->opcode    = IORING_OP_RECV;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)buf;
    sqe->len       = (uint32_t)len;
    sqe->user_data = user_data;
    return true;
}

bool IoUring::prep_send(int fd, const void* buf, size_t len,
                        uint64_t user_data) {
    io_uring_sqe* sqe = get_sqe();
    if (!sqe) return false;
    memset(sqe, 0, sizeof(*sqe));
    sqe->opcode    = IORING_OP_SEND;
    sqe->fd        = fd;
    sqe->addr      = (uint64_t)buf;
    sqe->len       = (uint32_t)len;
    sqe->user_data = user_data;
    return true;
}

bool IoUring::prep_close(int fd, uint64_t user_data) {
    io_uring_sqe* sqe = get_sqe();
    if (!sqe) return false;
    memset(sqe, 0, sizeof(*sqe));
    sqe->opcode    = IORING_OP_CLOSE;
    sqe->fd        = fd;
    sqe->user_data = user_data;
    return true;
}

bool IoUring::prep_timeout(uint64_t nanoseconds, uint64_t user_data) {
    io_uring_sqe* sqe = get_sqe();
    if (!sqe) return false;
    memset(sqe, 0, sizeof(*sqe));

    auto* ts = new __kernel_timespec{};
    ts->tv_sec  = (long long)(nanoseconds / 1'000'000'000ULL);
    ts->tv_nsec = (long long)(nanoseconds % 1'000'000'000ULL);

    auto it = timeout_storage_.find(user_data);
    if (it != timeout_storage_.end()) {
        delete it->second;
        it->second = ts;
    } else {
        timeout_storage_[user_data] = ts;
    }

    sqe->opcode    = IORING_OP_TIMEOUT;
    sqe->addr      = (uint64_t)ts;
    sqe->len       = 1;
    sqe->user_data = user_data;
    return true;
}
