#include <gtest/gtest.h>
#include "io_uring.h"
#include <stdexcept>

TEST(IoUring, SetupDoesNotThrow) {
    IoUring ring;
    ASSERT_NO_THROW(ring.setup(256));
}

TEST(IoUring, CapacityMatchesEntries) {
    IoUring ring;
    ring.setup(256);
    EXPECT_EQ(ring.sq_capacity(), 256u);
}

TEST(IoUring, SetupLargeRing) {
    IoUring ring;
    ASSERT_NO_THROW(ring.setup(4096));
    EXPECT_EQ(ring.sq_capacity(), 4096u);
}

TEST(IoUring, PeekEmptyRing) {
    IoUring ring;
    ring.setup(256);
    io_uring_cqe* cqes[16]{};
    int n = ring.peek_completions(cqes, 16);
    EXPECT_EQ(n, 0);
}

TEST(IoUring, SubmitEmptyReturnsZero) {
    IoUring ring;
    ring.setup(256);
    int ret = ring.submit();
    EXPECT_EQ(ret, 0);
}

TEST(IoUring, DestructorClean) {
    {
        IoUring ring;
        ring.setup(256);
    }
    SUCCEED();
}

// user_data encoding round-trip tests
TEST(UserData, EncodeDecodeAccept) {
    uint64_t ud = encode_user_data(OpType::ACCEPT, 0);
    EXPECT_EQ(decode_op(ud), OpType::ACCEPT);
    EXPECT_EQ(decode_fd(ud), 0);
}

TEST(UserData, EncodeDecodeRecv) {
    uint64_t ud = encode_user_data(OpType::RECV, 1);
    EXPECT_EQ(decode_op(ud), OpType::RECV);
    EXPECT_EQ(decode_fd(ud), 1);
}

TEST(UserData, EncodeDecode65535) {
    uint64_t ud = encode_user_data(OpType::SEND, 65535);
    EXPECT_EQ(decode_op(ud), OpType::SEND);
    EXPECT_EQ(decode_fd(ud), 65535);
}

TEST(UserData, EncodeDecodeClose) {
    uint64_t ud = encode_user_data(OpType::CLOSE, 3);
    EXPECT_EQ(decode_op(ud), OpType::CLOSE);
    EXPECT_EQ(decode_fd(ud), 3);
}

TEST(UserData, EncodeDecodeTimeout) {
    uint64_t ud = encode_user_data(OpType::TIMEOUT, 0);
    EXPECT_EQ(decode_op(ud), OpType::TIMEOUT);
    EXPECT_EQ(decode_fd(ud), 0);
}

TEST(UserData, EncodeDecodeInt32Max) {
    const int32_t max_fd = INT32_MAX;
    uint64_t ud = encode_user_data(OpType::RECV, max_fd);
    EXPECT_EQ(decode_op(ud), OpType::RECV);
    EXPECT_EQ(decode_fd(ud), max_fd);
}

TEST(UserData, NoCrossContamination) {
    uint64_t ud = encode_user_data(OpType::SEND, 0xFFFF);
    EXPECT_EQ((ud >> 32), static_cast<uint32_t>(OpType::SEND));
    EXPECT_EQ((ud & 0xFFFFFFFF), 0xFFFFu);
}
