#include <gtest/gtest.h>
#include "connection.h"
#include <cstdint>
#include <cstring>

TEST(Connection, InitialState) {
    Connection c;
    EXPECT_EQ(c.fd, -1);
    EXPECT_EQ(c.state, ConnState::CONNECTING);
    EXPECT_EQ(c.last_activity_ms, 0);
    EXPECT_EQ(c.write_offset, 0u);
    EXPECT_FALSE(c.shutdown_started);
    EXPECT_EQ(c.shutdown_time_ms, 0);
}

TEST(Connection, NoPendingWriteInitially) {
    Connection c;
    EXPECT_FALSE(c.has_pending_write());
}

TEST(Connection, AppendWriteSetsPending) {
    Connection c;
    uint8_t data[] = {0x01, 0x02, 0x03};
    c.append_write(data, sizeof(data));
    EXPECT_TRUE(c.has_pending_write());
    EXPECT_EQ(c.write_buffer.size(), 3u);
    EXPECT_EQ(c.write_offset, 0u);
}

TEST(Connection, AppendWriteAccumulates) {
    Connection c;
    uint8_t d1[] = {0xAA, 0xBB};
    uint8_t d2[] = {0xCC, 0xDD, 0xEE};
    c.append_write(d1, 2);
    c.append_write(d2, 3);
    EXPECT_EQ(c.write_buffer.size(), 5u);
    EXPECT_EQ(c.write_buffer[0], 0xAAu);
    EXPECT_EQ(c.write_buffer[4], 0xEEu);
}

TEST(Connection, ConsumeWritePartial) {
    Connection c;
    uint8_t data[] = {1, 2, 3, 4, 5};
    c.append_write(data, 5);
    c.consume_write(2);
    EXPECT_TRUE(c.has_pending_write());
}

TEST(Connection, ConsumeWriteAll) {
    Connection c;
    uint8_t data[] = {1, 2, 3, 4};
    c.append_write(data, 4);
    c.consume_write(4);
    EXPECT_FALSE(c.has_pending_write());
}

TEST(Connection, ConsumeWriteCompacts) {
    Connection c;
    std::vector<uint8_t> big(1024, 0xFF);
    c.append_write(big.data(), 1024);
    c.consume_write(512);
    EXPECT_EQ(c.write_offset, 0u);
    EXPECT_EQ(c.write_buffer.size(), 512u);
    EXPECT_TRUE(c.has_pending_write());
}

TEST(Connection, ConsumeWritePreservesRemainingData) {
    Connection c;
    uint8_t data[] = {10, 20, 30, 40, 50, 60, 70, 80};
    c.append_write(data, 8);
    c.consume_write(4);
    EXPECT_TRUE(c.has_pending_write());
    const uint8_t* next = c.write_buffer.data() + c.write_offset;
    EXPECT_EQ(next[0], 50u);
    EXPECT_EQ(next[3], 80u);
}

TEST(Connection, StateTransitions) {
    Connection c;
    c.state = ConnState::CONNECTED;
    EXPECT_EQ(c.state, ConnState::CONNECTED);
    c.state = ConnState::DISCONNECTING;
    EXPECT_EQ(c.state, ConnState::DISCONNECTING);
    c.state = ConnState::DISCONNECTED;
    EXPECT_EQ(c.state, ConnState::DISCONNECTED);
}
