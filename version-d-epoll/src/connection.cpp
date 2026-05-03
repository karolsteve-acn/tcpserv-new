#include "connection.h"

bool Connection::has_pending_write() const {
    return write_offset < write_buffer.size();
}

void Connection::append_write(const uint8_t* data, size_t len) {
    write_buffer.insert(write_buffer.end(), data, data + len);
}

void Connection::consume_write(size_t n) {
    write_offset += n;
    if (write_offset == write_buffer.size()) {
        write_buffer.clear();
        write_offset = 0;
    }
}
