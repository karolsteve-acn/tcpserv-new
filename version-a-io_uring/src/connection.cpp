#include "connection.h"
#include <cassert>
#include <cstring>

bool Connection::has_pending_write() const {
    return write_offset < write_buffer.size();
}

void Connection::append_write(const uint8_t* data, size_t len) {
    write_buffer.insert(write_buffer.end(), data, data + len);
}

void Connection::consume_write(size_t n) {
    write_offset += n;
    assert(write_offset <= write_buffer.size());

    if (write_offset >= write_buffer.size() / 2 && write_offset > 0) {
        size_t remaining = write_buffer.size() - write_offset;
        if (remaining > 0) {
            memmove(write_buffer.data(),
                    write_buffer.data() + write_offset,
                    remaining);
        }
        write_buffer.resize(remaining);
        write_offset = 0;
    }
}
