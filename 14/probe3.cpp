#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace {

constexpr size_t kMaxMsg = 4096;

bool read_full(int fd, uint8_t *buf, size_t n) {
    while (n > 0) {
        ssize_t rv = ::read(fd, buf, n);
        if (rv < 0) {
            if (errno == EINTR) continue;
            std::cerr << "read errno=" << errno << " (" << std::strerror(errno) << ")\n";
            return false;
        }
        if (rv == 0) {
            std::cerr << "read EOF\n";
            return false;
        }
        buf += static_cast<size_t>(rv);
        n -= static_cast<size_t>(rv);
    }
    return true;
}

bool write_all(int fd, const uint8_t *buf, size_t n) {
    while (n > 0) {
        ssize_t rv = ::write(fd, buf, n);
        if (rv < 0) {
            if (errno == EINTR) continue;
            std::cerr << "write errno=" << errno << " (" << std::strerror(errno) << ")\n";
            return false;
        }
        buf += static_cast<size_t>(rv);
        n -= static_cast<size_t>(rv);
    }
    return true;
}

std::vector<uint8_t> make_cmd(const std::vector<std::string> &cmd) {
    uint32_t len = 4;
    for (const auto &s : cmd) len += 4 + static_cast<uint32_t>(s.size());

    std::vector<uint8_t> pkt(4 + len);
    std::memcpy(pkt.data(), &len, 4);
    uint32_t n = static_cast<uint32_t>(cmd.size());
    std::memcpy(pkt.data() + 4, &n, 4);

    size_t cur = 8;
    for (const auto &s : cmd) {
        uint32_t p = static_cast<uint32_t>(s.size());
        std::memcpy(pkt.data() + cur, &p, 4);
        std::memcpy(pkt.data() + cur + 4, s.data(), p);
        cur += 4 + p;
    }
    return pkt;
}

int connect_one(const char *host, uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    timeval tv{3, 0};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host, &addr.sin_addr) <= 0 ||
        ::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
        std::cerr << "connect errno=" << errno << " (" << std::strerror(errno) << ")\n";
        ::close(fd);
        return -1;
    }
    return fd;
}

} // namespace

int main(int argc, char **argv) {
    std::signal(SIGPIPE, SIG_IGN);

    const char *host = (argc > 1) ? argv[1] : "127.0.0.1";
    uint16_t port = (argc > 2) ? static_cast<uint16_t>(std::stoi(argv[2])) : 1234;

    const std::vector<std::vector<std::string>> cmds = {
        {"set", "probe_k", "probe_v"},
        {"get", "probe_k"},
        {"get", "missing_key"},
    };

    for (size_t i = 0; i < cmds.size(); ++i) {
        int fd = connect_one(host, port);
        std::cout << "[sock " << i << "] fd=" << fd << " cmd=" << cmds[i][0] << "\n" << std::flush;
        if (fd < 0) continue;

        auto pkt = make_cmd(cmds[i]);
        if (!write_all(fd, pkt.data(), pkt.size())) {
            ::close(fd);
            continue;
        }

        uint8_t hdr[4];
        if (!read_full(fd, hdr, 4)) {
            ::close(fd);
            continue;
        }

        uint32_t len = 0;
        std::memcpy(&len, hdr, 4);
        if (len > kMaxMsg) {
            std::cerr << "[sock " << i << "] bad len=" << len << "\n";
            ::close(fd);
            continue;
        }

        std::vector<uint8_t> body(len);
        if (!read_full(fd, body.data(), len)) {
            ::close(fd);
            continue;
        }

        uint32_t tag = (len >= 4) ? 0 : 0xFFFFFFFFu;
        if (len >= 4) std::memcpy(&tag, body.data(), 4);

        std::cout << "[sock " << i << "] resp_len=" << len << " first_u32=" << tag << " hex=";
        for (size_t b = 0; b < std::min<size_t>(len, 24); ++b) {
            std::cout << std::hex << (static_cast<unsigned>(body[b]) >> 4)
                      << (body[b] & 0xF) << ' ';
        }
        std::cout << std::dec << "\n" << std::flush;
        ::close(fd);
    }
    return 0;
}
