#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

constexpr size_t kMaxMsg = 4096;

enum SerTag : uint8_t {
    SER_NIL = 0,
    SER_ERR = 1,
    SER_STR = 2,
    SER_INT = 3,
    SER_DBL = 4,
    SER_ARR = 5,
};

enum class ResStatus {
    Ok,
    ErrReply,
    IoError,
};

int32_t read_full(int fd, uint8_t *buf, size_t n) {
    while (n > 0) {
        ssize_t rv = ::read(fd, buf, n);
        if (rv < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (rv == 0) return -1;
        buf += static_cast<size_t>(rv);
        n -= static_cast<size_t>(rv);
    }
    return 0;
}

int32_t write_all(int fd, const uint8_t *buf, size_t n) {
    while (n > 0) {
        ssize_t rv = ::write(fd, buf, n);
        if (rv < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        buf += static_cast<size_t>(rv);
        n -= static_cast<size_t>(rv);
    }
    return 0;
}

// Builds [uint32_t total_len][uint32_t nstr]([uint32_t slen][bytes])... into `out`
bool append_cmd(std::vector<uint8_t> &out, const std::vector<std::string> &cmd) {
    uint32_t len = 4;
    for (const std::string &s : cmd) {
        len += 4 + static_cast<uint32_t>(s.size());
    }
    if (len > kMaxMsg) return false;

    size_t base = out.size();
    out.resize(base + 4 + len);
    uint8_t *dst = out.data() + base;

    std::memcpy(dst, &len, 4);
    uint32_t n = static_cast<uint32_t>(cmd.size());
    std::memcpy(dst + 4, &n, 4);

    size_t cur = 8;
    for (const std::string &s : cmd) {
        uint32_t p = static_cast<uint32_t>(s.size());
        std::memcpy(dst + cur, &p, 4);
        std::memcpy(dst + cur + 4, s.data(), p);
        cur += 4 + p;
    }
    return true;
}

// Response layout: [uint32_t len][uint8_t tag][payload...]
ResStatus read_one_res(int fd, uint8_t *rbuf) {
    if (read_full(fd, rbuf, 4) < 0) return ResStatus::IoError;

    uint32_t len = 0;
    std::memcpy(&len, rbuf, 4);
    if (len < 1 || len > kMaxMsg) return ResStatus::IoError;

    if (read_full(fd, rbuf, len) < 0) return ResStatus::IoError;

    uint8_t tag = rbuf[0];
    return (tag == SER_ERR) ? ResStatus::ErrReply : ResStatus::Ok;
}

int connect_to_server(const char *host, uint16_t port) {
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
    if (::inet_pton(AF_INET, host, &addr.sin_addr) <= 0) {
        ::close(fd);
        return -1;
    }
    if (::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

struct BenchConfig {
    const char *host = "127.0.0.1";
    uint16_t port = 1234;
    int threads = 8;
    int conns_per_thread = 4;
    int pipeline = 1;
    double warmup_s = 2.0;
    double duration_s = 10.0;
};

void run_bench(const BenchConfig &cfg) {
    std::atomic<int> ready{0};
    std::atomic<int> phase{0}; // 0=wait, 1=warmup, 2=measure, 3=stop
    std::atomic<uint64_t> connected{0};
    std::atomic<uint64_t> ok{0};
    std::atomic<uint64_t> err_reply{0};
    std::atomic<uint64_t> io_err{0};
    std::atomic<uint64_t> warmup_ok{0};
    std::atomic<uint64_t> warmup_io_err{0};

    std::vector<std::vector<double>> thread_lats_us(cfg.threads);
    std::vector<std::thread> pool;
    pool.reserve(cfg.threads);

    auto t_start = Clock::now();

    for (int tid = 0; tid < cfg.threads; ++tid) {
        pool.emplace_back([&, tid]() {
            std::vector<int> fds;
            fds.reserve(cfg.conns_per_thread);

            for (int c = 0; c < cfg.conns_per_thread; ++c) {
                int fd = connect_to_server(cfg.host, cfg.port);
                if (fd >= 0) {
                    fds.push_back(fd);
                    connected.fetch_add(1, std::memory_order_relaxed);
                } else {
                    io_err.fetch_add(1, std::memory_order_relaxed);
                }
            }

            ready.fetch_add(1, std::memory_order_acq_rel);
            while (phase.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }

            uint64_t x = 0x9e3779b97f4a7c15ULL ^ (static_cast<uint64_t>(tid) + 1);
            auto next = [&]() {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                return x;
            };

            std::vector<uint8_t> batch_buf;
            batch_buf.reserve(static_cast<size_t>(cfg.pipeline) * 128);
            uint8_t rbuf[4 + kMaxMsg];

            auto &lats = thread_lats_us[tid];
            lats.reserve(200000);

            while (true) {
                int cur_phase = phase.load(std::memory_order_acquire);
                if (cur_phase == 3) break;
                bool record = (cur_phase == 2);

                for (size_t i = 0; i < fds.size(); ++i) {
                    int &fd = fds[i];
                    if (fd < 0) continue;

                    batch_buf.clear();
                    int sent_cmds = 0;

                    for (int p = 0; p < cfg.pipeline; ++p) {
                        uint64_t r = next() % 100;
                        std::string k = "k:" + std::to_string(next() % 10000);
                        std::vector<std::string> cmd =
                            (r < 25) ? std::vector<std::string>{"set", k, "v"} :
                            (r < 85) ? std::vector<std::string>{"get", k} :
                            (r < 95) ? std::vector<std::string>{"zadd", "z:bench", std::to_string(next() % 1000), "m:" + k} :
                                       std::vector<std::string>{"del", k};

                        if (append_cmd(batch_buf, cmd)) {
                            ++sent_cmds;
                        }
                    }

                    auto t0 = Clock::now();
                    if (write_all(fd, batch_buf.data(), batch_buf.size()) < 0) {
                        if (record) io_err.fetch_add(static_cast<uint64_t>(sent_cmds), std::memory_order_relaxed);
                        else warmup_io_err.fetch_add(static_cast<uint64_t>(sent_cmds), std::memory_order_relaxed);
                        ::close(fd);
                        fd = -1;
                        continue;
                    }

                    int batch_ok = 0;
                    int batch_err = 0;
                    int batch_io = 0;
                    for (int p = 0; p < sent_cmds; ++p) {
                        ResStatus st = read_one_res(fd, rbuf);
                        if (st == ResStatus::Ok) ++batch_ok;
                        else if (st == ResStatus::ErrReply) ++batch_err;
                        else {
                            ++batch_io;
                            break;
                        }
                    }
                    auto t1 = Clock::now();

                    if (batch_io > 0) {
                        ::close(fd);
                        fd = -1;
                    }

                    if (record) {
                        ok.fetch_add(static_cast<uint64_t>(batch_ok), std::memory_order_relaxed);
                        err_reply.fetch_add(static_cast<uint64_t>(batch_err), std::memory_order_relaxed);
                        io_err.fetch_add(static_cast<uint64_t>(batch_io), std::memory_order_relaxed);
                        if (sent_cmds > 0 && batch_io == 0) {
                            double per_op_us =
                                std::chrono::duration<double, std::micro>(t1 - t0).count() /
                                static_cast<double>(sent_cmds);
                            lats.push_back(per_op_us);
                        }
                    } else {
                        warmup_ok.fetch_add(static_cast<uint64_t>(batch_ok), std::memory_order_relaxed);
                        warmup_io_err.fetch_add(static_cast<uint64_t>(batch_io), std::memory_order_relaxed);
                    }
                }
            }

            for (int fd : fds) {
                if (fd >= 0) ::close(fd);
            }
        });
    }

    while (ready.load(std::memory_order_acquire) < cfg.threads) {
        std::this_thread::yield();
    }
    auto t_conn_done = Clock::now();

    phase.store(1, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::duration<double>(cfg.warmup_s));

    phase.store(2, std::memory_order_release);
    auto t_measure_start = Clock::now();
    std::this_thread::sleep_for(std::chrono::duration<double>(cfg.duration_s));
    auto t_measure_end = Clock::now();

    phase.store(3, std::memory_order_release);
    for (auto &th : pool) th.join();

    std::vector<double> all_lats;
    size_t total_samples = 0;
    for (const auto &v : thread_lats_us) total_samples += v.size();
    all_lats.reserve(total_samples);
    for (const auto &v : thread_lats_us) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    auto pct = [&](double p) -> double {
        if (all_lats.empty()) return 0.0;
        size_t idx = static_cast<size_t>(p * static_cast<double>(all_lats.size() - 1));
        return all_lats[idx];
    };

    double connect_ms = std::chrono::duration<double, std::milli>(t_conn_done - t_start).count();
    double elapsed_s  = std::chrono::duration<double>(t_measure_end - t_measure_start).count();
    uint64_t ok_ops   = ok.load();

    std::cout << "connected=" << connected.load() << "/" << (cfg.threads * cfg.conns_per_thread)
              << " connect_ms=" << connect_ms << "\n"
              << "warmup_ok=" << warmup_ok.load()
              << " warmup_io_err=" << warmup_io_err.load() << "\n"
              << "window_s=" << elapsed_s
              << " ok=" << ok_ops
              << " err_reply=" << err_reply.load()
              << " io_err=" << io_err.load() << "\n"
              << "ops_per_sec=" << (elapsed_s > 0 ? ok_ops / elapsed_s : 0.0) << "\n"
              << "lat_us: p50=" << pct(0.50)
              << " p95=" << pct(0.95)
              << " p99=" << pct(0.99)
              << " p999=" << pct(0.999) << "\n"
              << std::flush;
}

} // namespace

int main(int argc, char **argv) {
    std::signal(SIGPIPE, SIG_IGN);

    BenchConfig cfg;
    if (argc > 1) cfg.host = argv[1];
    if (argc > 2) cfg.port = static_cast<uint16_t>(std::stoi(argv[2]));
    if (argc > 3) cfg.threads = std::stoi(argv[3]);
    if (argc > 4) cfg.conns_per_thread = std::stoi(argv[4]);
    if (argc > 5) cfg.pipeline = std::max(1, std::stoi(argv[5]));
    if (argc > 6) cfg.warmup_s = std::stod(argv[6]);
    if (argc > 7) cfg.duration_s = std::stod(argv[7]);

    run_bench(cfg);
    return 0;
}
