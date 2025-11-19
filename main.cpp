// main.cpp - M0: 单线程 epoll(ET) Echo 服务器（Linux）
// 构建：g++ -std=gnu++17 -O2 -Wall -Wextra -pedantic -pthread main.cpp -o echo_epoll
// 运行：./echo_epoll 127.0.0.1 8080

#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <string.h>
#include <cstring>

#include <iostream>
#include <unordered_map>
#include <vector>
#include <string>
#include <algorithm>


// 小工具：错误退出
[[noreturn]] void die(const char* msg) {
    perror(msg);
    std::exit(1);
}

int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

int set_cloexec(int fd) {
    int flags = fcntl(fd, F_GETFD, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

int set_reuseaddr(int fd, int on = 1) {
    return setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
}

int set_reuseport(int fd, int on = 1) {
#ifdef SO_REUSEPORT
    return setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &on, sizeof(on));
#else
    (void)fd; (void)on; return 0;
#endif
}

int set_tcp_nodelay(int fd, int on = 1) {
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
}

// 简易 Buffer，实现“可读区 [r,w)”与可写区 [w,cap)
class Buffer {
public:
    explicit Buffer(size_t cap = 8192) : buf_(cap), r_(0), w_(0) {}
    size_t readable() const { return w_ - r_; }
    size_t writable() const { return buf_.size() - w_; }
    const char* readPtr() const { return buf_.data() + r_; }
    char* writePtr() { return buf_.data() + w_; }
    void hasWritten(size_t n) { w_ += n; }
    void retrieve(size_t n) {
        if (n >= readable()) { r_ = w_ = 0; }
        else { r_ += n; }
    }
    void ensure(size_t n) {
        if (writable() >= n) return;
        // 优先压缩（把可读数据挪到前面）
        if (r_ + writable() >= n) {
            size_t len = readable();
            if (len) std::memmove(buf_.data(), buf_.data() + r_, len);
            r_ = 0; w_ = len;
        }
        if (writable() < n) {
            size_t need = w_ + n;
            size_t newcap = std::max(buf_.size() * 2, need);
            buf_.resize(newcap);
        }
    }
private:
    std::vector<char> buf_;
    size_t r_, w_;
};

struct Conn {
    int fd = -1;
    Buffer in{4096};
    Buffer out{4096};
    uint32_t events = 0; // 当前注册在 epoll 的事件掩码
    bool closing = false; // 读到 EOF/EPOLLRDHUP 后置为 true，待发送缓冲清空后关闭
};

bool epoll_add(int epfd, int fd, uint32_t ev) {
    epoll_event e{};
    e.data.fd = fd;
    e.events = ev;
    return epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &e) == 0;
}

bool epoll_mod(int epfd, int fd, uint32_t ev) {
    epoll_event e{};
    e.data.fd = fd;
    e.events = ev;
    return epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &e) == 0;
}

void epoll_del(int epfd, int fd) {
    // 内核允许在 close 后再 DEL；这里先 DEL 更稳妥
    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, nullptr);
}

void closeConn(std::unordered_map<int, Conn>& conns, int epfd, int fd) {
    auto it = conns.find(fd);
    if (it != conns.end()) {
        epoll_del(epfd, fd);
        ::close(fd);
        conns.erase(it);
    } else {
        epoll_del(epfd, fd);
        ::close(fd);
    }
}

void enable_write(std::unordered_map<int, Conn>& conns, int epfd, int fd) {
    auto &c = conns.at(fd);
    if (!(c.events & EPOLLOUT)) {
        c.events |= EPOLLOUT;
        if (!epoll_mod(epfd, fd, c.events)) die("epoll_mod EPOLLOUT");
    }
}

void disable_write(std::unordered_map<int, Conn>& conns, int epfd, int fd) {
    auto &c = conns.at(fd);
    if (c.events & EPOLLOUT) {
        c.events &= ~EPOLLOUT;
        if (!epoll_mod(epfd, fd, c.events)) die("epoll_mod -EPOLLOUT");
    }
}

// 尝试把 outBuffer 发送到对端；处理部分写与 EAGAIN
void try_flush(std::unordered_map<int, Conn>& conns, int epfd, int fd) {
    auto &c = conns.at(fd);
    while (c.out.readable() > 0) {
        ssize_t n = ::send(fd, c.out.readPtr(), c.out.readable(), MSG_NOSIGNAL);
        if (n > 0) {
            c.out.retrieve(static_cast<size_t>(n));
            continue;
        }
        if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            enable_write(conns, epfd, fd);
            return;
        }
        if (n == -1 && errno == EINTR) continue;
        // 其它错误（如 EPIPE/ECONNRESET）-> 关闭
        closeConn(conns, epfd, fd);
        return;
    }
    // 发送队列清空
    disable_write(conns, epfd, fd);
    if (c.closing && c.out.readable() == 0) {
        closeConn(conns, epfd, fd);
    }
}

int main(int argc, char** argv) {
    // 1) 参数与信号
    const char* host = (argc >= 2) ? argv[1] : "127.0.0.1";
    int port = (argc >= 3) ? std::stoi(argv[2]) : 8080;
    ::signal(SIGPIPE, SIG_IGN); // 忽略 SIGPIPE，防止写入已关闭套接字时被杀死

    // 2) 监听 socket
    int lfd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (lfd == -1) die("socket");
    if (set_cloexec(lfd) == -1) die("set_cloexec");
    if (set_nonblock(lfd) == -1) die("set_nonblock");
    if (set_reuseaddr(lfd) == -1) die("setsockopt SO_REUSEADDR");
    (void)set_reuseport(lfd); // 可忽略失败

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host, &addr.sin_addr) != 1) die("inet_pton");
    if (::bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == -1) die("bind");
    if (::listen(lfd, 1024) == -1) die("listen");

    // 3) epoll 实例
    int epfd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epfd == -1) die("epoll_create1");
    if (!epoll_add(epfd, lfd, EPOLLIN | EPOLLET)) die("epoll_add lfd");

    std::unordered_map<int, Conn> conns;
    const int MAXEV = 1024;
    std::vector<epoll_event> evs(MAXEV);

    std::cout << "Echo server listening on " << host << ":" << port
              << " (epoll ET, single-thread)\n";

    while (true) {
        int n = ::epoll_wait(epfd, evs.data(), MAXEV, -1);
        if (n == -1) {
            if (errno == EINTR) continue;
            die("epoll_wait");
        }
        for (int i = 0; i < n; ++i) {
            int fd = evs[i].data.fd;
            uint32_t ev = evs[i].events;

            if (fd == lfd) {
                // 4) 把积压连接 accept 到 EAGAIN
                while (true) {
                    sockaddr_in caddr{};
                    socklen_t clen = sizeof(caddr);
                    int cfd = ::accept4(lfd, reinterpret_cast<sockaddr*>(&caddr), &clen,
                                        SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (cfd == -1) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        if (errno == EINTR) continue;
                        perror("accept4"); break;
                    }
                    (void)set_tcp_nodelay(cfd);
                    Conn c;
                    c.fd = cfd;
                    c.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
                    conns.emplace(cfd, std::move(c));
                    if (!epoll_add(epfd, cfd, conns[cfd].events)) die("epoll_add cfd");
                }
                continue;
            }

            // 监听一般错误与挂起
            if (ev & (EPOLLERR | EPOLLHUP)) {
                closeConn(conns, epfd, fd);
                continue;
            }

            auto it = conns.find(fd);
            if (it == conns.end()) {
                // 已经被关闭/删除
                continue;
            }
            Conn &c = it->second;

            if (ev & EPOLLRDHUP) {
                c.closing = true; // 对端半关闭，等待把缓冲区发完再收尾
            }

            if (ev & EPOLLIN) {
                // 5) 把套接字读到 EAGAIN
                while (true) {
                    c.in.ensure(4096);
                    ssize_t m = ::recv(fd, c.in.writePtr(), c.in.writable(), 0);
                    if (m > 0) {
                        c.in.hasWritten(static_cast<size_t>(m));
                        // 这个 demo 是 Echo：把收到的数据搬到 out
                        size_t len = c.in.readable();
                        c.out.ensure(len);
                        std::memcpy(c.out.writePtr(), c.in.readPtr(), len);
                        c.out.hasWritten(len);
                        c.in.retrieve(len);
                        continue;
                    }
                    if (m == 0) { // 对端正常关闭（FIN）
                        c.closing = true;
                        break;
                    }
                    if (m == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
                    if (m == -1 && errno == EINTR) continue;
                    // 其它错误
                    closeConn(conns, epfd, fd);
                    goto NEXT_EVENT;
                }
                // 读完后尝试发送
                try_flush(conns, epfd, fd);
            }

            if ((ev & EPOLLOUT) && conns.count(fd)) {
                try_flush(conns, epfd, fd);
            }

            NEXT_EVENT:
            // 统一在循环尾部检查收尾
            if (conns.count(fd)) {
                Conn &cc = conns.at(fd);
                if (cc.closing && cc.out.readable() == 0) {
                    closeConn(conns, epfd, fd);
                }
            }
        }
    }
    return 0;
}
