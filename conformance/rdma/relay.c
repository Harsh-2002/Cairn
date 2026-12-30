/*
 * One-shot Cairn lab transport: opaque end-to-end TLS records over a reliable
 * connected verbs QP. Only the two isolated lab peers and the fixed local API
 * are reachable. No remote read/write permissions, rkeys or file descriptors
 * are sent on the wire. This helper is not linked into release builds.
 */
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <poll.h>
#include <rdma/rdma_cma.h>
#include <rdma/rdma_verbs.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/resource.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

enum { WINDOW = 65536, API_PORT = 17443, DATA = 0, FIN = 1, IDLE_SECONDS = 8 };
_Alignas(4096) static unsigned char tx[WINDOW], rx[WINDOW];
static const char *server_ip = "192.0.2.1", *client_ip = "192.0.2.2";

static int local_api(void) {
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(API_PORT),
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd >= 0 && connect(fd, (struct sockaddr *)&addr, sizeof(addr))) {
        close(fd);
        return -1;
    }
    return fd;
}

static bool peer_matches(struct rdma_cm_id *id, const char *expected) {
    struct sockaddr *peer = rdma_get_peer_addr(id);
    struct in_addr ip;
    return peer && peer->sa_family == AF_INET &&
           inet_pton(AF_INET, expected, &ip) == 1 &&
           ((struct sockaddr_in *)peer)->sin_addr.s_addr == ip.s_addr;
}

static int forward_all(int fd, const unsigned char *data, size_t len) {
    while (len) {
        ssize_t n = send(fd, data, len, MSG_NOSIGNAL);
        if (n <= 0)
            return -1;
        len -= (size_t)n;
        data += n;
    }
    return 0;
}

struct counters {
    uint64_t sent, received, send_cq, recv_cq;
};

static int relay(struct rdma_cm_id *id, struct ibv_mr *out, struct ibv_mr *in,
                 int fd, struct counters *counts) {
    bool busy = false, local_fin = false, peer_fin = false;
    size_t pending = 0;
    const struct timeval limit = {.tv_sec = IDLE_SECONDS};
    struct timespec last, now;
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) ||
        clock_gettime(CLOCK_MONOTONIC, &last))
        return -1;
    while (!local_fin || !peer_fin || busy) {
        struct ibv_wc wc;
        int n;
        /* A vanished peer need not generate a timely error CQE. Bound both
         * idle receives and posted sends, and never manufacture a completion. */
        if (clock_gettime(CLOCK_MONOTONIC, &now))
            return -1;
        if (now.tv_sec - last.tv_sec > IDLE_SECONDS) {
            errno = ETIMEDOUT;
            return -1;
        }
        if (busy) {
            n = ibv_poll_cq(id->send_cq, 1, &wc);
            if (n < 0)
                return -1;
            if (n == 1) {
                if (wc.status != IBV_WC_SUCCESS || wc.opcode != IBV_WC_SEND ||
                    wc.wr_id != (uintptr_t)tx)
                    return -1;
                counts->sent += pending;
                counts->send_cq++;
                last = now;
                busy = false;
            }
        }
        if (!peer_fin) {
            n = ibv_poll_cq(id->recv_cq, 1, &wc);
            if (n < 0)
                return -1;
            if (n == 1) {
                if (wc.status != IBV_WC_SUCCESS || wc.opcode != IBV_WC_RECV ||
                    wc.wr_id != (uintptr_t)rx || !wc.byte_len || wc.byte_len > WINDOW)
                    return -1;
                counts->recv_cq++;
                last = now;
                if (rx[0] == FIN && wc.byte_len == 1) {
                    peer_fin = true;
                    if (shutdown(fd, SHUT_WR) && errno != ENOTCONN)
                        return -1;
                } else {
                    if (rx[0] != DATA || wc.byte_len == 1 ||
                        forward_all(fd, rx + 1, wc.byte_len - 1))
                        return -1;
                    counts->received += wc.byte_len - 1;
                    if (rdma_post_recv(id, rx, rx, WINDOW, in))
                        return -1;
                }
            }
        }
        if (local_fin && peer_fin && !busy)
            break;
        struct pollfd local = {.fd = busy || local_fin ? -1 : fd, .events = POLLIN};
        n = poll(&local, 1, 1);
        if (n < 0 || (local.revents & (POLLERR | POLLNVAL)))
            return -1;
        if (n && (local.revents & (POLLIN | POLLHUP))) {
            ssize_t len = recv(fd, tx + 1, WINDOW - 1, 0);
            if (len < 0)
                return -1;
            local_fin = len == 0;
            tx[0] = local_fin ? FIN : DATA;
            pending = (size_t)len;
            if (rdma_post_send(id, tx, tx, pending + 1, out, IBV_SEND_SIGNALED))
                return -1;
            busy = true;
        }
    }
    return counts->sent && counts->received ? 0 : -1;
}

static void trace_phase(int lane, const char *stage) {
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) == 0)
        fprintf(stderr, "RELAY_TIME lane=%d stage=%s ms=%ld\n", lane, stage,
                now.tv_sec * 1000L + now.tv_nsec / 1000000L);
}

int main(int argc, char **argv) {
    if (argc != 3 || (strcmp(argv[1], "server") && strcmp(argv[1], "client")) ||
        (strcmp(argv[2], "0") && strcmp(argv[2], "1")))
        return 2;
    const int lane = argv[2][0] - '0';
    const bool server = !strcmp(argv[1], "server");
    const char *role = argv[1], *stage = "resolve";
    struct rdma_addrinfo hints = {.ai_port_space = RDMA_PS_TCP, .ai_qp_type = IBV_QPT_RC,
                                  .ai_family = AF_INET, .ai_flags = server ? RAI_PASSIVE : 0};
    struct ibv_qp_init_attr attr = {.qp_type = IBV_QPT_RC,
        .cap = {.max_send_wr = 1, .max_recv_wr = 1, .max_send_sge = 1, .max_recv_sge = 1}};
    struct rdma_addrinfo *addr = NULL;
    struct rdma_cm_id *listener = NULL, *id = NULL;
    struct ibv_mr *out = NULL, *in = NULL;
    struct counters counts = {0};
    int fd = -1, result = 1;
    /* A wedged provider or peer cannot hold pinned buffers indefinitely. */
    alarm(120);
    signal(SIGPIPE, SIG_IGN);
    if (rdma_getaddrinfo((char *)server_ip, lane ? "7472" : "7471", &hints, &addr))
        goto done;
    stage = "create";
    if (rdma_create_ep(server ? &listener : &id, addr, NULL, &attr))
        goto done;
    if (server) {
        stage = "listen";
        if (rdma_listen(listener, 1))
            goto done;
        fprintf(stderr, "RDMA_LISTEN lane=%d\n", lane);
        stage = "accept request";
        if (rdma_get_request(listener, &id))
            goto done;
    }
    stage = "peer or device";
    if (!id->verbs || !id->qp || id->qp->qp_type != IBV_QPT_RC ||
        !peer_matches(id, server ? client_ip : server_ip) ||
        strcmp(ibv_get_device_name(id->verbs->device), "rxe0") ||
        !id->send_cq || !id->recv_cq || id->send_cq == id->recv_cq)
        goto done;
    stage = "register";
    out = rdma_reg_msgs(id, tx, WINDOW);
    in = rdma_reg_msgs(id, rx, WINDOW);
    if (!out || !in || rdma_post_recv(id, rx, rx, WINDOW, in))
        goto done;
    fprintf(stderr, "RDMA_REGISTERED lane=%d bytes=%u\n", lane, 2U * WINDOW);
    stage = "connect";
    if (server ? rdma_accept(id, NULL) : rdma_connect(id, NULL))
        goto done;
    stage = "transfer";
    fd = server ? local_api() : STDIN_FILENO;
    trace_phase(lane, "start");
    if (fd < 0 || relay(id, out, in, fd, &counts))
        goto done;
    result = 0;
done:
    trace_phase(lane, "finish");
    if (result)
        fprintf(stderr, "RDMA_FAIL role=%s stage=%s lane=%d\n", role, stage, lane);
    if (fd >= 0)
        close(fd);
    /* Destroy the QP before deregistering a posted receive, even on failure. */
    if (id && id->qp) {
        if (result && !strcmp(stage, "transfer")) {
            /* A dead peer may never ACK a pending SEND. Stop work locally
             * before destruction; flushed requests are not delivered bytes. */
            struct ibv_qp_attr stop = {.qp_state = IBV_QPS_ERR};
            trace_phase(lane, "stop");
            if (ibv_modify_qp(id->qp, &stop, IBV_QP_STATE))
                result = 2;
        }
        trace_phase(lane, "qp");
        rdma_destroy_qp(id);
    }
    trace_phase(lane, "regions");
    if (in && rdma_dereg_mr(in))
        result = 2;
    if (out && rdma_dereg_mr(out))
        result = 2;
    trace_phase(lane, "endpoint");
    if (id)
        rdma_destroy_ep(id);
    trace_phase(lane, "listener");
    if (listener)
        rdma_destroy_ep(listener);
    if (addr)
        rdma_freeaddrinfo(addr);
    trace_phase(lane, "done");
    if (!result) {
        struct rusage usage;
        if (getrusage(RUSAGE_SELF, &usage))
            return 1;
        fprintf(stderr, "RDMA_OK role=%s lane=%d device=rxe0 tx=%" PRIu64 " rx=%" PRIu64
                " send_cq=%" PRIu64 " recv_cq=%" PRIu64 " cpu_us=%ld rss_kib=%ld\n",
                role, lane, counts.sent, counts.received, counts.send_cq, counts.recv_cq,
                (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000000L +
                usage.ru_utime.tv_usec + usage.ru_stime.tv_usec, usage.ru_maxrss);
    }
    return result;
}
