#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <fcntl.h>
#include <time.h>
#include <ifaddrs.h>
#ifdef __linux__
#include <sys/sysinfo.h>
#endif

/* ─── Ports ─────────────────────────────────────────────── */
#define UDP_PORT        8080   /* UDP broadcast: load queries  */
#define TCP_PORT        9090   /* TCP: job / output transfer   */
#define HTTP_PORT       7070   /* HTTP: web dashboard          */

/* ─── Protocol magic bytes ──────────────────────────────── */
#define MSG_LOAD_REQ    "LOAD_REQ"
#define MSG_LOAD_RESP   "LOAD_RESP"
#define MSG_JOB         "JOB_SEND"
#define MSG_OUTPUT      "JOB_OUT"
#define MSG_EXEC_HERE   "EXEC_HERE"

#define MAX_PEERS       16
#define HOSTNAME_LEN    64
#define BUF_SIZE        4096
#define MAX_JOBS        64

/* ─── Structures ─────────────────────────────────────────── */
typedef struct {
    char   ip[INET_ADDRSTRLEN];
    char   hostname[HOSTNAME_LEN];
    double load;
    int    online;
    time_t last_seen;
} Peer;

typedef struct {
    int    id;
    char   from_ip[INET_ADDRSTRLEN];
    char   exec_ip[INET_ADDRSTRLEN];   /* which peer ran it */
    char   status[32];                 /* queued/sent/executing/done/error */
    char   output[8192];
    time_t submitted;
    time_t finished;
} Job;

/* ─── Globals ────────────────────────────────────────────── */
static Peer   peers[MAX_PEERS];
static int    peer_count = 0;
static Job    jobs[MAX_JOBS];
static int    job_count  = 0;
static char   my_ip[INET_ADDRSTRLEN] = "127.0.0.1";
static char   my_hostname[HOSTNAME_LEN] = "localhost";
static pthread_mutex_t peers_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t jobs_mutex  = PTHREAD_MUTEX_INITIALIZER;

/* ─── Utilities ──────────────────────────────────────────── */
static double get_load(void) {
    double load[1];
    getloadavg(load, 1);
    return load[0];
}

static void get_my_ip(void) {
    struct ifaddrs *ifaddr, *ifa;
    if (getifaddrs(&ifaddr) == -1) return;
    for (ifa = ifaddr; ifa != NULL; ifa = ifa->ifa_next) {
        if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET) continue;
        struct sockaddr_in *sa = (struct sockaddr_in *)ifa->ifa_addr;
        char *ip = inet_ntoa(sa->sin_addr);
        if (strcmp(ip, "127.0.0.1") != 0) {
            strncpy(my_ip, ip, INET_ADDRSTRLEN - 1);
            break;
        }
    }
    freeifaddrs(ifaddr);
    gethostname(my_hostname, HOSTNAME_LEN - 1);
}

static Peer *find_or_add_peer(const char *ip) {
    for (int i = 0; i < peer_count; i++)
        if (strcmp(peers[i].ip, ip) == 0) return &peers[i];
    if (peer_count >= MAX_PEERS) return NULL;
    Peer *p = &peers[peer_count++];
    memset(p, 0, sizeof(*p));
    strncpy(p->ip, ip, INET_ADDRSTRLEN - 1);
    p->online = 1;
    return p;
}

/* ─── UDP broadcast thread ───────────────────────────────── */
/* Periodically broadcast our load and listen for others'   */
static void *udp_thread(void *arg) {
    (void)arg;

    /* sender socket */
    int send_sock = socket(AF_INET, SOCK_DGRAM, 0);
    int broadcast = 1;
    setsockopt(send_sock, SOL_SOCKET, SO_BROADCAST, &broadcast, sizeof(broadcast));

    struct sockaddr_in bcast_addr = {0};
    bcast_addr.sin_family      = AF_INET;
    bcast_addr.sin_port        = htons(UDP_PORT);
    bcast_addr.sin_addr.s_addr = inet_addr("255.255.255.255");

    /* receiver socket */
    int recv_sock = socket(AF_INET, SOCK_DGRAM, 0);
    int reuse = 1;
    setsockopt(recv_sock, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    struct sockaddr_in recv_addr = {0};
    recv_addr.sin_family      = AF_INET;
    recv_addr.sin_port        = htons(UDP_PORT);
    recv_addr.sin_addr.s_addr = INADDR_ANY;
    bind(recv_sock, (struct sockaddr *)&recv_addr, sizeof(recv_addr));

    /* set recv timeout */
    struct timeval tv = {1, 0};
    setsockopt(recv_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (1) {
        /* broadcast our load */
        char msg[256];
        snprintf(msg, sizeof(msg), "%s %.4f %s",
                 MSG_LOAD_RESP, get_load(), my_hostname);
        sendto(send_sock, msg, strlen(msg), 0,
               (struct sockaddr *)&bcast_addr, sizeof(bcast_addr));

        /* drain incoming for 2 seconds */
        time_t deadline = time(NULL) + 2;
        while (time(NULL) < deadline) {
            char buf[256];
            struct sockaddr_in src = {0};
            socklen_t slen = sizeof(src);
            ssize_t n = recvfrom(recv_sock, buf, sizeof(buf)-1, 0,
                                 (struct sockaddr *)&src, &slen);
            if (n <= 0) continue;
            buf[n] = '\0';
            char *src_ip = inet_ntoa(src.sin_addr);
            if (strcmp(src_ip, my_ip) == 0) continue; /* skip self */

            double load = 0; char host[HOSTNAME_LEN] = {0};
            if (sscanf(buf, "LOAD_RESP %lf %63s", &load, host) == 2) {
                pthread_mutex_lock(&peers_mutex);
                Peer *p = find_or_add_peer(src_ip);
                if (p) {
                    p->load      = load;
                    p->online    = 1;
                    p->last_seen = time(NULL);
                    strncpy(p->hostname, host, HOSTNAME_LEN - 1);
                }
                pthread_mutex_unlock(&peers_mutex);
            } else if (strncmp(buf, "JOB_SYNC", 8) == 0) {
                int jid; char from[16],exec[16],status[32],esc[256];
                long submitted, finished;
                if (sscanf(buf, "JOB_SYNC %d %15s %15s %31s %ld %ld %255s",
                           &jid, from, exec, status, &submitted, &finished, esc) == 7) {
                    pthread_mutex_lock(&jobs_mutex);
                    /* add if not already present */
                    int found = 0;
                    for (int j = 0; j < job_count; j++)
                        if (jobs[j].id == jid && strcmp(jobs[j].from_ip, from) == 0) { found=1; break; }
                    if (!found && job_count < MAX_JOBS) {
                        int idx = job_count++;
                        memset(&jobs[idx], 0, sizeof(jobs[idx]));
                        jobs[idx].id        = jid;
                        jobs[idx].submitted = submitted;
                        jobs[idx].finished  = finished;
                        strncpy(jobs[idx].from_ip, from, INET_ADDRSTRLEN-1);
                        strncpy(jobs[idx].exec_ip, strcmp(exec,"-")?exec:"", INET_ADDRSTRLEN-1);
                        strncpy(jobs[idx].status, status, 31);
                        /* decode output */
                        char out[8192] = {0}; int oi = 0;
                        for (int k = 0; esc[k] && oi < 8190; k++) {
                            if (esc[k]=='\\' && esc[k+1]=='n') { out[oi++]='\n'; k++; }
                            else if ((unsigned char)esc[k]==0x01) out[oi++]=' ';
                            else out[oi++]=esc[k];
                        }
                        strncpy(jobs[idx].output, out, 8191);
                    }
                    pthread_mutex_unlock(&jobs_mutex);
                }
            }
        }

        /* mark peers not seen in 10 s as offline */
        pthread_mutex_lock(&peers_mutex);
        time_t now = time(NULL);
        for (int i = 0; i < peer_count; i++)
            if (now - peers[i].last_seen > 10) peers[i].online = 0;
        pthread_mutex_unlock(&peers_mutex);
    }
    return NULL;
}

/* ─── Job helpers ────────────────────────────────────────── */
static int new_job(const char *from_ip) {
    pthread_mutex_lock(&jobs_mutex);
    if (job_count >= MAX_JOBS) { pthread_mutex_unlock(&jobs_mutex); return -1; }
    int id = job_count++;
    memset(&jobs[id], 0, sizeof(jobs[id]));
    jobs[id].id        = id;
    jobs[id].submitted = time(NULL);
    strncpy(jobs[id].from_ip, from_ip, INET_ADDRSTRLEN - 1);
    strncpy(jobs[id].status, "queued", sizeof(jobs[id].status) - 1);
    pthread_mutex_unlock(&jobs_mutex);
    return id;
}

static void set_job_status(int id, const char *status, const char *exec_ip) {
    pthread_mutex_lock(&jobs_mutex);
    if (id >= 0 && id < job_count) {
        strncpy(jobs[id].status, status, sizeof(jobs[id].status) - 1);
        if (exec_ip) strncpy(jobs[id].exec_ip, exec_ip, INET_ADDRSTRLEN - 1);
        if (strcmp(status, "done") == 0 || strcmp(status, "error") == 0)
            jobs[id].finished = time(NULL);
    }
    pthread_mutex_unlock(&jobs_mutex);
}

static void set_job_output(int id, const char *out) {
    pthread_mutex_lock(&jobs_mutex);
    if (id >= 0 && id < job_count)
        strncpy(jobs[id].output, out, sizeof(jobs[id].output) - 1);
    pthread_mutex_unlock(&jobs_mutex);
}

/* ─── Broadcast job result to all peers via UDP ─────────── */
static void broadcast_job(int id) {
    pthread_mutex_lock(&jobs_mutex);
    if (id < 0 || id >= job_count) { pthread_mutex_unlock(&jobs_mutex); return; }
    char msg[512];
    char esc[256] = {0}; int ei = 0;
    for (int k = 0; jobs[id].output[k] && ei < 250; k++) {
        char c = jobs[id].output[k];
        if (c == '\n') { esc[ei++]='\\'; esc[ei++]='n'; }
        else if (c == ' ') esc[ei++] = 0x01;
        else esc[ei++] = c;
    }
    esc[ei] = '\0';
    snprintf(msg, sizeof(msg), "JOB_SYNC %d %s %s %s %ld %ld %s",
        jobs[id].id,
        jobs[id].from_ip,
        jobs[id].exec_ip[0] ? jobs[id].exec_ip : "-",
        jobs[id].status,
        (long)jobs[id].submitted,
        (long)jobs[id].finished,
        esc[0] ? esc : "-");
    pthread_mutex_unlock(&jobs_mutex);

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    int broadcast = 1;
    setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &broadcast, sizeof(broadcast));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(UDP_PORT);
    addr.sin_addr.s_addr = inet_addr("255.255.255.255");
    sendto(sock, msg, strlen(msg), 0, (struct sockaddr *)&addr, sizeof(addr));
    close(sock);
}

/* ─── Forward executable to a peer, get output back ─────── */
/* Returns 0 on success, fills out_buf */
static int forward_to_peer(const char *peer_ip, const char *exe_path,
                            int job_id, char *out_buf, size_t out_len) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(TCP_PORT);
    inet_pton(AF_INET, peer_ip, &addr.sin_addr);

    struct timeval tv = {10, 0};
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock); return -1;
    }

    /* read exe */
    FILE *f = fopen(exe_path, "rb");
    if (!f) { close(sock); return -1; }
    fseek(f, 0, SEEK_END); long fsize = ftell(f); rewind(f);
    char *fbuf = malloc(fsize);
    if (!fbuf) { fclose(f); close(sock); return -1; }
    fread(fbuf, 1, fsize, f); fclose(f);

    /* header: EXEC_HERE <job_id> <size>\n */
    char hdr[128];
    snprintf(hdr, sizeof(hdr), "%s %d %ld\n", MSG_EXEC_HERE, job_id, fsize);
    send(sock, hdr, strlen(hdr), 0);
    send(sock, fbuf, fsize, 0);
    free(fbuf);

    /* wait for output */
    memset(out_buf, 0, out_len);
    ssize_t total = 0;
    while (total < (ssize_t)(out_len - 1)) {
        ssize_t n = recv(sock, out_buf + total, out_len - 1 - total, 0);
        if (n <= 0) break;
        total += n;
    }
    close(sock);
    return (total > 0) ? 0 : -1;
}

/* ─── Execute locally, return output ────────────────────── */
static void exec_local(const char *exe_path, char *out_buf, size_t out_len) {
    /* make executable */
    chmod(exe_path, 0755);
    FILE *fp = popen(exe_path, "r");
    if (!fp) { strncpy(out_buf, "popen failed\n", out_len-1); return; }
    size_t total = 0;
    while (total < out_len - 1) {
        size_t n = fread(out_buf + total, 1, out_len - 1 - total, fp);
        if (n == 0) break;
        total += n;
    }
    out_buf[total] = '\0';
    pclose(fp);
}

/* ─── TCP connection handler ─────────────────────────────── */
typedef struct { int fd; char ip[INET_ADDRSTRLEN]; } ConnArg;

static void *handle_tcp(void *arg) {
    ConnArg *ca = (ConnArg *)arg;
    int fd = ca->fd;
    char client_ip[INET_ADDRSTRLEN];
    strncpy(client_ip, ca->ip, INET_ADDRSTRLEN - 1);
    free(ca);

    /* read header line */
    char hdr[256] = {0};
    int hi = 0;
    while (hi < (int)sizeof(hdr)-1) {
        char c; ssize_t n = recv(fd, &c, 1, 0);
        if (n <= 0) break;
        if (c == '\n') break;
        hdr[hi++] = c;
    }

    /* ── Case 1: Client sends us a job (JOB_SEND <size> <real_ip>) ── */
    long fsize = 0;
    char real_from[INET_ADDRSTRLEN] = {0};
    if (sscanf(hdr, "JOB_SEND %ld %15s", &fsize, real_from) >= 1) {
        /* use real IP if provided, else fall back to socket IP */
        const char *from_ip = (real_from[0] && strcmp(real_from, "127.0.0.1") != 0)
                              ? real_from : client_ip;
        int jid = new_job(from_ip);

        /* receive exe */
        char exe_path[64];
        snprintf(exe_path, sizeof(exe_path), "/tmp/job_%d.elf", jid);
        FILE *f = fopen(exe_path, "wb");
        long got = 0;
        char buf[BUF_SIZE];
        while (got < fsize) {
            ssize_t n = recv(fd, buf, (fsize - got < BUF_SIZE) ? fsize - got : BUF_SIZE, 0);
            if (n <= 0) break;
            fwrite(buf, 1, n, f);
            got += n;
        }
        fclose(f);

        /* find least loaded peer (including self) */
        char best_ip[INET_ADDRSTRLEN];
        strncpy(best_ip, my_ip, INET_ADDRSTRLEN - 1);
        double best_load = get_load();

        pthread_mutex_lock(&peers_mutex);
        for (int i = 0; i < peer_count; i++) {
            if (peers[i].online && peers[i].load < best_load) {
                best_load = peers[i].load;
                strncpy(best_ip, peers[i].ip, INET_ADDRSTRLEN - 1);
            }
        }
        pthread_mutex_unlock(&peers_mutex);

        set_job_status(jid, "sent", best_ip);

        char output[8192] = {0};
        int ok;

        if (strcmp(best_ip, my_ip) == 0) {
            /* run locally */
            set_job_status(jid, "executing", my_ip);
            exec_local(exe_path, output, sizeof(output));
            ok = 0;
        } else {
            /* forward */
            set_job_status(jid, "executing", best_ip);
            ok = forward_to_peer(best_ip, exe_path, jid, output, sizeof(output));
            if (ok < 0) {
                snprintf(output, sizeof(output), "Error: could not reach %s\n", best_ip);
            }
        }
        set_job_output(jid, output);
        set_job_status(jid, (ok == 0) ? "done" : "error", NULL);
        broadcast_job(jid);

        /* send output back to client */
        send(fd, output, strlen(output), 0);
        unlink(exe_path);
    }

    /* ── Case 2: Another server forwards a job to us ─────── */
    else if (strncmp(hdr, MSG_EXEC_HERE, strlen(MSG_EXEC_HERE)) == 0) {
        int jid = -1; long esize = 0;
        sscanf(hdr, "EXEC_HERE %d %ld", &jid, &esize);

        char exe_path[64];
        snprintf(exe_path, sizeof(exe_path), "/tmp/remote_job_%d.elf", jid);
        FILE *f = fopen(exe_path, "wb");
        long got = 0;
        char buf[BUF_SIZE];
        while (got < esize) {
            ssize_t n = recv(fd, buf, (esize - got < BUF_SIZE) ? esize - got : BUF_SIZE, 0);
            if (n <= 0) break;
            fwrite(buf, 1, n, f);
            got += n;
        }
        fclose(f);

        char output[8192] = {0};
        exec_local(exe_path, output, sizeof(output));
        send(fd, output, strlen(output), 0);
        unlink(exe_path);
    }

    close(fd);
    return NULL;
}

/* ─── HTTP dashboard ─────────────────────────────────────── */
static const char *dashboard_html =
"<!DOCTYPE html><html lang='en'><head><meta charset='UTF-8'>"
"<meta name='viewport' content='width=device-width,initial-scale=1'>"
"<title>DistribOS Monitor</title>"
"<style>"
""
"  :root{"
"    --bg:#04060f;--panel:#090d1a;--border:#1a2540;--accent:#00f0ff;"
"    --green:#00ff88;--red:#ff3860;--yellow:#ffdd57;--text:#e8f0ff;"
"    --dim:#8899bb;"
"  }"
"  *{box-sizing:border-box;margin:0;padding:0}"
"  body{background:var(--bg);color:var(--text);font-family:'Exo 2',sans-serif;"
"       min-height:100vh;overflow-x:hidden}"
"  /* animated grid bg */"
"  body::before{content:'';position:fixed;inset:0;"
"    background-image:linear-gradient(var(--border) 1px,transparent 1px),"
"      linear-gradient(90deg,var(--border) 1px,transparent 1px);"
"    background-size:40px 40px;opacity:.35;pointer-events:none;z-index:0}"
"  .wrap{position:relative;z-index:1;padding:24px;max-width:1200px;margin:auto}"
"  header{display:flex;align-items:center;gap:16px;margin-bottom:32px;border-bottom:1px solid var(--border);padding-bottom:20px}"
"  .logo{font-family:'Share Tech Mono',monospace;font-size:1.6rem;color:var(--accent);"
"        text-shadow:0 0 18px var(--accent);letter-spacing:.08em}"
"  .subtitle{font-size:.8rem;color:var(--dim);font-weight:300;margin-top:4px}"
"  .live-dot{width:10px;height:10px;border-radius:50%;background:var(--green);"
"             box-shadow:0 0 8px var(--green);animation:pulse 1.4s ease-in-out infinite}"
"  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}"
"  section{margin-bottom:32px}"
"  h2{font-size:.7rem;letter-spacing:.2em;text-transform:uppercase;color:var(--dim);"
"     margin-bottom:14px;display:flex;align-items:center;gap:8px}"
"  h2::after{content:'';flex:1;height:1px;background:var(--border)}"
"  /* nodes grid */"
"  .nodes{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:16px}"
"  .node{background:var(--panel);border:1px solid var(--border);border-radius:8px;"
"        padding:18px;transition:.3s;position:relative;overflow:hidden}"
"  .node::before{content:'';position:absolute;top:0;left:0;right:0;height:2px;"
"                background:linear-gradient(90deg,var(--accent),transparent)}"
"  .node.offline::before{background:linear-gradient(90deg,var(--red),transparent)}"
"  .node-top{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:12px}"
"  .node-name{font-family:'Share Tech Mono',monospace;font-size:.95rem;color:var(--accent)}"
"  .node-ip{font-family:'Share Tech Mono',monospace;font-size:.7rem;color:var(--dim)}"
"  .badge{font-size:.65rem;padding:2px 8px;border-radius:12px;font-weight:600;letter-spacing:.05em}"
"  .badge.online{background:rgba(0,255,136,.1);color:var(--green);border:1px solid rgba(0,255,136,.3)}"
"  .badge.offline{background:rgba(255,56,96,.1);color:var(--red);border:1px solid rgba(255,56,96,.3)}"
"  .load-bar-bg{background:#0d1526;border-radius:4px;height:6px;margin:6px 0 2px}"
"  .load-bar{height:6px;border-radius:4px;transition:width .6s,background .6s}"
"  .load-val{font-family:'Share Tech Mono',monospace;font-size:.75rem}"
"  /* jobs table */"
"  .jobs-table{width:100%;border-collapse:collapse;font-size:.82rem}"
"  .jobs-table th{text-align:left;padding:8px 12px;color:var(--dim);font-weight:600;"
"                 font-size:.65rem;letter-spacing:.1em;text-transform:uppercase;"
"                 border-bottom:1px solid var(--border)}"
"  .jobs-table td{padding:10px 12px;border-bottom:1px solid rgba(26,37,64,.6);vertical-align:top}"
"  .jobs-table tr:hover td{background:rgba(0,240,255,.03)}"
"  .status-badge{display:inline-block;padding:2px 10px;border-radius:12px;font-size:.65rem;font-weight:700;letter-spacing:.05em}"
"  .s-queued{background:rgba(255,221,87,.1);color:var(--yellow);border:1px solid rgba(255,221,87,.3)}"
"  .s-executing{background:rgba(0,240,255,.1);color:var(--accent);border:1px solid rgba(0,240,255,.3);animation:pulse .8s infinite}"
"  .s-done{background:rgba(0,255,136,.1);color:var(--green);border:1px solid rgba(0,255,136,.3)}"
"  .s-error{background:rgba(255,56,96,.1);color:var(--red);border:1px solid rgba(255,56,96,.3)}"
"  .s-sent{background:rgba(200,214,240,.1);color:var(--text);border:1px solid var(--border)}"
"  .mono{font-family:'Share Tech Mono',monospace}"
"  .output-pre{font-family:'Share Tech Mono',monospace;font-size:.72rem;color:var(--green);"
"               background:#020408;border-radius:4px;padding:8px;max-height:80px;overflow-y:auto;"
"               white-space:pre-wrap;word-break:break-all}"
"  .stat-row{display:flex;gap:24px;flex-wrap:wrap;margin-bottom:24px}"
"  .stat-box{background:var(--panel);border:1px solid var(--border);border-radius:8px;"
"             padding:16px 24px;flex:1;min-width:140px}"
"  .stat-num{font-family:'Share Tech Mono',monospace;font-size:2rem;color:var(--accent);line-height:1}"
"  .stat-label{font-size:.65rem;color:var(--dim);text-transform:uppercase;letter-spacing:.1em;margin-top:4px}"
"  #refresh-timer{font-family:'Share Tech Mono',monospace;font-size:.72rem;color:var(--dim)}"
"</style></head><body>"
"<div class='wrap'>"
"  <header>"
"    <div>"
"      <div class='logo'>&#9670; DistribOS</div>"
"      <div class='subtitle'>Distributed Execution Monitor</div>"
"    </div>"
"    <div style='margin-left:auto;display:flex;align-items:center;gap:10px'>"
"      <div class='live-dot'></div>"
"      <span id='refresh-timer'>refreshing…</span>"
"    </div>"
"  </header>"
"  <div class='stat-row' id='stats'></div>"
"  <section>"
"    <h2>&#128246; Nodes</h2>"
"    <div class='nodes' id='nodes'><p style='color:var(--dim)'>Loading…</p></div>"
"  </section>"
"  <section>"
"    <h2>&#128203; Job History</h2>"
"    <table class='jobs-table'>"
"      <thead><tr><th>#</th><th>From</th><th>Executed on</th><th>Status</th><th>Submitted</th><th>Duration</th><th>Output</th></tr></thead>"
"      <tbody id='jobs'></tbody>"
"    </table>"
"  </section>"
"</div>"
"<script>"
"function loadBar(v){"
"  var pct=Math.min(v*25,100);"
"  var col=pct<40?'var(--green)':pct<75?'var(--yellow)':'var(--red)';"
"  return \"<div class='load-bar-bg'><div class='load-bar' style='width:\"+pct+\"%;background:\"+col+\"'></div></div>\";"
"}"
"function fmtTime(ts){"
"  if(!ts)return '-';"
"  return new Date(ts*1000).toLocaleTimeString();"
"}"
"function fmtDur(a,b){if(!a||!b)return '-';return (b-a)+'s';}"
"function refresh(){"
"  var xhr=new XMLHttpRequest();"
"  xhr.open('GET','/api/status',true);"
"  xhr.onload=function(){"
"    if(xhr.status!==200)return;"
"    var d=JSON.parse(xhr.responseText);"
"    var online=d.peers.filter(function(p){return p.online;}).length+1;"
"    var jobs_done=d.jobs.filter(function(j){return j.status==='done';}).length;"
"    var jobs_err=d.jobs.filter(function(j){return j.status==='error';}).length;"
"    document.getElementById('stats').innerHTML="
"      \"<div class='stat-box'><div class='stat-num'>\"+online+\"</div><div class='stat-label'>Nodes Online</div></div>\""
"      +\"<div class='stat-box'><div class='stat-num'>\"+d.jobs.length+\"</div><div class='stat-label'>Total Jobs</div></div>\""
"      +\"<div class='stat-box'><div class='stat-num' style='color:var(--green)'>\"+jobs_done+\"</div><div class='stat-label'>Completed</div></div>\""
"      +\"<div class='stat-box'><div class='stat-num' style='color:var(--red)'>\"+jobs_err+\"</div><div class='stat-label'>Errors</div></div>\";"
"    var nodesHtml=\"<div class='node'><div class='node-top'><div><div class='node-name'>\"+d.self.hostname+\"</div><div class='node-ip'>\"+d.self.ip+\" (this node)</div></div><span class='badge online'>SELF</span></div>\"+loadBar(d.self.load)+\"<div class='load-val' style='color:var(--accent)'>Load: \"+d.self.load.toFixed(2)+\"</div></div>\";"
"    for(var i=0;i<d.peers.length;i++){"
"      var p=d.peers[i];"
"      nodesHtml+=\"<div class='node \"+(p.online?'':'offline')+\"'><div class='node-top'><div><div class='node-name'>\"+(p.hostname||p.ip)+\"</div><div class='node-ip'>\"+p.ip+\"</div></div><span class='badge \"+(p.online?'online':'offline')+\"'>\"+(p.online?'ONLINE':'OFFLINE')+\"</span></div>\"+loadBar(p.load)+\"<div class='load-val'>Load: \"+p.load.toFixed(2)+\"</div></div>\";"
"    }"
"    document.getElementById('nodes').innerHTML=nodesHtml;"
"    var jobs=d.jobs.slice().reverse();"
"    var jobsHtml='';"
"    for(var j=0;j<jobs.length;j++){"
"      var jb=jobs[j];"
"      var out=jb.output?\"<div class='output-pre'>\"+jb.output.replace(/</g,'&lt;').substring(0,300)+\"</div>\":'-';"
"      jobsHtml+=\"<tr><td class='mono'>#\"+jb.id+\"</td><td class='mono'>\"+jb.from_ip+\"</td><td class='mono'>\"+(jb.exec_ip||'-')+\"</td><td><span class='status-badge s-\"+jb.status+\"'>\"+jb.status.toUpperCase()+\"</span></td><td class='mono'>\"+fmtTime(jb.submitted)+\"</td><td class='mono'>\"+fmtDur(jb.submitted,jb.finished)+\"</td><td>\"+out+\"</td></tr>\";"
"    }"
"    document.getElementById('jobs').innerHTML=jobsHtml||\"<tr><td colspan='7' style='color:var(--dim);text-align:center;padding:24px'>No jobs yet</td></tr>\";"
"  };"
"  xhr.send();"
"}"
"var countdown=3;"
"setInterval(function(){"
"  countdown--;"
"  if(countdown<=0){refresh();countdown=3;}"
"  document.getElementById('refresh-timer').textContent='refresh in '+countdown+'s';"
"},1000);"
"refresh();"
"</script></body></html>";

static void send_json_status(int fd) {
    char json[16384];
    int pos = 0;

    pos += snprintf(json+pos, sizeof(json)-pos,
        "{\"self\":{\"ip\":\"%s\",\"hostname\":\"%s\",\"load\":%.4f},\"peers\":[",
        my_ip, my_hostname, get_load());

    pthread_mutex_lock(&peers_mutex);
    for (int i = 0; i < peer_count; i++) {
        pos += snprintf(json+pos, sizeof(json)-pos,
            "%s{\"ip\":\"%s\",\"hostname\":\"%s\",\"load\":%.4f,\"online\":%d}",
            (i > 0) ? "," : "",
            peers[i].ip, peers[i].hostname, peers[i].load, peers[i].online);
    }
    pthread_mutex_unlock(&peers_mutex);
    pos += snprintf(json+pos, sizeof(json)-pos, "],\"jobs\":[");

    pthread_mutex_lock(&jobs_mutex);
    for (int i = 0; i < job_count; i++) {
        /* escape output */
        char esc[8192*2]; int ei = 0;
        for (int k = 0; jobs[i].output[k] && ei < (int)sizeof(esc)-4; k++) {
            char c = jobs[i].output[k];
            if (c == '"') { esc[ei++]='\\'; esc[ei++]='"'; }
            else if (c == '\\') { esc[ei++]='\\'; esc[ei++]='\\'; }
            else if (c == '\n') { esc[ei++]='\\'; esc[ei++]='n'; }
            else if (c == '\r') {}
            else esc[ei++] = c;
        }
        esc[ei] = '\0';
        pos += snprintf(json+pos, sizeof(json)-pos,
            "%s{\"id\":%d,\"from_ip\":\"%s\",\"exec_ip\":\"%s\","
            "\"status\":\"%s\",\"output\":\"%s\","
            "\"submitted\":%ld,\"finished\":%ld}",
            (i > 0) ? "," : "",
            jobs[i].id, jobs[i].from_ip, jobs[i].exec_ip,
            jobs[i].status, esc,
            (long)jobs[i].submitted, (long)jobs[i].finished);
    }
    pthread_mutex_unlock(&jobs_mutex);
    pos += snprintf(json+pos, sizeof(json)-pos, "]}");

    char resp[16384+256];
    int rlen = snprintf(resp, sizeof(resp),
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
        "Access-Control-Allow-Origin: *\r\n"
        "Content-Length: %d\r\nConnection: close\r\n\r\n%s", pos, json);
    send(fd, resp, rlen, 0);
}

static void *handle_http(void *arg) {
    int fd = *(int *)arg; free(arg);

    char req[2048] = {0};
    recv(fd, req, sizeof(req)-1, 0);

    if (strstr(req, "GET /api/status")) {
        send_json_status(fd);
    } else {
        int hlen = strlen(dashboard_html);
        char hdr[256];
        int hl = snprintf(hdr, sizeof(hdr),
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n"
            "Content-Length: %d\r\nConnection: close\r\n\r\n", hlen);
        send(fd, hdr, hl, 0);
        send(fd, dashboard_html, hlen, 0);
    }
    close(fd);
    return NULL;
}

static void *http_server_thread(void *arg) {
    (void)arg;
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    int reuse = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    struct sockaddr_in addr = {0};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(HTTP_PORT);
    addr.sin_addr.s_addr = INADDR_ANY;
    bind(srv, (struct sockaddr *)&addr, sizeof(addr));
    listen(srv, 16);
    while (1) {
        int *cfd = malloc(sizeof(int));
        *cfd = accept(srv, NULL, NULL);
        if (*cfd < 0) { free(cfd); continue; }
        pthread_t t;
        pthread_create(&t, NULL, handle_http, cfd);
        pthread_detach(t);
    }
    return NULL;
}

/* ─── TCP server thread ──────────────────────────────────── */
static void *tcp_server_thread(void *arg) {
    (void)arg;
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    int reuse = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    struct sockaddr_in addr = {0};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(TCP_PORT);
    addr.sin_addr.s_addr = INADDR_ANY;
    bind(srv, (struct sockaddr *)&addr, sizeof(addr));
    listen(srv, 16);
    printf("[SERVER] TCP listening on port %d\n", TCP_PORT);
    while (1) {
        struct sockaddr_in cli = {0}; socklen_t clen = sizeof(cli);
        int cfd = accept(srv, (struct sockaddr *)&cli, &clen);
        if (cfd < 0) continue;
        ConnArg *ca = malloc(sizeof(ConnArg));
        ca->fd = cfd;
        strncpy(ca->ip, inet_ntoa(cli.sin_addr), INET_ADDRSTRLEN - 1);
        pthread_t t;
        pthread_create(&t, NULL, handle_tcp, ca);
        pthread_detach(t);
    }
    return NULL;
}

/* ─── Main ───────────────────────────────────────────────── */
int main(void) {
    get_my_ip();
    printf("[SERVER] My IP: %s  Hostname: %s\n", my_ip, my_hostname);
    printf("[SERVER] Dashboard: http://%s:%d\n", my_ip, HTTP_PORT);

    pthread_t t1, t2, t3;
    pthread_create(&t1, NULL, udp_thread,        NULL);
    pthread_create(&t2, NULL, tcp_server_thread, NULL);
    pthread_create(&t3, NULL, http_server_thread, NULL);
    pthread_detach(t1); pthread_detach(t2); pthread_detach(t3);

    /* keep main alive */
    while (1) sleep(60);
    return 0;
}
