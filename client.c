#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/stat.h>

#define TCP_PORT   9090
#define SERVER_IP  "127.0.0.1"
#define BUF_SIZE   4096

static int compile(const char *src, const char *out) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "gcc -O2 -o %s %s 2>/dev/null", out, src);
    int ret = system(cmd);
    if (ret != 0) { fprintf(stderr, "Compilation failed.\n"); return -1; }
    return 0;
}

static long file_size(const char *path) {
    struct stat st;
    if (stat(path, &st) < 0) return -1;
    return st.st_size;
}

int main(int argc, char *argv[]) {
    const char *src = (argc > 1) ? argv[1] : "program.c";

    char exe_path[64] = "/tmp/client_job.elf";
    if (compile(src, exe_path) < 0) return 1;

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) { perror("socket"); return 1; }

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(TCP_PORT);
    inet_pton(AF_INET, SERVER_IP, &addr.sin_addr);

    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect"); return 1;
    }

    long fsize = file_size(exe_path);
    if (fsize < 0) { fprintf(stderr, "Cannot stat exe.\n"); return 1; }

    /* get real local IP */
    char real_ip[64] = "127.0.0.1";
    int tmp = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in tmp_addr = {0};
    tmp_addr.sin_family = AF_INET;
    tmp_addr.sin_port = htons(80);
    inet_pton(AF_INET, "8.8.8.8", &tmp_addr.sin_addr);
    if (connect(tmp, (struct sockaddr *)&tmp_addr, sizeof(tmp_addr)) == 0) {
        struct sockaddr_in local = {0};
        socklen_t len = sizeof(local);
        getsockname(tmp, (struct sockaddr *)&local, &len);
        inet_ntop(AF_INET, &local.sin_addr, real_ip, sizeof(real_ip));
    }
    close(tmp);

    char hdr[128];
    snprintf(hdr, sizeof(hdr), "JOB_SEND %ld %s\n", fsize, real_ip);
    send(sock, hdr, strlen(hdr), 0);

    FILE *f = fopen(exe_path, "rb");
    if (!f) { perror("fopen"); return 1; }
    char buf[BUF_SIZE];
    size_t n;
    while ((n = fread(buf, 1, sizeof(buf), f)) > 0)
        send(sock, buf, n, 0);
    fclose(f);

    shutdown(sock, SHUT_WR);

    while ((n = recv(sock, buf, sizeof(buf)-1, 0)) > 0) {
        buf[n] = '\0';
        printf("%s", buf);
    }

    close(sock);
    return 0;
}
