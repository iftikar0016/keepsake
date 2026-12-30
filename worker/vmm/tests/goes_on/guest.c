// The only program of the machine that tests/goes_on.rs saves, throws away and has go on, again and again: it checks itself
// all the time and says so on its console and over vsock. Every number it says it counted up before it said it.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <arpa/inet.h>
#include <linux/vm_sockets.h>
#include <net/if.h>
#include <netinet/in.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/ioctl.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/mount.h>
#include <sys/reboot.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <termios.h>
#include <time.h>
#include <unistd.h>

enum { MEMORY, TIMER, FLOATS, CALLS, DISK, DISKS_TOO, SOCKET, WORKERS };
static const char *names[] = {"memory", "timer", "floats", "calls", "disk", "disk2", "socket"};
enum { PAIRS = 8 };
struct shared { _Atomic uint64_t done[WORKERS], pairs[PAIRS][2]; _Atomic uint64_t said; _Atomic int broken, told, filled; char what[200]; };
static struct shared *shared;
static int console;

// Each line ends with the sum of what comes before it.
static void say(const char *format, ...) {
    char line[512];
    va_list rest;
    va_start(rest, format);
    int length = vsnprintf(line, 400, format, rest);
    va_end(rest);
    unsigned sum = 0;
    for (int i = 0; i < length; i++) sum = sum * 31 + (unsigned char)line[i];
    length += sprintf(line + length, "#%x\n", sum);
    if (write(console, line, length) != length) _exit(9);
}

static void broken(const char *what, uint64_t a, uint64_t b) {
    // Said with every beat from now on: whoever listens may miss one.
    if (!shared->broken++) {
        snprintf(shared->what, sizeof shared->what, "broken %s %llx %llx errno %d", what, (long long)a, (long long)b, errno);
        shared->told = 1;
    }
    for (;;) pause();
}

static uint64_t mix(uint64_t x) {
    x ^= x >> 31; x *= 0x7fb5d329728ea185ull; x ^= x >> 27; x *= 0x81dadef4bc2dd44dull;
    return x ^ x >> 33;
}

static void memory(void) {
    size_t words = (4 << 20) / 8;
    uint64_t *place = mmap(0, words * 8, 3, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    for (size_t i = 0; i < words; i++) place[i] = mix(i);
    for (uint64_t turn = 0;; turn++) {
        for (size_t i = 0; i < words; i++) {
            if (place[i] != mix(turn * words + i)) broken("memory", i, turn);
            place[i] = mix((turn + 1) * words + i);
        }
        shared->done[MEMORY]++;
    }
}

static uint64_t now(void) {
    struct timespec time;
    clock_gettime(CLOCK_MONOTONIC, &time);
    return time.tv_sec * 1000000000ull + time.tv_nsec;
}

static void timer(void) {
    for (uint64_t last = now();;) {
        struct timespec wait = {0, 300000};
        if (nanosleep(&wait, 0)) broken("sleep", 0, 0);
        uint64_t then = now();
        if (then < last + 300000) broken("timer", last, then);
        last = then;
        shared->done[TIMER]++;
    }
}

typedef double four __attribute__((vector_size(32)));
static __attribute__((noinline)) four floats_once(uint64_t seed) {
    four x = {seed, seed + 1.5, seed + 2.25, seed + 3.125}, y = {1, 2, 3, 4}, z = {5, 6, 7, 8};
    for (int i = 0; i < 20000; i++) {
        x = x * 0.999 + y; y = y * 0.998 + z * 1e-3; z = z * 1.0001 - x * 1e-6;
        __asm__ volatile("" : "+x"(x), "+x"(y), "+x"(z));
    }
    return x + y + z;
}

static void floats(void) {
    four want[8];
    for (int i = 0; i < 8; i++) want[i] = floats_once(i);
    for (uint64_t turn = 0;; turn++) {
        four got = floats_once(turn % 8);
        if (memcmp(&got, &want[turn % 8], sizeof got)) broken("floats", turn, 0);
        shared->done[FLOATS]++;
    }
}

static void calls(void) {
    int there[2], back[2];
    if (pipe(there) || pipe(back)) broken("pipe", 0, 0);
    if (!fork()) {
        uint64_t count;
        while (read(there[0], &count, 8) == 8) {
            count = mix(count);
            if (write(back[1], &count, 8) != 8) break;
        }
        broken("echo", 0, 0);
    }
    for (uint64_t count = 0;; count++) {
        uint64_t got;
        if (write(there[1], &count, 8) != 8 || read(back[0], &got, 8) != 8 || got != mix(count)) broken("calls", count, got);
        shared->done[CALLS]++;
    }
}

#define BLOCKS 256
#define WORDS 512
static void disk(int which) {
    int file = open("/dev/vda", O_RDWR | O_DIRECT);
    if (file < 0) broken("open", 0, 0);
    uint64_t want[BLOCKS] = {0}, *buffer = aligned_alloc(4096, 4096), seed = which + 1;
    for (uint64_t turn = 1;; turn++) {
        seed = mix(seed + turn);
        uint64_t to = turn <= BLOCKS ? turn - 1 : seed % BLOCKS, from = (seed >> 20) % (turn < BLOCKS ? turn : BLOCKS);
        for (int i = 0; i < WORDS; i++) buffer[i] = mix(turn * WORDS + i);
        if (pwrite(file, buffer, 4096, ((uint64_t)which * BLOCKS + to) * 4096) != 4096) broken("write", to, turn);
        want[to] = turn;
        if (pread(file, buffer, 4096, ((uint64_t)which * BLOCKS + from) * 4096) != 4096) broken("read", from, turn);
        for (int i = 0; i < WORDS; i++) {
            if (buffer[i] == mix(want[from] * WORDS + i)) continue;
            // Said with it: of which turn it is instead.
            uint64_t is = turn;
            while (is && buffer[i] != mix(is * WORDS + i)) is--;
            errno = is;
            broken("disk", (uint64_t)which << 32 | from << 16 | i, want[from]);
        }
        shared->done[DISK + which]++;
    }
}

static void talk(void) {
    int listener = socket(AF_VSOCK, SOCK_STREAM, 0);
    struct sockaddr_vm at = {.svm_family = AF_VSOCK, .svm_port = 7000, .svm_cid = VMADDR_CID_ANY};
    if (listener < 0 || bind(listener, (void *)&at, sizeof at) || listen(listener, 8)) broken("listen", 0, 0);
    for (;;) {
        int with = accept(listener, 0, 0);
        if (with < 0) continue;
        for (;;) {
            uint64_t count = ++shared->done[SOCKET];
            if (send(with, &count, 8, MSG_NOSIGNAL) != 8) break;
            usleep(300);
        }
        close(with);
    }
}

// Where there is a net: answers each number it is sent over a connection with the sum of all it was sent there.
static void sums(void) {
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    struct ifreq net = {.ifr_name = "eth0"};
    struct sockaddr_in *at = (void *)&net.ifr_addr;
    *at = (struct sockaddr_in){.sin_family = AF_INET, .sin_addr.s_addr = inet_addr("10.98.0.2")};
    if (ioctl(listener, SIOCSIFADDR, &net)) return;
    at->sin_addr.s_addr = inet_addr("255.255.255.0");
    ioctl(listener, SIOCSIFNETMASK, &net);
    net.ifr_flags = IFF_UP | IFF_RUNNING;
    if (ioctl(listener, SIOCSIFFLAGS, &net)) broken("net", 0, 0);
    struct sockaddr_in any = {.sin_family = AF_INET, .sin_port = htons(7000)};
    if (bind(listener, (void *)&any, sizeof any) || listen(listener, 8)) broken("port", 0, 0);
    for (;;) {
        int with = accept(listener, 0, 0);
        uint64_t sum = 0, number;
        while (recv(with, &number, 8, MSG_WAITALL) == 8) {
            sum += number;
            if (send(with, &sum, 8, MSG_NOSIGNAL) != 8) break;
        }
        close(with);
    }
}

// "fill=N" on the kernel's command line: N MiB that are not zeros, a page of which is looked at now and then.
static void fill(void) {
    char line[1024] = {0};
    int file = open("/proc/cmdline", O_RDONLY);
    if (read(file, line, sizeof line - 1) < 0) broken("cmdline", 0, 0);
    char *asked = strstr(line, "fill=");
    size_t pages = asked ? strtoul(asked + 5, 0, 10) << 8 : 0;
    if (!pages) return;
    uint64_t *place = mmap(0, pages * 4096, 3, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (place == MAP_FAILED) broken("fill", pages, 0);
    for (size_t page = 0; page < pages; page++)
        for (int i = 0; i < 512; i += 8) place[page * 512 + i] = mix(page * 512 + i);
    shared->filled = 1;
    for (uint64_t turn = 0;; turn++) {
        size_t page = mix(turn) % pages;
        for (int i = 0; i < 512; i += 8)
            if (place[page * 512 + i] != mix(page * 512 + i)) broken("filled", page, i);
        if (turn % 64 == 0) usleep(1000);
    }
}

// "packs" on the kernel's command line: now and then much changes at once that takes little room once it is packed.
static void packs(void) {
    char line[1024] = {0};
    int file = open("/proc/cmdline", O_RDONLY);
    if (read(file, line, sizeof line - 1) < 0) broken("cmdline", 0, 0);
    if (!strstr(line, "packs")) return;
    size_t many = (2 << 20) / 8;
    uint64_t *place = mmap(0, many * 8, 3, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (place == MAP_FAILED) broken("words", many, 0);
    for (uint64_t turn = 0;; turn++) {
        for (size_t i = 0; i < many; i++) {
            if (turn && place[i] != turn * 1000003 + i / 32) broken("words", i, turn);
            place[i] = (turn + 1) * 1000003 + i / 32;
        }
        usleep(20000 + mix(turn) % 100000);
    }
}

// "pairs" on the kernel's command line: two programs on each processor that never sleep and go nowhere else. One of them, or
// what took its place for a moment, runs whenever the machine is saved.
static int pairs(void) {
    char line[1024] = {0};
    int file = open("/proc/cmdline", O_RDONLY);
    if (read(file, line, sizeof line - 1) < 0) broken("cmdline", 0, 0);
    close(file);
    if (!strstr(line, "pairs")) return 0;
    int processors = sysconf(_SC_NPROCESSORS_ONLN);
    if (processors > PAIRS) broken("processors", processors, 0);
    for (int which = 0; which < 2 * processors; which++) {
        if (fork()) continue;
        cpu_set_t on;
        CPU_ZERO(&on);
        CPU_SET(which / 2, &on);
        if (sched_setaffinity(0, sizeof on, &on)) broken("affinity", which, 0);
        for (uint64_t seed = 0;; seed++) {
            floats_once(seed);
            shared->pairs[which / 2][which % 2]++;
        }
    }
    return processors;
}

// The kernel goes on with the clock it began with.
static void same_clock(void) {
    static char first[32];
    char clock[32] = {0};
    int file = open("/sys/devices/system/clocksource/clocksource0/current_clocksource", O_RDONLY);
    if (file < 0 || read(file, clock, sizeof clock - 1) <= 0) broken("no clock", 0, 0);
    close(file);
    if (!*first) memcpy(first, clock, sizeof clock);
    if (memcmp(first, clock, sizeof clock)) broken("clock", *(uint64_t *)first, *(uint64_t *)clock);
}

int main(int count, char **words) {
    mkdir("/dev", 0755);
    mkdir("/proc", 0755);
    mount("devtmpfs", "/dev", "devtmpfs", 0, 0);
    mount("proc", "/proc", "proc", 0, 0);
    mkdir("/sys", 0755);
    mount("sysfs", "/sys", "sysfs", 0, 0);
    console = open("/dev/ttyS0", O_RDWR | O_NOCTTY);
    struct termios plain;
    if (console < 0 || tcgetattr(console, &plain)) return 1;
    plain.c_lflag &= ~(ECHO | ICANON);
    tcsetattr(console, TCSANOW, &plain);
    say("up");
    shared = mmap(0, 4096, 3, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    for (int worker = 0; worker < WORKERS; worker++) {
        if (fork()) continue;
        switch (worker) {
        case MEMORY: memory(); break;
        case TIMER: timer(); break;
        case FLOATS: floats(); break;
        case CALLS: calls(); break;
        case SOCKET: talk(); break;
        default: disk(worker - DISK);
        }
    }
    if (!fork()) {
        sums();
        return 0;
    }
    if (!fork()) {
        fill();
        return 0;
    }
    if (!fork()) {
        packs();
        return 0;
    }
    // Our own init beside it, where the test gave it one: it runs commands.
    if (!access("/bin/virtax-init", X_OK) && !fork()) {
        mkdir("/tmp", 01777);
        setenv("PATH", "/bin", 1);
        // The console is the test's: each line there has its sum.
        int log = open("/tmp/init.log", O_CREAT | O_WRONLY | O_APPEND, 0644);
        for (int at = 0; at < 3; at++) dup2(log, at);
        execl("/bin/virtax-init", "virtax-init", "--library", "library.so", "--assets", "/assets", (char *)0);
        broken("init", 0, 0);
    }
    int processors = pairs();
    fcntl(console, F_SETFL, O_NONBLOCK);
    for (;;) {
        char order;
        if (read(console, &order, 1) == 1 && order == 'r') reboot(RB_AUTOBOOT);
        if (order == 'o') reboot(RB_POWER_OFF);
        order = 0;
        uint64_t beat = ++shared->said;
        if (beat % 16 == 1) same_clock();
        if (shared->told) say("%s", shared->what);
        if (shared->filled && beat % 100 == 0) say("filled");
        uint64_t done[WORKERS];
        for (int worker = 0; worker < WORKERS; worker++) done[worker] = shared->done[worker];
        fcntl(console, F_SETFL, 0);
        struct timespec wall;
        clock_gettime(CLOCK_REALTIME, &wall);
        char paired[300] = {0};
        for (int at = 0; at < 2 * processors; at++)
            sprintf(paired + strlen(paired), " pair%d%c=%llu", at / 2, 'a' + at % 2, (long long)shared->pairs[at / 2][at % 2]);
        say("beat %llu wall=%llu %s=%llu %s=%llu %s=%llu %s=%llu %s=%llu %s=%llu %s=%llu%s", (long long)beat, (long long)wall.tv_sec, names[0], (long long)done[0],
            names[1], (long long)done[1], names[2], (long long)done[2], names[3], (long long)done[3], names[4], (long long)done[4],
            names[5], (long long)done[5], names[6], (long long)done[6], paired);
        fcntl(console, F_SETFL, O_NONBLOCK);
        // No faster: each byte takes the machine out to its monitor, and the processor that does it does nothing else.
        usleep(10000);
    }
}
