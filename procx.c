#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <semaphore.h>
#include <time.h>

#define SHM_NAME "/procx_shm"
#define SEM_NAME "/procx_sem"

#define MQ_KEY_FILE "/tmp/procx_mq"   // ftok needs a real file
#define MQ_PROJ_ID  0x50              // 'P'

#define MAX_PROCESSES 50
#define MAX_CLIENTS   32
#define CMD_MAX       256

typedef enum { MODE_ATTACHED = 0, MODE_DETACHED = 1 } ProcessMode;
typedef enum { STATUS_RUNNING = 0, STATUS_TERMINATED = 1 } ProcessStatus;

typedef struct {
    pid_t pid;                 // Process ID
    pid_t owner_pid;           // PID of the owner instance
    char command[CMD_MAX];     // Command to execute (as entered)
    ProcessMode mode;          // Attached (0) or Detached (1)
    ProcessStatus status;      // Running (0) or Terminated (1)
    time_t start_time;         // Starting time
    int is_active;             // Active (1) or not Active (0)
} ProcessInfo;

typedef struct {
    ProcessInfo processes[MAX_PROCESSES];
    int process_count;

    // Extension for reliable "broadcast" messaging:
    pid_t clients[MAX_CLIENTS];
    int client_count;
} SharedData;

// SysV message (note: msg_type is required as the first field)
typedef struct {
    long msg_type;     // receiver PID
    int command;       // 1=START, 2=TERMINATE
    pid_t sender_pid;  // sender instance PID
    pid_t target_pid;  // process PID (started/terminated)
} Message;

enum { CMD_START = 1, CMD_TERMINATE = 2 };

static volatile sig_atomic_t g_running = 1;

static int shm_fd = -1;
static SharedData *g_shm = NULL;
static sem_t *g_sem = SEM_FAILED;
static int g_mqid = -1;

static pthread_t th_monitor;
static pthread_t th_ipc;

static void on_signal(int sig) {
    (void)sig;
    g_running = 0;
}

static void die(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static void lock_shm(void) {
    if (sem_wait(g_sem) == -1) die("sem_wait");
}

static void unlock_shm(void) {
    if (sem_post(g_sem) == -1) die("sem_post");
}

static void ensure_mq_key_file(void) {
    int fd = open(MQ_KEY_FILE, O_CREAT | O_RDWR, 0666);
    if (fd == -1) die("open MQ_KEY_FILE");
    close(fd);
}

static void ipc_init(void) {
    // Semaphore
    g_sem = sem_open(SEM_NAME, O_CREAT, 0666, 1);
    if (g_sem == SEM_FAILED) die("sem_open");

    // Shared memory
    shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1) die("shm_open");

    struct stat st;
    if (fstat(shm_fd, &st) == -1) die("fstat");

    if ((size_t)st.st_size < sizeof(SharedData)) {
        if (ftruncate(shm_fd, sizeof(SharedData)) == -1) die("ftruncate");
    }

    g_shm = mmap(NULL, sizeof(SharedData), PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (g_shm == MAP_FAILED) die("mmap");

    // If this is a fresh segment, it might contain garbage; do a light sanity init.
    // We only zero it if it looks uninitialized.
    lock_shm();
    if (g_shm->process_count < 0 || g_shm->process_count > MAX_PROCESSES ||
        g_shm->client_count  < 0 || g_shm->client_count  > MAX_CLIENTS) {
        memset(g_shm, 0, sizeof(SharedData));
    }
    unlock_shm();

    // Message queue (SysV)
    ensure_mq_key_file();
    key_t key = ftok(MQ_KEY_FILE, MQ_PROJ_ID);
    if (key == -1) die("ftok");

    g_mqid = msgget(key, IPC_CREAT | 0666);
    if (g_mqid == -1) die("msgget");
}

static void register_client(pid_t me) {
    lock_shm();
    // Avoid duplicates
    for (int i = 0; i < g_shm->client_count; i++) {
        if (g_shm->clients[i] == me) {
            unlock_shm();
            return;
        }
    }
    if (g_shm->client_count < MAX_CLIENTS) {
        g_shm->clients[g_shm->client_count++] = me;
    }
    unlock_shm();
}

static void unregister_client(pid_t me) {
    lock_shm();
    for (int i = 0; i < g_shm->client_count; i++) {
        if (g_shm->clients[i] == me) {
            g_shm->clients[i] = g_shm->clients[g_shm->client_count - 1];
            g_shm->client_count--;
            break;
        }
    }
    unlock_shm();
}

static void broadcast_msg(int cmd, pid_t sender, pid_t target_pid) {
    // Copy client list under lock, then send without holding the lock
    pid_t clients[MAX_CLIENTS];
    int n = 0;

    lock_shm();
    n = g_shm->client_count;
    if (n > MAX_CLIENTS) n = MAX_CLIENTS;
    for (int i = 0; i < n; i++) clients[i] = g_shm->clients[i];
    unlock_shm();

    for (int i = 0; i < n; i++) {
        Message m;
        m.msg_type = (long)clients[i];   // receiver PID
        m.command = cmd;
        m.sender_pid = sender;
        m.target_pid = target_pid;

        if (msgsnd(g_mqid, &m, sizeof(Message) - sizeof(long), IPC_NOWAIT) == -1) {
            // Non-fatal: receiver may have died, queue may be full, etc.
        }
    }
}

static int add_process(pid_t pid, pid_t owner, const char *cmd, ProcessMode mode) {
    int added = 0;
    lock_shm();

    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (!g_shm->processes[i].is_active) {
            g_shm->processes[i].pid = pid;
            g_shm->processes[i].owner_pid = owner;
            strncpy(g_shm->processes[i].command, cmd, CMD_MAX - 1);
            g_shm->processes[i].command[CMD_MAX - 1] = '\0';
            g_shm->processes[i].mode = mode;
            g_shm->processes[i].status = STATUS_RUNNING;
            g_shm->processes[i].start_time = time(NULL);
            g_shm->processes[i].is_active = 1;
            g_shm->process_count++;
            added = 1;
            break;
        }
    }

    unlock_shm();
    return added;
}

static void remove_process(pid_t pid) {
    lock_shm();
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (g_shm->processes[i].is_active && g_shm->processes[i].pid == pid) {
            g_shm->processes[i].is_active = 0;
            g_shm->process_count--;
            break;
        }
    }
    unlock_shm();
}

static void kill_attached_owned_by_me(pid_t me) {
    lock_shm();
    for (int i = 0; i < MAX_PROCESSES; i++) {
        ProcessInfo *p = &g_shm->processes[i];
        if (p->is_active && p->owner_pid == me && p->mode == MODE_ATTACHED) {
            kill(p->pid, SIGTERM);
        }
    }
    unlock_shm();
}

static char **parse_argv(const char *cmdline, int *argc_out) {
    // Basic whitespace split (keeps it simple for the assignment)
    char *buf = strdup(cmdline);
    if (!buf) return NULL;

    int cap = 16, argc = 0;
    char **argv = calloc(cap, sizeof(char*));
    if (!argv) { free(buf); return NULL; }

    char *saveptr = NULL;
    char *tok = strtok_r(buf, " \t\r\n", &saveptr);
    while (tok) {
        if (argc + 1 >= cap) {
            cap *= 2;
            char **tmp = realloc(argv, cap * sizeof(char*));
            if (!tmp) { free(argv); free(buf); return NULL; }
            argv = tmp;
        }
        argv[argc++] = strdup(tok);
        tok = strtok_r(NULL, " \t\r\n", &saveptr);
    }
    argv[argc] = NULL;

    free(buf);
    if (argc_out) *argc_out = argc;
    return argv;
}

static void free_argv(char **argv) {
    if (!argv) return;
    for (int i = 0; argv[i]; i++) free(argv[i]);
    free(argv);
}

static void run_program(void) {
    char cmdline[CMD_MAX];
    printf("Enter the command to run: ");
    fflush(stdout);

    if (!fgets(cmdline, sizeof(cmdline), stdin)) return;
    // trim
    cmdline[strcspn(cmdline, "\n")] = 0;
    if (strlen(cmdline) == 0) {
        printf("[ERROR] Empty command.\n");
        return;
    }

    int mode_in = 0;
    printf("Choose running mode (0: Attached, 1: Detached): ");
    fflush(stdout);
    if (scanf("%d", &mode_in) != 1) {
        while (getchar() != '\n') {}
        printf("[ERROR] Invalid input.\n");
        return;
    }
    while (getchar() != '\n') {} // consume newline
    ProcessMode mode = (mode_in == 1) ? MODE_DETACHED : MODE_ATTACHED;

    int argc = 0;
    char **argv = parse_argv(cmdline, &argc);
    if (!argv || argc == 0) {
        printf("[ERROR] Failed to parse command.\n");
        free_argv(argv);
        return;
    }

    pid_t child = fork();
    if (child < 0) {
        perror("fork");
        free_argv(argv);
        return;
    }

    if (child == 0) {
        // Child
        if (mode == MODE_DETACHED) {
            if (setsid() == -1) {
                // Not fatal for demo, but expected by spec
            }
            // Optional: detach stdio
            int devnull = open("/dev/null", O_RDWR);
            if (devnull != -1) {
                dup2(devnull, STDIN_FILENO);
                dup2(devnull, STDOUT_FILENO);
                dup2(devnull, STDERR_FILENO);
                if (devnull > 2) close(devnull);
            }
        }

        execvp(argv[0], argv);
        // If execvp returns, it failed
        perror("execvp");
        _exit(127);
    }

    // Parent
    if (!add_process(child, getpid(), cmdline, mode)) {
        printf("[WARN] Process table full. (max %d)\n", MAX_PROCESSES);
    } else {
        printf("[SUCCESS] Process started: PID %d\n", child);
        broadcast_msg(CMD_START, getpid(), child);
    }

    free_argv(argv);
}

static void list_programs(void) {
    lock_shm();

    printf("╔═══════════════════════════════════════════════════════════════╗\n");
    printf("║ RUNNING PROGRAMS                                              ║\n");
    printf("╠═══════════════════════════════════════════════════════════════╣\n");
    printf("║ PID     │ Command                    │ Mode     │ Owner   │ Time  ║\n");
    printf("╠═══════════════════════════════════════════════════════════════╣\n");

    int total = 0;
    time_t now = time(NULL);

    for (int i = 0; i < MAX_PROCESSES; i++) {
        ProcessInfo *p = &g_shm->processes[i];
        if (!p->is_active) continue;

        long elapsed = (long)difftime(now, p->start_time);
        const char *mode_s = (p->mode == MODE_DETACHED) ? "Detached" : "Attached";

        // Truncate command for display
        char cmd_show[25];
        snprintf(cmd_show, sizeof(cmd_show), "%-.24s", p->command);

        printf("║ %-6d │ %-24s │ %-8s │ %-7d │ %-4lds ║\n",
               p->pid, cmd_show, mode_s, p->owner_pid, elapsed);
        total++;
    }

    printf("╚═══════════════════════════════════════════════════════════════╝\n");
    printf("Total: %d processes\n", total);

    unlock_shm();
}

static void terminate_program(void) {
    pid_t pid;
    printf("Process PID to terminate: ");
    fflush(stdout);

    if (scanf("%d", &pid) != 1) {
        while (getchar() != '\n') {}
        printf("[ERROR] Invalid PID.\n");
        return;
    }
    while (getchar() != '\n') {}

    if (kill(pid, SIGTERM) == -1) {
        printf("[ERROR] kill(SIGTERM) failed for PID %d: %s\n", pid, strerror(errno));
        // Still remove from table? Spec says remove, but better be honest:
        // We'll remove only if it exists in our table (best effort).
    } else {
        printf("[INFO] Signal SIGTERM sent to Process %d\n", pid);
    }

    remove_process(pid);
    broadcast_msg(CMD_TERMINATE, getpid(), pid);
}

static void *monitor_thread(void *arg) {
    (void)arg;
    pid_t me = getpid();

    while (g_running) {
        // Scan list and detect terminated processes
        pid_t to_remove[MAX_PROCESSES];
        int n_remove = 0;

        lock_shm();
        for (int i = 0; i < MAX_PROCESSES; i++) {
            ProcessInfo *p = &g_shm->processes[i];
            if (!p->is_active) continue;

            int dead = 0;

            // If I'm the owner, use waitpid(WNOHANG) to reap and detect termination.
            if (p->owner_pid == me) {
                int st = 0;
                pid_t r = waitpid(p->pid, &st, WNOHANG);
                if (r == p->pid) {
                    dead = 1;
                } else if (r == -1 && errno == ECHILD) {
                    // Fallback if not a child anymore
                    if (kill(p->pid, 0) == -1 && errno == ESRCH) dead = 1;
                }
            } else {
                // Not my child; existence check
                if (kill(p->pid, 0) == -1 && errno == ESRCH) dead = 1;
            }

            if (dead) {
                to_remove[n_remove++] = p->pid;
            }
        }
        unlock_shm();

        for (int i = 0; i < n_remove; i++) {
            pid_t pid = to_remove[i];
            printf("[MONITOR] Process %d was terminated\n", pid);
            remove_process(pid);
            broadcast_msg(CMD_TERMINATE, me, pid);
        }

        // Sleep 2 seconds
        for (int i = 0; i < 20 && g_running; i++) usleep(100000); // 2.0s total
    }

    return NULL;
}

static void *ipc_listener_thread(void *arg) {
    (void)arg;
    pid_t me = getpid();

    while (g_running) {
        Message m;
        ssize_t r = msgrcv(g_mqid, &m, sizeof(Message) - sizeof(long), (long)me, IPC_NOWAIT);
        if (r >= 0) {
            if (m.sender_pid == me) continue; // skip own messages

            if (m.command == CMD_START) {
                printf("[IPC] New process started: PID %d\n", m.target_pid);
            } else if (m.command == CMD_TERMINATE) {
                printf("[IPC] Process terminated: PID %d\n", m.target_pid);
            }
        } else {
            if (errno != ENOMSG) {
                // non-fatal
            }
            usleep(200000); // 200ms
        }
    }
    return NULL;
}

static void print_menu(void) {
    printf("╔════════════════════════════════════╗\n");
    printf("║ ProcX v1.0                         ║\n");
    printf("╠════════════════════════════════════╣\n");
    printf("║ 1. Run a new program               ║\n");
    printf("║ 2. List running programs           ║\n");
    printf("║ 3. Terminate a program             ║\n");
    printf("║ 0. Exit                            ║\n");
    printf("╚════════════════════════════════════╝\n");
}

static void cleanup(void) {
    pid_t me = getpid();

    // Kill attached processes owned by me (best effort)
    kill_attached_owned_by_me(me);

    unregister_client(me);

    // Close resources
    if (g_shm && g_shm != MAP_FAILED) munmap(g_shm, sizeof(SharedData));
    if (shm_fd != -1) close(shm_fd);
    if (g_sem != SEM_FAILED) sem_close(g_sem);

    // We don't IPC_RMID the queue / unlink shm/sem here because other instances may still be running.
}

int main(void) {
    // Signals
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP,  &sa, NULL);

    ipc_init();
    register_client(getpid());

    // Threads (Monitor + IPC listener)
    if (pthread_create(&th_monitor, NULL, monitor_thread, NULL) != 0) die("pthread_create monitor");
    if (pthread_create(&th_ipc, NULL, ipc_listener_thread, NULL) != 0) die("pthread_create ipc");

    while (g_running) {
        print_menu();
        printf("Your choice: ");
        fflush(stdout);

        int choice;
        if (scanf("%d", &choice) != 1) {
            while (getchar() != '\n') {}
            continue;
        }
        while (getchar() != '\n') {}

        switch (choice) {
            case 1: run_program(); break;
            case 2: list_programs(); break;
            case 3: terminate_program(); break;
            case 0: g_running = 0; break;
            default: printf("[ERROR] Invalid choice.\n"); break;
        }
    }

    // Join threads
    pthread_join(th_monitor, NULL);
    pthread_join(th_ipc, NULL);

    cleanup();
    return 0;
}

