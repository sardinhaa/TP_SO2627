#include "central.h"
#include "console.h"
#include "common.h"
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <sys/wait.h>
#include <pthread.h>
#include "core.h"

static int pipe_ct[2];
static int pipe_tc[2];
static pid_t tarifador_pid = -1;

int tarifador_iniciar(const char *bindir) {
    int pipe_err[2];   // so serve para o filho dizer ao pai que o exec falhou

    if (pipe(pipe_ct) == -1 || pipe(pipe_tc) == -1 || pipe(pipe_err) == -1) return -1;
    fcntl(pipe_err[1], F_SETFD, FD_CLOEXEC);   // fecha sozinho se o exec correr bem 

    if ((tarifador_pid = fork()) == -1) return -1;

    if (tarifador_pid == 0) {
        dup2(pipe_ct[0], STDIN_FILENO);
        dup2(pipe_tc[1], STDOUT_FILENO);

        close(pipe_ct[0]); close(pipe_ct[1]);
        close(pipe_tc[0]); close(pipe_tc[1]);
        close(pipe_err[0]);

        char path[512];
        snprintf(path, sizeof(path), "%s/tarifador", bindir);
        execl(path, "tarifador", NULL);

        int e = errno;                          // exec falhou 
        if (write(pipe_err[1], &e, sizeof e) < 0) { }
        _exit(1);
    }

    close(pipe_ct[0]);
    close(pipe_tc[1]);
    close(pipe_err[1]);

    // Le ate EOF: EOF sem dados = exec bem sucedido; dados = errno do filho
    int e = 0;
    ssize_t n;
    do n = read(pipe_err[0], &e, sizeof e); while (n == -1 && errno == EINTR);
    close(pipe_err[0]);

    if (n == (ssize_t)sizeof e) {
        fprintf(stderr, "Nao foi possivel executar '%s/tarifador': %s\n", bindir, strerror(e));
        close(pipe_ct[1]);
        close(pipe_tc[0]);
        waitpid(tarifador_pid, NULL, 0);        //sem processos pendurados
        tarifador_pid = -1;
        return -1;
    }
    return 0;
}

static pthread_mutex_t g_tmtx = PTHREAD_MUTEX_INITIALIZER;

// Chamado pela consola e pela thread do pipe: um pedido de cada vez ao tarifador
static int tarifador_pedir(const char *origem, const char *destino, double peso, double *km, double *eur);
int tarifador_calcular(const char *origem, const char *destino, double peso, double *km, double *eur) {
    pthread_mutex_lock(&g_tmtx);
    int r = tarifador_pedir(origem, destino, peso, km, eur);
    pthread_mutex_unlock(&g_tmtx);
    return r;
}

static int tarifador_pedir(const char *origem, const char *destino, double peso, double *km, double *eur) {
    char buf[256];
    int n = snprintf(buf, sizeof(buf), "%s %s %.2f\n", origem, destino, peso);
    if (write(pipe_ct[1], buf, n) != n) return -1;

    int i = 0;
    char c;
    while (read(pipe_tc[0], &c, 1) > 0 && c != '\n') {
        if (i < (int)sizeof(buf) - 1) buf[i++] = c;
    }
    buf[i] = '\0';

    return (sscanf(buf, "%lf %lf", km, eur) == 2) ? 0 : -1;
}

void tarifador_encerrar(void) {
    if (tarifador_pid > 0) {
        close(pipe_ct[1]);
        close(pipe_tc[0]);
        waitpid(tarifador_pid, NULL, 0);
        tarifador_pid = -1;
    }
}

static void uso(const char *prog) {
    fprintf(stderr, "Uso: %s [-p segundos] [-m numero]\n", prog);
}

static int inteiro_positivo(const char *s, int *out) {
    char *fim;
    long v = strtol(s, &fim, 10);
    if (*s == '\0' || *fim != '\0' || v <= 0 || v > 1000000) return -1;
    *out = (int)v;
    return 0;
}

static int config_obter(CentralConfig *c, int argc, char *argv[]) {
    char *e;

    c->max_estafetas   = DEFAULT_MAXESTAFETAS;
    c->prazo_aceitacao = DEFAULT_PRAZOACEITA;
    snprintf(c->bindir, sizeof(c->bindir), "%s", DEFAULT_BINDIR);

    if ((e = getenv("BINDIR")) != NULL)
        snprintf(c->bindir, sizeof(c->bindir), "%s", e);
    if ((e = getenv(ENV_CENTRAL_PIPE)) == NULL || *e == '\0' || strlen(e) >= sizeof(c->central_pipe)) {
        fprintf(stderr, "Variavel de ambiente %s em falta ou invalida.\n", ENV_CENTRAL_PIPE);
        return -1;
    }
    snprintf(c->central_pipe, sizeof(c->central_pipe), "%s", e);
    if ((e = getenv("MAXESTAFETAS")) != NULL && inteiro_positivo(e, &c->max_estafetas) == -1) {
        fprintf(stderr, "MAXESTAFETAS invalido: '%s'\n", e);
        return -1;
    }
    if ((e = getenv("PRAZOACEITA")) != NULL && inteiro_positivo(e, &c->prazo_aceitacao) == -1) {
        fprintf(stderr, "PRAZOACEITA invalido: '%s'\n", e);
        return -1;
    }

    for (int i = 1; i < argc; i++) {
        int *dest = NULL;
        if (strcmp(argv[i], "-p") == 0)      dest = &c->prazo_aceitacao;
        else if (strcmp(argv[i], "-m") == 0) dest = &c->max_estafetas;
        else { uso(argv[0]); return -1; }

        if (i + 1 >= argc || inteiro_positivo(argv[++i], dest) == -1) {
            fprintf(stderr, "Valor invalido para %s\n", argv[i - 1]);
            uso(argv[0]);
            return -1;
        }
    }

    if (c->max_estafetas > LIMIT_MAXESTAFETAS) {
        printf("MAXESTAFETAS limitado a %d.\n", LIMIT_MAXESTAFETAS);
        c->max_estafetas = LIMIT_MAXESTAFETAS;
    }
    return 0;
}

static int obter_instancia(void) {
    int fd = open(LOCK_FILE, O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (fd == -1) {
        int rfd = open(LOCK_FILE, O_RDONLY);
        if (rfd != -1) {
            pid_t dono = 0;
            char b[32];
            int n = read(rfd, b, sizeof(b) - 1);
            close(rfd);
            if (n > 0) {
                b[n] = '\0';
                dono = atoi(b);
            }
            if (dono <= 0 || kill(dono, 0) == 0)
                return 1;

            unlink(LOCK_FILE);
            fd = open(LOCK_FILE, O_WRONLY | O_CREAT | O_EXCL, 0600);
        }
    }
    if (fd == -1) { perror("open lock"); return -1; }

    char b[32];
    int n = snprintf(b, sizeof(b), "%d\n", (int)getpid());
    if (write(fd, b, n) != n) perror("write lock");
    close(fd);
    return 0;
}

static volatile sig_atomic_t g_fim = 0;
static void on_sigint(int s) { (void)s; g_fim = 1; }

static int ler_linha(char *buf, int tam) {
    int n = 0, cortada = 0;
    char c;
    for (;;) {
        ssize_t r = read(STDIN_FILENO, &c, 1);
        if (r <= 0) return (int)r;
        if (c == '\n') break;
        if (n < tam - 1) buf[n++] = c; else cortada = 1;
    }
    buf[n] = '\0';
    return cortada ? 2 : 1;
}

int main(int argc, char *argv[]) {
    CentralConfig cfg;
    char linha[256];
    int executando = 1;

    struct sigaction sa = {0};
    sa.sa_handler = on_sigint;           // sem SA_RESTART: interrompe o read da consola
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
//verificacoes
    int inst = obter_instancia();
    if (inst != 0) {
        if (inst == 1) fprintf(stderr, "central Ja em execucao.\n");
        return 1;
    }

    if (config_obter(&cfg, argc, argv) == -1) {
        unlink(LOCK_FILE);
        return 1;
    }

    if (tarifador_iniciar(cfg.bindir) == -1) {
        fprintf(stderr, " Falha ao lancar o tarifador.\n");
        unlink(LOCK_FILE);
        return 1;
    }

    if (core_iniciar(&cfg) == -1) {      // cria o named pipe e as threads
        tarifador_encerrar();
        unlink(LOCK_FILE);
        return 1;
    }
//fim verificacoes
    printf("Pronta. MAXESTAFETAS=%d PRAZOACEITA=%ds BINDIR=%s CENTRAL_PIPE=%s\n",
           cfg.max_estafetas, cfg.prazo_aceitacao, cfg.bindir, cfg.central_pipe);

    while (executando && !g_fim) {
        printf("admin> ");
        fflush(stdout);
        int r = ler_linha(linha, sizeof(linha));
        if (r <= 0) break;
        if (r == 2) { printf(" linha demasiado longa.\n"); continue; }

        core_sem_prompt(1);              // o prompt e impresso por este ciclo
        console_executar(linha, &executando);
        core_sem_prompt(0);
    }

    printf("\nA encerrar...\n");
    core_encerrar();                     // avisa estafetas, junta threads, remove o pipe
    tarifador_encerrar();
    unlink(LOCK_FILE);
    return 0;
}
