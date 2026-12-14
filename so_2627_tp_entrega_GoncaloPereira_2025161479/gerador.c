#define _GNU_SOURCE
#include "common.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <time.h>

static volatile sig_atomic_t g_fim = 0;
static void on_sigterm(int s) { (void)s; g_fim = 1; }

static const char *LOCAIS[] = {
    "restaurante_ze", "isec", "farmacia_lopes", "estadio", "hospital",
    "biblioteca", "mercado", "estacao", "padaria_sol", "ginasio",
    "escola_norte", "cafe_central"
};
#define N_LOCAIS (int)(sizeof LOCAIS / sizeof LOCAIS[0])

/* Le um inteiro >= 0 de uma variavel de ambiente (ou usa o valor por omissao) */
static int env_int(const char *nome, int omissao, int *out) {
    const char *v = getenv(nome);
    if (!v) { *out = omissao; return 0; }
    char *fim;
    long x = strtol(v, &fim, 10);
    if (*v == '\0' || *fim != '\0' || x < 0 || x > 100000) {
        fprintf(stderr, "%s invalido: '%s'\n", nome, v);
        return -1;
    }
    *out = (int)x;
    return 0;
}

/* Abre o pipe da central so para escrita, sem bloquear: falha (ENOENT/ENXIO)
 * se a central nao existe ou ja nao esta a ler. */
static int abrir_central(const char *pipe) {
    return open(pipe, O_WRONLY | O_NONBLOCK | O_CLOEXEC);
}

/* Dorme 'seg' segundos em fatias de 1 s; sai cedo com SIGTERM ou se a central
 * desaparecer. Devolve 0 se pode continuar, -1 se deve terminar. */
static int dormir(int seg, const char *pipe) {
    for (int i = 0; i < seg && !g_fim; i++) {
        struct timespec t = { 1, 0 };
        nanosleep(&t, NULL);                       /* interrompido por SIGTERM */
        int fd = abrir_central(pipe);
        if (fd == -1) return -1;                   /* central terminou */
        close(fd);
    }
    return g_fim ? -1 : 0;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Uso: %s <o-meu-id>\n", argv[0]);
        return 1;
    }
    char *fim;
    long meu_id = strtol(argv[1], &fim, 10);
    if (*argv[1] == '\0' || *fim != '\0' || meu_id < 0 || meu_id > 2000000) {
        fprintf(stderr, "o-meu-id invalido: '%s' (inteiro entre 0 e 2000000)\n", argv[1]);
        return 1;
    }

    const char *pipe = getenv(ENV_CENTRAL_PIPE);
    if (!pipe || !*pipe) {
        fprintf(stderr, "Variavel de ambiente %s em falta.\n", ENV_CENTRAL_PIPE);
        return 1;
    }
    int intmin, intmax;
    if (env_int("INTMIN", DEFAULT_INTMIN, &intmin) == -1 ||
        env_int("INTMAX", DEFAULT_INTMAX, &intmax) == -1) return 1;
    if (intmin > intmax) {
        fprintf(stderr, "INTMIN (%d) nao pode ser maior que INTMAX (%d).\n", intmin, intmax);
        return 1;
    }

    /* Valida tudo ANTES de ir para background, para o erro aparecer na consola */
    int fd = abrir_central(pipe);
    if (fd == -1) {
        fprintf(stderr, "A central nao esta em funcionamento.\n");
        return 1;
    }
    close(fd);

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigterm;                    /* sem SA_RESTART */
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    /* Liberta a consola: fork + setsid, o pai termina */
    pid_t pid = fork();
    if (pid == -1) { perror("fork"); return 1; }
    if (pid > 0) {
        printf("Gerador %ld lancado em background (pid %d).\n", meu_id, (int)pid);
        return 0;
    }
    setsid();
    int nul = open("/dev/null", O_RDWR);
    if (nul != -1) {
        dup2(nul, STDIN_FILENO);
        dup2(nul, STDOUT_FILENO);
        dup2(nul, STDERR_FILENO);
        if (nul > STDERR_FILENO) close(nul);
    }
    srand((unsigned)(time(NULL) ^ (getpid() << 8) ^ (unsigned)meu_id));

    for (int n = 1; !g_fim; n++) {
        long id = meu_id * 1000 + n;
        int o = rand() % N_LOCAIS, d = rand() % N_LOCAIS;
        if (d == o) d = (d + 1) % N_LOCAIS;
        double peso = 0.1 + (rand() % 100) / 10.0;     /* 0.1 .. 10.0 kg */

        MsgPedido m;
        memset(&m, 0, sizeof m);
        strcpy(m.tipo, TIPO_PEDIDO);
        snprintf(m.corpo, sizeof m.corpo, "%ld %s %s %.1f", id, LOCAIS[o], LOCAIS[d], peso);

        int f = abrir_central(pipe);
        if (f == -1) break;                            /* central desapareceu */
        ssize_t w = write(f, &m, sizeof m);            /* <= PIPE_BUF: atomico */
        close(f);
        if (w != (ssize_t)sizeof m) break;

        int espera = intmin + (intmax > intmin ? rand() % (intmax - intmin + 1) : 0);
        if (dormir(espera, pipe) == -1) break;
    }
    return 0;
}
