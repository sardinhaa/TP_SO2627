#define _GNU_SOURCE
#include "common.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <sys/stat.h>

static volatile sig_atomic_t g_sinal = 0;
static void on_sinal(int s) { (void)s; g_sinal = 1; }

static char g_pr[NOME_PIPE_LEN];   /* central -> estafeta (leitura) */
static char g_pw[NOME_PIPE_LEN];   /* estafeta -> central (escrita) */
static int  g_fr = -1, g_fw = -1;
static char g_user[USERNAME_LEN];

static long long agora_ms(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000LL + t.tv_nsec / 1000000;
}

static void aviso(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void aviso(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    printf("\r");
    vprintf(fmt, ap);
    printf("\n");
    va_end(ap);
}

static void prompt(void) {
    printf("%s> ", g_user);
    fflush(stdout);
}

static void limpar(void) {
    if (g_fr != -1) close(g_fr);
    if (g_fw != -1) close(g_fw);
    unlink(g_pr);
    unlink(g_pw);
}

static int enviar_acao(const char *acao, int id) {
    MsgAcaoEstafeta m;
    memset(&m, 0, sizeof m);
    strcpy(m.tipo, TIPO_COMANDO);
    snprintf(m.username, sizeof m.username, "%s", g_user);
    snprintf(m.acao, sizeof m.acao, "%s", acao);
    m.pedido_id = id;
    return write(g_fw, &m, sizeof m) == (ssize_t)sizeof m ? 0 : -1;
}

/* Liga-se a central: cria os pipes, regista-se e espera pela resposta.
 * Devolve 0 se ficou registado. */
static int ligar(const char *central_pipe) {
    snprintf(g_pr, sizeof g_pr, "/tmp/ent_%s_%d_r", g_user, (int)getpid());
    snprintf(g_pw, sizeof g_pw, "/tmp/ent_%s_%d_w", g_user, (int)getpid());

    if (mkfifo(g_pr, 0600) == -1 || mkfifo(g_pw, 0600) == -1) {
        perror("mkfifo");
        return -1;
    }

    /* Abre a leitura ANTES de se registar: assim a central consegue abrir o
     * outro lado sem bloquear, e o poll da-nos um timeout a espera da resposta. */
    g_fr = open(g_pr, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    if (g_fr == -1) { perror("open"); return -1; }

    /* O_NONBLOCK: se nao ha central a ler (ENOENT/ENXIO) falha logo em vez de bloquear */
    int fdc = open(central_pipe, O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    if (fdc == -1) {
        printf("A central nao esta em funcionamento.\n");
        return -1;
    }

    MsgRegistoEstafeta reg;
    memset(&reg, 0, sizeof reg);
    strcpy(reg.tipo, TIPO_REGISTO);
    snprintf(reg.username, sizeof reg.username, "%s", g_user);
    snprintf(reg.pipe_leitura, sizeof reg.pipe_leitura, "%s", g_pr);
    snprintf(reg.pipe_escrita, sizeof reg.pipe_escrita, "%s", g_pw);
    ssize_t w = write(fdc, &reg, sizeof reg);
    close(fdc);
    if (w != (ssize_t)sizeof reg) {
        printf("Nao foi possivel contactar a central.\n");
        return -1;
    }

    struct pollfd p = { g_fr, POLLIN, 0 };
    int pr;
    do pr = poll(&p, 1, TIMEOUT_REGISTO_S * 1000); while (pr == -1 && errno == EINTR && !g_sinal);
    if (pr <= 0) {
        printf("A central nao respondeu ao registo (timeout de %ds).\n", TIMEOUT_REGISTO_S);
        return -1;
    }

    MsgResposta r;
    if (read(g_fr, &r, sizeof r) != (ssize_t)sizeof r) {
        printf("Resposta invalida da central.\n");
        return -1;
    }
    if (r.codigo != RESP_OK) {
        r.texto[sizeof r.texto - 1] = '\0';
        printf("Registo recusado: %s\n", r.texto);
        return -1;
    }
    r.texto[sizeof r.texto - 1] = '\0';
    printf("%s\n", r.texto);

    /* Registado: a leitura passa a bloqueante (so se le depois de um poll) e
     * abre-se a escrita; a central ja tem o pipe aberto, logo nao bloqueia. */
    fcntl(g_fr, F_SETFL, fcntl(g_fr, F_GETFL) & ~O_NONBLOCK);
    g_fw = open(g_pw, O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    if (g_fw == -1) { printf("Falha ao abrir o pipe de escrita.\n"); return -1; }
    fcntl(g_fw, F_SETFL, fcntl(g_fw, F_GETFL) & ~O_NONBLOCK);
    return 0;
}

/* Le uma mensagem da central. 0 = terminar, 1 = mostrou algo, 2 = so heartbeat */
static int tratar_central(void) {
    char tipo[PIPE_TIPO_LEN];
    int r = readfull(g_fr, tipo, sizeof tipo);
    if (r <= 0) {
        aviso("[ESTAFETA] A central deixou de existir. A terminar.");
        return 0;
    }

    if (strncmp(tipo, TIPO_ANUNCIO, PIPE_TIPO_LEN) == 0) {
        MsgAnuncio a;
        memcpy(a.tipo, tipo, sizeof tipo);
        if (readfull(g_fr, (char *)&a + sizeof tipo, sizeof a - sizeof tipo) <= 0) return 0;
        a.origem[sizeof a.origem - 1] = a.destino[sizeof a.destino - 1] = '\0';
        aviso("[ANUNCIO] Pedido %d: %s -> %s, %.2f kg, %.2f EUR, %ds para aceitar (aceita %d)",
              a.id, a.origem, a.destino, a.peso, a.valor, a.tempo_restante, a.id);
    } else if (strncmp(tipo, TIPO_RESPOSTA, PIPE_TIPO_LEN) == 0 ||
               strncmp(tipo, TIPO_HB, PIPE_TIPO_LEN) == 0) {
        MsgResposta m;
        memcpy(m.tipo, tipo, sizeof tipo);
        if (readfull(g_fr, (char *)&m + sizeof tipo, sizeof m - sizeof tipo) <= 0) return 0;
        if (strncmp(tipo, TIPO_HB, PIPE_TIPO_LEN) == 0) return 2;    /* so conta como sinal de vida */
        m.texto[sizeof m.texto - 1] = '\0';
        aviso("%s%s", m.codigo == RESP_ERRO ? "[ERRO] " : "", m.texto);
        if (m.codigo == RESP_ENCERRA) return 0;
    }
    return 1;
}

/* Trata uma linha escrita pelo colaborador. Devolve 0 se deve terminar. */
static int tratar_linha(const char *linha) {
    char cmd[32], arg[64], extra[64];
    int n = sscanf(linha, "%31s %63s %63s", cmd, arg, extra);
    if (n < 1) return 1;

    if (strcmp(cmd, "aceita") == 0) {
        char *fim;
        long id = (n == 2) ? strtol(arg, &fim, 10) : 0;
        if (n != 2 || *fim != '\0' || id <= 0 || id > 2000000000L) {
            printf("[ERRO] Uso: aceita <id>\n");
            return 1;
        }
        if (enviar_acao("aceita", (int)id) == -1) {
            aviso("[ESTAFETA] A central deixou de existir. A terminar.");
            return 0;
        }
    } else if (strcmp(cmd, "entregue") == 0 || strcmp(cmd, "estado") == 0 ||
               strcmp(cmd, "ganhos") == 0) {
        if (n != 1) { printf("[ERRO] Uso: %s\n", cmd); return 1; }
        if (enviar_acao(cmd, 0) == -1) {
            aviso("[ESTAFETA] A central deixou de existir. A terminar.");
            return 0;
        }
    } else if (strcmp(cmd, "sai") == 0) {
        if (n != 1) { printf("[ERRO] Uso: sai\n"); return 1; }
        enviar_acao("sai", 0);
        printf("A sair...\n");
        return 0;
    } else {
        printf("[ERRO] Comando invalido. Disponiveis: aceita <id>, entregue, estado, ganhos, sai.\n");
    }
    return 1;
}

int main(int argc, char *argv[]) {
    if (argc != 2 || !username_valido(argv[1])) {
        fprintf(stderr, "Uso: %s <username>   (letras, digitos, '_' ou '-'; max %d)\n",
                argv[0], USERNAME_LEN - 1);
        return 1;
    }
    snprintf(g_user, sizeof g_user, "%s", argv[1]);

    const char *central_pipe = getenv(ENV_CENTRAL_PIPE);
    if (!central_pipe || !*central_pipe) {
        fprintf(stderr, "Variavel de ambiente %s em falta.\n", ENV_CENTRAL_PIPE);
        return 1;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sinal;            /* sem SA_RESTART: interrompe o poll */
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    if (ligar(central_pipe) == -1) {
        limpar();
        return 1;
    }

    struct pollfd fds[2] = { { STDIN_FILENO, POLLIN, 0 }, { g_fr, POLLIN, 0 } };
    long long prox_hb = agora_ms() + HB_INTERVALO_S * 1000LL;
    long long visto = agora_ms();         /* ultimo sinal da central */
    int continuar = 1, stdin_aberto = 1;

    prompt();
    while (continuar && !g_sinal) {
        long long now = agora_ms();
        long long espera = prox_hb - now;
        if (espera < 0) espera = 0;

        fds[0].fd = stdin_aberto ? STDIN_FILENO : -1;
        int r = poll(fds, 2, (int)espera);
        if (r == -1) {
            if (errno == EINTR) continue;
            break;
        }

        if (fds[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            visto = agora_ms();
            int t = tratar_central();
            if (!t) break;
            if (t == 1) prompt();
        }
        if (stdin_aberto && (fds[0].revents & (POLLIN | POLLHUP))) {
            /* Acumula e so trata linhas completas (um read pode trazer meia linha) */
            static char lbuf[512];
            static size_t llen = 0;
            ssize_t n = read(STDIN_FILENO, lbuf + llen, sizeof lbuf - llen - 1);
            if (n <= 0) {                 /* EOF no stdin = sai */
                enviar_acao("sai", 0);
                break;
            }
            llen += (size_t)n;
            lbuf[llen] = '\0';
            char *ini = lbuf, *nl;
            while (continuar && (nl = strchr(ini, '\n')) != NULL) {
                *nl = '\0';
                continuar = tratar_linha(ini);
                ini = nl + 1;
            }
            llen = strlen(ini);
            memmove(lbuf, ini, llen + 1);
            if (llen >= sizeof lbuf - 1) {   /* linha absurda: descarta */
                printf("[ERRO] Linha demasiado longa.\n");
                llen = 0;
            }
            if (!continuar) break;
            prompt();
        }

        now = agora_ms();
        if (now >= prox_hb) {             /* sinal de vida para a central */
            if (enviar_acao("hb", 0) == -1) {
                aviso("[ESTAFETA] A central deixou de existir. A terminar.");
                break;
            }
            prox_hb = now + HB_INTERVALO_S * 1000LL;
        }
        if (now - visto > TIMEOUT_CENTRAL_S * 1000LL) {
            aviso("[ESTAFETA] A central deixou de responder ha mais de %ds. A terminar.", TIMEOUT_CENTRAL_S);
            break;
        }
    }

    if (g_sinal) {                        /* Ctrl+C / SIGTERM: saida ordeira */
        enviar_acao("sai", 0);
        printf("\nA sair...\n");
    }
    limpar();
    return 0;
}
