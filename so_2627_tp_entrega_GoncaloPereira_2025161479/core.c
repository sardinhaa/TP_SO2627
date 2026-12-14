#define _GNU_SOURCE
#include "core.h"
#include "common.h"
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <time.h>
#include <stdint.h>
#include <sys/stat.h>

/* Motivos de remocao de um estafeta */
enum { MOT_SAI = 1, MOT_PERDIDO, MOT_ENCERRA };

#define MAX_PED (LIMIT_MAXPEDIDOS + LIMIT_MAXESTAFETAS)

typedef struct {
    int usado, id, estado, dono;
    char origem[NOME_LOCAL_LEN], destino[NOME_LOCAL_LEN];
    double peso, valor;
    long long limite_ms;   /* instante em que expira (por atribuir)           */
    int restante_s;        /* segundos que faltavam quando foi aceite         */
} Pedido;

typedef struct {
    int ativo, a_remover, motivo, ocupado, pedido;
    char username[USERNAME_LEN];
    char pipe_leitura[NOME_PIPE_LEN], pipe_escrita[NOME_PIPE_LEN];
    int fd_w;              /* central -> estafeta (nao bloqueante)            */
    int fd_r;              /* estafeta -> central (O_RDWR, leitura bloqueante) */
    int entregas;
    double ganhos;
    long long visto_ms;    /* ultima mensagem recebida deste estafeta         */
} Estafeta;

/* Todo o estado partilhado e protegido por g_mtx */
static pthread_mutex_t g_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_cv_prazo, g_cv_hb, g_cv_fim;
static pthread_attr_t  g_attr_det;
static pthread_t       g_t_pipe, g_t_prazo, g_t_hb;

static Pedido   g_ped[MAX_PED];
static Estafeta g_est[LIMIT_MAXESTAFETAS];
static CentralStats g_st;
static int g_prazo, g_max_est, g_n_est, g_id_admin;
static int g_expirados[LIMIT_MAXPEDIDOS], g_exp_n;   /* ultimos ids expirados */
static int g_fim;   /* escrito com g_mtx; lido sem lock na thread do pipe (atomico) */
#define FIM_ATIVO() __atomic_load_n(&g_fim, __ATOMIC_ACQUIRE)
#define FIM_ATIVAR() __atomic_store_n(&g_fim, 1, __ATOMIC_RELEASE)
static int g_fd_central = -1;
static char g_central_pipe[256];

static __thread int t_sem_prompt;

/* ------------------------------------------------------------------ util */

static long long agora_ms(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000LL + t.tv_nsec / 1000000;
}

static void espera_ate(pthread_cond_t *cv, long long ms) {
    struct timespec t = { ms / 1000, (ms % 1000) * 1000000L };
    pthread_cond_timedwait(cv, &g_mtx, &t);
}

void core_sem_prompt(int v) { t_sem_prompt = v; }

void core_log(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    if (!t_sem_prompt) printf("\r");
    vprintf(fmt, ap);
    printf("\n");
    if (!t_sem_prompt) printf("admin> ");
    fflush(stdout);
    va_end(ap);
}

/* ------------------------------------------------------ envio aos estafetas */
/* Todas as funcoes *_locked exigem g_mtx. As escritas sao nao bloqueantes e
 * atomicas (<= PIPE_BUF): nunca prendem a central por causa de um estafeta lento. */

static void marcar(int i, int motivo) {
    Estafeta *e = &g_est[i];
    if (!e->ativo || e->a_remover) return;
    e->a_remover = 1;
    e->motivo = motivo;
    /* Acorda a thread do estafeta, bloqueada no read: escreve-lhe uma mensagem
     * no proprio pipe (a central tem-no aberto em O_RDWR). */
    MsgAcaoEstafeta w;
    memset(&w, 0, sizeof w);
    strcpy(w.tipo, TIPO_COMANDO);
    strcpy(w.acao, "morto");
    if (write(e->fd_r, &w, sizeof w) < 0) { /* thread acorda com o proximo hb */ }
}

static int enviar(int i, const void *m, size_t n) {
    Estafeta *e = &g_est[i];
    if (!e->ativo || e->a_remover) return -1;
    if (write(e->fd_w, m, n) != (ssize_t)n) {          /* EPIPE ou EAGAIN */
        marcar(i, g_fim ? MOT_ENCERRA : MOT_PERDIDO);
        return -1;
    }
    return 0;
}

static void responder(int i, int codigo, const char *fmt, ...) {
    MsgResposta r;
    memset(&r, 0, sizeof r);
    strcpy(r.tipo, TIPO_RESPOSTA);
    r.codigo = codigo;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(r.texto, sizeof r.texto, fmt, ap);
    va_end(ap);
    enviar(i, &r, sizeof r);
}

static int restante_s(const Pedido *p, long long now) {
    long long d = p->limite_ms - now;
    return d <= 0 ? 0 : (int)((d + 999) / 1000);
}

static void anunciar_a(int i, const Pedido *p) {
    MsgAnuncio a;
    memset(&a, 0, sizeof a);
    strcpy(a.tipo, TIPO_ANUNCIO);
    a.id = p->id;
    snprintf(a.origem, sizeof a.origem, "%s", p->origem);
    snprintf(a.destino, sizeof a.destino, "%s", p->destino);
    a.peso = p->peso;
    a.valor = p->valor;
    a.tempo_restante = restante_s(p, agora_ms());
    enviar(i, &a, sizeof a);
}

static int anunciar_todos(const Pedido *p) {
    int n = 0;
    for (int i = 0; i < LIMIT_MAXESTAFETAS; i++)
        if (g_est[i].ativo && !g_est[i].a_remover && !g_est[i].ocupado) {
            anunciar_a(i, p);
            n++;
        }
    return n;
}

/* ---------------------------------------------------------------- pedidos */

static Pedido *pedido_por_id(int id) {
    for (int k = 0; k < MAX_PED; k++)
        if (g_ped[k].usado && g_ped[k].id == id) return &g_ped[k];
    return NULL;
}

static int foi_expirado(int id) {
    for (int k = 0; k < LIMIT_MAXPEDIDOS; k++)
        if (g_expirados[k] == id) return 1;
    return 0;
}

static void expirar_locked(long long now) {
    for (int k = 0; k < MAX_PED; k++) {
        Pedido *p = &g_ped[k];
        if (p->usado && p->estado == ESTADO_POR_ATRIBUIR && p->limite_ms <= now) {
            g_expirados[g_exp_n++ % LIMIT_MAXPEDIDOS] = p->id;
            g_st.expirados++;
            core_log("[PEDIDO] %d expirou sem ser aceite.", p->id);
            p->usado = 0;
        }
    }
}

static int processar_pedido(int id, const char *o, const char *d, double peso) {
    double km, eur;
    if (tarifador_calcular(o, d, peso, &km, &eur) == -1) {
        core_log("[ERRO] Falha ao tarifar o pedido %d.", id);
        return -1;
    }

    pthread_mutex_lock(&g_mtx);
    g_st.recebidos++;

    int pend = 0, livre = -1;
    for (int k = 0; k < MAX_PED; k++) {
        if (!g_ped[k].usado) { if (livre < 0) livre = k; }
        else if (g_ped[k].estado == ESTADO_POR_ATRIBUIR) pend++;
    }
    if (pend >= LIMIT_MAXPEDIDOS || livre < 0) {
        core_log("[PEDIDO] %d descartado: ja existem %d pedidos por atribuir.", id, pend);
        pthread_mutex_unlock(&g_mtx);
        return 0;
    }

    Pedido *p = &g_ped[livre];
    memset(p, 0, sizeof *p);
    p->usado = 1;
    p->id = id;
    p->estado = ESTADO_POR_ATRIBUIR;
    p->dono = -1;
    snprintf(p->origem, sizeof p->origem, "%s", o);
    snprintf(p->destino, sizeof p->destino, "%s", d);
    p->peso = peso;
    p->valor = eur;
    p->restante_s = g_prazo;
    p->limite_ms = agora_ms() + g_prazo * 1000LL;

    core_log("[PEDIDO] %d recebido e tarifado: %s -> %s, %.2f kg, %.2f km, %.2f EUR",
             id, o, d, peso, km, eur);
    int n = anunciar_todos(p);
    core_log("[PEDIDO] %d anunciado a %d estafeta(s) livre(s) (prazo %ds).", id, n, g_prazo);
    pthread_cond_broadcast(&g_cv_prazo);   /* o prazo mais proximo pode ter mudado */
    pthread_mutex_unlock(&g_mtx);
    return 0;
}

int core_pedido_admin(const char *o, const char *d, double peso) {
    pthread_mutex_lock(&g_mtx);
    int id = ++g_id_admin;                 /* ids 1..999: gerador com o-meu-id 0 */
    pthread_mutex_unlock(&g_mtx);
    return processar_pedido(id, o, d, peso);
}

/* --------------------------------------------- tratamento das mensagens */

static void tratar_aceita(int i, int id) {
    Estafeta *e = &g_est[i];
    long long now = agora_ms();

    if (e->ocupado) {
        responder(i, RESP_ERRO, "Ja tem a entrega %d em curso.", g_ped[e->pedido].id);
        return;
    }
    Pedido *p = pedido_por_id(id);
    if (!p) {
        responder(i, RESP_ERRO, foi_expirado(id) ? "O pedido %d expirou." : "O pedido %d nao existe.", id);
        return;
    }
    if (p->estado == ESTADO_EM_CURSO) {
        responder(i, RESP_ERRO, "O pedido %d ja foi atribuido a outro estafeta.", id);
        return;
    }
    if (p->limite_ms <= now) {             /* aceitacao no instante em que o prazo acaba */
        expirar_locked(now);
        responder(i, RESP_ERRO, "O pedido %d expirou.", id);
        return;
    }

    p->estado = ESTADO_EM_CURSO;
    p->restante_s = restante_s(p, now);
    p->dono = i;
    e->ocupado = 1;
    e->pedido = (int)(p - g_ped);
    g_st.atribuidos++;
    core_log("[PEDIDO] %d atribuido a '%s'.", id, e->username);
    responder(i, RESP_OK, "Entrega %d atribuida: %s -> %s, %.2f kg, %.2f EUR.",
              id, p->origem, p->destino, p->peso, p->valor);
}

static void tratar_entregue(int i) {
    Estafeta *e = &g_est[i];
    if (!e->ocupado) {
        responder(i, RESP_ERRO, "Nao tem nenhuma entrega em curso.");
        return;
    }
    Pedido *p = &g_ped[e->pedido];
    e->entregas++;
    e->ganhos += p->valor;
    g_st.concluidos++;
    g_st.faturado += p->valor;
    core_log("[PEDIDO] %d concluido por '%s' (%.2f EUR).", p->id, e->username, p->valor);
    responder(i, RESP_OK, "Entrega %d concluida. +%.2f EUR.", p->id, p->valor);
    p->usado = 0;
    e->ocupado = 0;
    e->pedido = -1;
}

static void tratar_msg(int i, MsgAcaoEstafeta *m) {
    Estafeta *e = &g_est[i];
    m->acao[sizeof m->acao - 1] = '\0';

    if (strcmp(m->acao, "hb") == 0) return;
    if (strcmp(m->acao, "aceita") == 0) tratar_aceita(i, m->pedido_id);
    else if (strcmp(m->acao, "entregue") == 0) tratar_entregue(i);
    else if (strcmp(m->acao, "sai") == 0) marcar(i, MOT_SAI);
    else if (strcmp(m->acao, "estado") == 0) {
        if (e->ocupado) {
            Pedido *p = &g_ped[e->pedido];
            responder(i, RESP_OK, "Ocupado com a entrega %d: %s -> %s, %.2f kg, %.2f EUR.",
                      p->id, p->origem, p->destino, p->peso, p->valor);
        } else responder(i, RESP_OK, "Livre.");
    } else if (strcmp(m->acao, "ganhos") == 0)
        responder(i, RESP_OK, "%d entrega(s) concluida(s), total %.2f EUR.", e->entregas, e->ganhos);
    else responder(i, RESP_ERRO, "Comando desconhecido.");
}

/* Libertacao de um estafeta: corre SEMPRE na thread do proprio estafeta, que e
 * a dona de fd_r (assim nunca se fecha um fd com outra thread a ler). */
static void limpar(int i) {
    Estafeta *e = &g_est[i];
    e->ativo = 0;                          /* a partir daqui ninguem lhe escreve */

    if (e->ocupado) {
        Pedido *p = &g_ped[e->pedido];
        if (e->motivo == MOT_PERDIDO) {
            g_st.perdidos++;
            core_log("[PEDIDO] %d perdido (estafeta '%s' desapareceu).", p->id, e->username);
            p->usado = 0;
        } else if (e->motivo == MOT_SAI) {
            p->estado = ESTADO_POR_ATRIBUIR;   /* prazo recomeca onde estava */
            p->dono = -1;
            p->limite_ms = agora_ms() + p->restante_s * 1000LL;
            core_log("[PEDIDO] %d volta a ser anunciado (prazo restante %ds).", p->id, p->restante_s);
            anunciar_todos(p);
            pthread_cond_broadcast(&g_cv_prazo);
        } else p->usado = 0;
    }

    close(e->fd_w);
    close(e->fd_r);
    unlink(e->pipe_leitura);
    unlink(e->pipe_escrita);
    g_n_est--;
    if (e->motivo == MOT_SAI) core_log("[ESTAFETA] '%s' saiu.", e->username);
    else if (e->motivo == MOT_PERDIDO) core_log("[ESTAFETA] '%s' desapareceu (sem sinais de vida).", e->username);
    else core_log("[ESTAFETA] '%s' desligado (encerramento).", e->username);
    pthread_cond_broadcast(&g_cv_fim);
}

static void *thread_estafeta(void *arg) {
    int i = (int)(intptr_t)arg;
    Estafeta *e = &g_est[i];
    MsgAcaoEstafeta m;

    for (;;) {
        int r = readfull(e->fd_r, &m, sizeof m);   /* fd_r so e alterado por esta thread */

        pthread_mutex_lock(&g_mtx);
        if (r <= 0 && !e->a_remover) marcar(i, MOT_PERDIDO);
        if (!e->a_remover && strncmp(m.tipo, TIPO_COMANDO, PIPE_TIPO_LEN) == 0) {
            e->visto_ms = agora_ms();
            tratar_msg(i, &m);
        }
        if (e->a_remover) {
            limpar(i);
            pthread_mutex_unlock(&g_mtx);
            return NULL;
        }
        pthread_mutex_unlock(&g_mtx);
    }
}

/* ---------------------------------------------------------------- registo */

static void recusar(int fdw, const char *texto) {
    MsgResposta r;
    memset(&r, 0, sizeof r);
    strcpy(r.tipo, TIPO_RESPOSTA);
    r.codigo = RESP_ERRO;
    snprintf(r.texto, sizeof r.texto, "%s", texto);
    if (write(fdw, &r, sizeof r) < 0) { /* estafeta ja saiu */ }
    close(fdw);
}

static void registar(MsgRegistoEstafeta *r) {
    r->username[USERNAME_LEN - 1] = '\0';
    r->pipe_leitura[NOME_PIPE_LEN - 1] = '\0';
    r->pipe_escrita[NOME_PIPE_LEN - 1] = '\0';

    if (!username_valido(r->username) ||
        strncmp(r->pipe_leitura, "/tmp/ent_", 9) != 0 || strstr(r->pipe_leitura, "..") ||
        strncmp(r->pipe_escrita, "/tmp/ent_", 9) != 0 || strstr(r->pipe_escrita, "..")) {
        core_log("[ESTAFETA] Registo invalido ignorado.");
        return;
    }

    /* O estafeta abriu a leitura do seu pipe ANTES de se registar: nao bloqueia */
    int fdw = open(r->pipe_leitura, O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    if (fdw == -1) {
        core_log("[ESTAFETA] '%s': nao foi possivel abrir o pipe de resposta (%s).",
                 r->username, strerror(errno));
        return;
    }

    pthread_mutex_lock(&g_mtx);
    const char *erro = NULL;
    int slot = -1;
    for (int i = 0; i < LIMIT_MAXESTAFETAS; i++) {
        if (g_est[i].ativo && strcmp(g_est[i].username, r->username) == 0) erro = "Ja existe um estafeta com esse nome.";
        if (!g_est[i].ativo && slot < 0) slot = i;
    }
    if (!erro && (g_fim || g_n_est >= g_max_est || slot < 0)) erro = "Numero maximo de estafetas atingido.";

    int fdr = -1;
    if (!erro) {
        fdr = open(r->pipe_escrita, O_RDWR | O_CLOEXEC);   /* nunca bloqueia nem da EOF */
        if (fdr == -1) erro = "Central nao conseguiu abrir o pipe do estafeta.";
    }
    if (erro) {
        core_log("[ESTAFETA] Registo de '%s' recusado: %s", r->username, erro);
        recusar(fdw, erro);
        pthread_mutex_unlock(&g_mtx);
        return;
    }

    Estafeta *e = &g_est[slot];
    memset(e, 0, sizeof *e);
    e->ativo = 1;
    e->pedido = -1;
    e->fd_w = fdw;
    e->fd_r = fdr;
    e->visto_ms = agora_ms();
    snprintf(e->username, sizeof e->username, "%s", r->username);
    snprintf(e->pipe_leitura, sizeof e->pipe_leitura, "%s", r->pipe_leitura);
    snprintf(e->pipe_escrita, sizeof e->pipe_escrita, "%s", r->pipe_escrita);
    g_n_est++;

    if (pthread_create(&(pthread_t){0}, &g_attr_det, thread_estafeta, (void *)(intptr_t)slot) != 0) {
        g_n_est--;
        e->ativo = 0;
        close(fdr);
        recusar(fdw, "Erro interno na central.");
        pthread_mutex_unlock(&g_mtx);
        return;
    }

    core_log("[ESTAFETA] '%s' entrou (%d/%d).", e->username, g_n_est, g_max_est);
    responder(slot, RESP_OK, "Ligado a central. Estafetas: %d/%d.", g_n_est, g_max_est);
    for (int k = 0; k < MAX_PED; k++)       /* pedidos ainda por atribuir */
        if (g_ped[k].usado && g_ped[k].estado == ESTADO_POR_ATRIBUIR) anunciar_a(slot, &g_ped[k]);
    pthread_mutex_unlock(&g_mtx);
}

/* --------------------------------------------------- thread do pipe central */

static void *thread_pipe(void *arg) {
    (void)arg;
    for (;;) {
        char tipo[PIPE_TIPO_LEN];
        if (readfull(g_fd_central, tipo, sizeof tipo) <= 0 || FIM_ATIVO()) break;

        if (strncmp(tipo, TIPO_PEDIDO, PIPE_TIPO_LEN) == 0) {
            MsgPedido m;
            memcpy(m.tipo, tipo, sizeof tipo);
            if (readfull(g_fd_central, m.corpo, sizeof m.corpo) <= 0) break;
            m.corpo[sizeof m.corpo - 1] = '\0';

            int id;
            char o[NOME_LOCAL_LEN], d[NOME_LOCAL_LEN];
            double peso;
            if (sscanf(m.corpo, "%d %15s %15s %lf", &id, o, d, &peso) != 4 || peso <= 0)
                core_log("[PEDIDO] Mensagem invalida ignorada: '%s'", m.corpo);
            else processar_pedido(id, o, d, peso);
        } else if (strncmp(tipo, TIPO_REGISTO, PIPE_TIPO_LEN) == 0) {
            MsgRegistoEstafeta m;
            memcpy(m.tipo, tipo, sizeof tipo);
            if (readfull(g_fd_central, (char *)&m + sizeof tipo, sizeof m - sizeof tipo) <= 0) break;
            registar(&m);
        } else {
            core_log("[CENTRAL] Mensagem de tipo desconhecido ignorada.");
        }
    }
    return NULL;
}

/* ------------------------------------------------ thread dos prazos (timer) */
/* Uma unica thread dorme ate ao prazo mais proximo (pthread_cond_timedwait):
 * sem espera ativa e sem uma thread por pedido. */

static void *thread_prazo(void *arg) {
    (void)arg;
    pthread_mutex_lock(&g_mtx);
    while (!g_fim) {
        long long now = agora_ms(), prox = -1;
        expirar_locked(now);
        for (int k = 0; k < MAX_PED; k++)
            if (g_ped[k].usado && g_ped[k].estado == ESTADO_POR_ATRIBUIR &&
                (prox < 0 || g_ped[k].limite_ms < prox))
                prox = g_ped[k].limite_ms;
        if (prox < 0) pthread_cond_wait(&g_cv_prazo, &g_mtx);
        else espera_ate(&g_cv_prazo, prox);
    }
    pthread_mutex_unlock(&g_mtx);
    return NULL;
}

/* ------------------------------------------- thread dos heartbeats/timeouts */

static void *thread_hb(void *arg) {
    (void)arg;
    pthread_mutex_lock(&g_mtx);
    long long prox_hb = agora_ms() + HB_INTERVALO_S * 1000LL;
    while (!g_fim) {
        espera_ate(&g_cv_hb, agora_ms() + 1000);
        long long now = agora_ms();

        if (now >= prox_hb) {
            MsgResposta hb;
            memset(&hb, 0, sizeof hb);
            strcpy(hb.tipo, TIPO_HB);
            for (int i = 0; i < LIMIT_MAXESTAFETAS; i++) enviar(i, &hb, sizeof hb);
            prox_hb = now + HB_INTERVALO_S * 1000LL;
        }
        for (int i = 0; i < LIMIT_MAXESTAFETAS; i++)
            if (g_est[i].ativo && !g_est[i].a_remover &&
                now - g_est[i].visto_ms > TIMEOUT_EST_S * 1000LL)
                marcar(i, MOT_PERDIDO);
    }
    pthread_mutex_unlock(&g_mtx);
    return NULL;
}

/* ------------------------------------------------------- inicio / fim */

int core_iniciar(const CentralConfig *cfg) {
    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    pthread_cond_init(&g_cv_prazo, &ca);
    pthread_cond_init(&g_cv_hb, &ca);
    pthread_cond_init(&g_cv_fim, &ca);
    pthread_attr_init(&g_attr_det);
    pthread_attr_setdetachstate(&g_attr_det, PTHREAD_CREATE_DETACHED);

    g_prazo = cfg->prazo_aceitacao;
    g_max_est = cfg->max_estafetas;
    snprintf(g_central_pipe, sizeof g_central_pipe, "%s", cfg->central_pipe);

    /* Um pipe antigo so pode ser lixo: a instancia unica ja foi garantida */
    unlink(g_central_pipe);
    if (mkfifo(g_central_pipe, 0600) == -1) {
        perror("[ERRO] mkfifo do pipe da central");
        return -1;
    }
    /* O_RDWR: o open nao bloqueia e a central nunca recebe EOF quando os
     * geradores/estafetas fecham o seu lado. */
    g_fd_central = open(g_central_pipe, O_RDWR | O_CLOEXEC);
    if (g_fd_central == -1) {
        perror("[ERRO] open do pipe da central");
        unlink(g_central_pipe);
        return -1;
    }

    /* SIGINT bloqueado nas threads: so a thread principal o recebe */
    sigset_t bloq, antigo;
    sigemptyset(&bloq);
    sigaddset(&bloq, SIGINT);
    pthread_sigmask(SIG_BLOCK, &bloq, &antigo);
    int r1 = pthread_create(&g_t_pipe, NULL, thread_pipe, NULL);
    int r2 = pthread_create(&g_t_prazo, NULL, thread_prazo, NULL);
    int r3 = pthread_create(&g_t_hb, NULL, thread_hb, NULL);
    pthread_sigmask(SIG_SETMASK, &antigo, NULL);

    if (r1 || r2 || r3) {
        fprintf(stderr, "[ERRO] Falha ao criar threads.\n");
        /* encerramento parcial: as que existem terminam com g_fim */
        pthread_mutex_lock(&g_mtx);
        FIM_ATIVAR();
        pthread_cond_broadcast(&g_cv_prazo);
        pthread_cond_broadcast(&g_cv_hb);
        pthread_mutex_unlock(&g_mtx);
        MsgPedido s;
        memset(&s, 0, sizeof s);
        strcpy(s.tipo, TIPO_FIM);
        if (!r1 && write(g_fd_central, &s, PIPE_TIPO_LEN) < 0) { }
        if (!r1) pthread_join(g_t_pipe, NULL);
        if (!r2) pthread_join(g_t_prazo, NULL);
        if (!r3) pthread_join(g_t_hb, NULL);
        close(g_fd_central);
        unlink(g_central_pipe);
        return -1;
    }
    return 0;
}

void core_encerrar(void) {
    pthread_mutex_lock(&g_mtx);
    FIM_ATIVAR();
    for (int i = 0; i < LIMIT_MAXESTAFETAS; i++)
        if (g_est[i].ativo && !g_est[i].a_remover) {
            responder(i, RESP_ENCERRA, "A central vai encerrar.");
            marcar(i, MOT_ENCERRA);
        }
    pthread_cond_broadcast(&g_cv_prazo);
    pthread_cond_broadcast(&g_cv_hb);
    while (g_n_est > 0) pthread_cond_wait(&g_cv_fim, &g_mtx);   /* todos libertados */
    pthread_mutex_unlock(&g_mtx);

    char fim[PIPE_TIPO_LEN] = TIPO_FIM;                          /* acorda a thread do pipe */
    if (write(g_fd_central, fim, sizeof fim) < 0) { }
    pthread_join(g_t_pipe, NULL);
    pthread_join(g_t_prazo, NULL);
    pthread_join(g_t_hb, NULL);

    close(g_fd_central);
    unlink(g_central_pipe);
}

/* ------------------------------------------------------------- comandos */

void core_cmd_stats(void) {
    pthread_mutex_lock(&g_mtx);
    printf("Recebidos=%d Atribuidos=%d Concluidos=%d Expirados=%d Perdidos=%d Faturado=%.2f EUR\n",
           g_st.recebidos, g_st.atribuidos, g_st.concluidos, g_st.expirados,
           g_st.perdidos, g_st.faturado);
    pthread_mutex_unlock(&g_mtx);
}

void core_cmd_estafetas(void) {
    pthread_mutex_lock(&g_mtx);
    int n = 0;
    for (int i = 0; i < LIMIT_MAXESTAFETAS; i++) {
        Estafeta *e = &g_est[i];
        if (!e->ativo) continue;
        n++;
        if (e->ocupado)
            printf("  %-19s ocupado (pedido %d) | entregas=%d | ganhos=%.2f EUR\n",
                   e->username, g_ped[e->pedido].id, e->entregas, e->ganhos);
        else
            printf("  %-19s livre | entregas=%d | ganhos=%.2f EUR\n",
                   e->username, e->entregas, e->ganhos);
    }
    if (!n) printf("  Nao ha estafetas ligados.\n");
    pthread_mutex_unlock(&g_mtx);
}

void core_cmd_pedidos(void) {
    pthread_mutex_lock(&g_mtx);
    long long now = agora_ms();
    int n = 0;
    for (int k = 0; k < MAX_PED; k++) {
        Pedido *p = &g_ped[k];
        if (!p->usado) continue;
        n++;
        if (p->estado == ESTADO_POR_ATRIBUIR)
            printf("  %d: por atribuir, expira em %ds (%s -> %s, %.2f EUR)\n",
                   p->id, restante_s(p, now), p->origem, p->destino, p->valor);
        else
            printf("  %d: em curso com '%s' (%s -> %s, %.2f EUR)\n",
                   p->id, g_est[p->dono].username, p->origem, p->destino, p->valor);
    }
    if (!n) printf("  Nao ha pedidos pendentes.\n");
    pthread_mutex_unlock(&g_mtx);
}

int core_cmd_prazo(int s) {
    pthread_mutex_lock(&g_mtx);
    g_prazo = s;          /* os pedidos ja anunciados mantem o seu limite_ms */
    pthread_mutex_unlock(&g_mtx);
    return 0;
}
