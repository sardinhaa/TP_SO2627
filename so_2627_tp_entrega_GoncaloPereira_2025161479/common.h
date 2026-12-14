#ifndef COMMON_H
#define COMMON_H

#include <ctype.h>
#include <errno.h>
#include <string.h>
#include <unistd.h>

#define PIPE_TIPO_LEN        12
#define CORPO_PEDIDO_LEN     50
#define NOME_LOCAL_LEN       16
#define USERNAME_LEN         20
#define NOME_PIPE_LEN        64
#define TEXTO_RESP_LEN       128

#define LIMIT_MAXESTAFETAS   20
#define LIMIT_MAXPEDIDOS     30

#define ENV_CENTRAL_PIPE     "CENTRAL_PIPE"

/* Tipos de mensagem (primeiro campo de todas as estruturas) */
#define TIPO_PEDIDO          "pedido"      /* gerador -> central   */
#define TIPO_REGISTO         "RegistoEst"  /* estafeta -> central  */
#define TIPO_COMANDO         "comando"     /* estafeta -> central  */
#define TIPO_ANUNCIO         "anuncio"     /* central -> estafeta  */
#define TIPO_RESPOSTA        "resposta"    /* central -> estafeta  */
#define TIPO_HB              "hb"          /* central -> estafeta (MsgResposta) */
#define TIPO_FIM             "fim"         /* interno: acorda a thread do pipe  */

/* Codigos das respostas da central */
#define RESP_OK              0
#define RESP_ERRO            1
#define RESP_ENCERRA         2   /* a central vai terminar: o estafeta termina */

/* Timeouts / heartbeats (segundos) */
#define HB_INTERVALO_S       2   /* periodo dos heartbeats (nos dois sentidos)   */
#define TIMEOUT_EST_S        6   /* central: estafeta calado ha mais -> perdido  */
#define TIMEOUT_CENTRAL_S    6   /* estafeta: central calada ha mais -> termina  */
#define TIMEOUT_REGISTO_S    5   /* estafeta: espera pela resposta ao registo    */

typedef enum {
    ESTADO_POR_ATRIBUIR = 0,
    ESTADO_EM_CURSO,
    ESTADO_CONCLUIDO,
    ESTADO_EXPIRADO,
    ESTADO_PERDIDO
} EstadoPedido;

typedef struct {
    char tipo[PIPE_TIPO_LEN];
    char corpo[CORPO_PEDIDO_LEN];
} MsgPedido;

/* pipe_leitura / pipe_escrita: do ponto de vista do ESTAFETA */
typedef struct {
    char tipo[PIPE_TIPO_LEN];
    char username[USERNAME_LEN];
    char pipe_leitura[NOME_PIPE_LEN];   /* central -> estafeta */
    char pipe_escrita[NOME_PIPE_LEN];   /* estafeta -> central */
} MsgRegistoEstafeta;

typedef struct {
    char tipo[PIPE_TIPO_LEN];
    int id;
    char origem[NOME_LOCAL_LEN];
    char destino[NOME_LOCAL_LEN];
    double peso;
    double valor;
    int tempo_restante;
} MsgAnuncio;

/* estafeta -> central: acao = aceita | entregue | estado | ganhos | sai | hb */
typedef struct {
    char tipo[PIPE_TIPO_LEN];
    char username[USERNAME_LEN];
    char acao[16];
    int pedido_id;
} MsgAcaoEstafeta;

/* central -> estafeta: respostas a comandos, registo, heartbeats, encerramento */
typedef struct {
    char tipo[PIPE_TIPO_LEN];
    int codigo;
    char texto[TEXTO_RESP_LEN];
} MsgResposta;

typedef struct {
    char username[USERNAME_LEN];
    char central_pipe[NOME_PIPE_LEN];
} EstafetaConfig;

#define DEFAULT_INTMIN       2
#define DEFAULT_INTMAX       10

/* Le exatamente n bytes (fd bloqueante). 1 = ok, 0 = EOF, -1 = erro */
static inline int readfull(int fd, void *buf, size_t n) {
    size_t got = 0;
    while (got < n) {
        ssize_t r = read(fd, (char *)buf + got, n - got);
        if (r == 0) return 0;
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        got += (size_t)r;
    }
    return 1;
}

static inline int username_valido(const char *u) {
    size_t n = strnlen(u, USERNAME_LEN);
    if (n == 0 || n >= USERNAME_LEN) return 0;
    for (size_t i = 0; i < n; i++)
        if (!isalnum((unsigned char)u[i]) && u[i] != '_' && u[i] != '-') return 0;
    return 1;
}

#endif
