#ifndef CENTRAL_H
#define CENTRAL_H

#define DEFAULT_MAXESTAFETAS 10
#define DEFAULT_PRAZOACEITA  30
#define DEFAULT_BINDIR       "."
#define LIMIT_MAXESTAFETAS   20
#define LIMIT_MAXPEDIDOS     30
#define LOCK_FILE            "/tmp/entrega_so_central.lock"

int tarifador_iniciar(const char *bindir);
int tarifador_calcular(const char *origem, const char *destino, double peso, double *km, double *eur);
void tarifador_encerrar(void);

typedef struct {
    int max_estafetas, prazo_aceitacao;
    char bindir[256], central_pipe[256];
} CentralConfig;

typedef struct {
    int recebidos, atribuidos, concluidos, expirados, perdidos;
    double faturado;
} CentralStats;

#endif
