#ifndef CORE_H
#define CORE_H

#include "central.h"

int  core_iniciar(const CentralConfig *cfg);  /* cria o named pipe e lanca as threads */
void core_encerrar(void);                     /* avisa estafetas, junta threads, remove pipes */

void core_log(const char *fmt, ...);          /* mensagem assincrona para o administrador */
void core_sem_prompt(int v);                  /* thread da consola: nao repetir o prompt */

int  core_pedido_admin(const char *origem, const char *destino, double peso);
void core_cmd_stats(void);
void core_cmd_estafetas(void);
void core_cmd_pedidos(void);
int  core_cmd_prazo(int segundos);

#endif
