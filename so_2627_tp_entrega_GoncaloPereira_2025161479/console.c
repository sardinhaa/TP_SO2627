#include "console.h"
#include "common.h"
#include "core.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void cmd_pedido(int n, const char *o, const char *d, const char *p) {
    char *fim;
    double peso;

    if (n != 4) {
        printf("[ERRO] Uso: pedido <origem> <destino> <peso>\n");
        return;
    }
    if (strlen(o) >= NOME_LOCAL_LEN || strlen(d) >= NOME_LOCAL_LEN) {
        printf("[ERRO] Origem/destino: maximo %d caracteres.\n", NOME_LOCAL_LEN - 1);
        return;
    }
    peso = strtod(p, &fim);
    if (*fim != '\0' || !(peso > 0 && peso < 1e9)) {
        printf("[ERRO] Peso invalido: '%s' (tem de ser um numero > 0).\n", p);
        return;
    }
    core_pedido_admin(o, d, peso);
}

static void cmd_prazo(int n, const char *v) {
    char *fim;
    long s = (n == 2) ? strtol(v, &fim, 10) : 0;

    if (n != 2 || *fim != '\0' || s <= 0 || s > 100000) {
        printf("[ERRO] Uso: prazo <segundos> (inteiro > 0)\n");
        return;
    }
    core_cmd_prazo((int)s);
    printf("[CENTRAL] Novo prazo de aceitacao: %ld s (pedidos ja anunciados mantem o seu).\n", s);
}

void console_executar(const char *linha, int *executando) {
    char cmd[32], a[64], b[64], p[64], extra[64];
    int n = sscanf(linha, "%31s %63s %63s %63s %63s", cmd, a, b, p, extra);

    if (n < 1) return;

    if (strcmp(cmd, "pedido") == 0) {
        cmd_pedido(n, a, b, p);
    } else if (strcmp(cmd, "prazo") == 0) {
        cmd_prazo(n, a);
    } else if (strcmp(cmd, "stats") == 0 || strcmp(cmd, "estafetas") == 0 ||
               strcmp(cmd, "pedidos") == 0 || strcmp(cmd, "encerra") == 0) {
        if (n != 1) { printf("[ERRO] Uso: %s\n", cmd); return; }
        if (cmd[0] == 's') core_cmd_stats();
        else if (cmd[0] == 'e' && cmd[1] == 's') core_cmd_estafetas();
        else if (cmd[0] == 'p') core_cmd_pedidos();
        else *executando = 0;
    } else {
        printf("[ERRO] Comando invalido. Disponiveis: pedido, estafetas, pedidos, stats, prazo, encerra.\n");
    }
}
