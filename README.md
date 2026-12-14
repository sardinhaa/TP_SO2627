# ENTREGA-SO

Sistema de despacho de entregas em **C para Linux**, desenvolvido no âmbito da unidade curricular de **Sistemas Operativos 2026/2027** (ISEC, Instituto Politécnico de Coimbra).

Uma **central** recebe pedidos de entrega, calcula o preço através de um **tarifador** externo, anuncia-os a um conjunto de **estafetas** e arbitra quem fica com cada entrega. Os pedidos são produzidos por um ou mais **geradores**. Toda a comunicação entre programas é feita com **named pipes** (e pipes anónimos para o tarifador).

## Programas

| Programa | Função |
|---|---|
| `central` | Gere pedidos e estafetas, anuncia e atribui entregas, controla prazos e atende o administrador |
| `estafeta` | Interface do colaborador: recebe anúncios e aceita/conclui entregas |
| `gerador` | Corre em background e envia pedidos à central |
| `tarifador` | Fornecido pelos docentes (**não incluído neste repositório**); calcula distância e valor |

## Funcionalidades

- Instância única da central (ficheiro de lock com pid e deteção de lock obsoleto).
- Comunicação por named pipes: um pipe para a central e um par por estafeta, criado no registo.
- Mensagens de tipos e tamanhos diferentes, todas com um campo inicial `char tipo[12]`.
- Atribuição segura: no máximo um estafeta fica com cada entrega, mesmo com aceitações simultâneas ou no instante em que o prazo termina.
- Prazos de aceitação por pedido, geridos por uma única thread com `pthread_cond_timedwait` (sem espera ativa).
- Deteção de estafetas desaparecidos e de uma central desaparecida com heartbeats nos dois sentidos (pior caso medido: cerca de 7 s).
- Saída ordeira de estafetas (a entrega em curso volta a ser anunciada com o prazo restante).
- Encerramento ordeiro por `encerra` ou `SIGINT`, sem processos nem recursos pendurados.

## Requisitos

- Linux
- `gcc` e `make`
- Suporte a POSIX threads (`-pthread`)
- O executável `tarifador` fornecido pelos docentes

## Compilar

```bash
make          # compila central, estafeta e gerador
make central  # só a central
make clean    # remove executáveis
```

Targets disponíveis: `all`, `central`, `estafeta`, `gerador`, `clean`.

## Executar

Em **todos os terminais**, define o named pipe da central (o valor tem de ser o mesmo):

```bash
export CENTRAL_PIPE=/tmp/central_pipe
```

Coloca o executável `tarifador` na mesma pasta da central (ou indica-a com `BINDIR`).

```bash
# Terminal 1: administrador
./central -p 30 -m 10

# Terminal 2, 3, ...: um colaborador por terminal
./estafeta ana
./estafeta bruno

# Terminal 4: geradores (correm em background)
INTMIN=5 INTMAX=15 ./gerador 4
```

Para parar um gerador: `pkill -TERM -f "gerador 4"`, ou executa `encerra` na central (os geradores terminam sozinhos).

## Parâmetros

### `central`

| Parâmetro | Origem | Por omissão |
|---|---|---|
| `CENTRAL_PIPE` | variável de ambiente | **obrigatória** |
| `PRAZOACEITA` ou `-p <segundos>` | ambiente / argumento | 30 |
| `MAXESTAFETAS` ou `-m <número>` | ambiente / argumento (máx. 20) | 10 |
| `BINDIR` | variável de ambiente | `.` |

Os argumentos `-p` e `-m` substituem as variáveis de ambiente.

### `estafeta <username>`

Username com letras, dígitos, `_` ou `-` (máximo 19 caracteres). Requer `CENTRAL_PIPE`.

### `gerador <o-meu-id>`

| Parâmetro | Significado | Por omissão |
|---|---|---|
| `<o-meu-id>` | Inteiro de 0 a 2 000 000; id do pedido = `o-meu-id × 1000 + n` | obrigatório |
| `CENTRAL_PIPE` | Named pipe da central | **obrigatória** |
| `INTMIN` / `INTMAX` | Intervalo entre pedidos, em segundos | 2 / 10 |

## Comandos

### Administrador (consola da central)

| Comando | Descrição |
|---|---|
| `pedido <origem> <destino> <peso>` | Simula a chegada de um pedido (debug) |
| `estafetas` | Lista estafetas, estado, entregas e ganhos |
| `pedidos` | Lista pedidos por atribuir (com tempo restante) e em curso |
| `stats` | Pedidos recebidos, atribuídos, concluídos, expirados, perdidos e total faturado |
| `prazo <n>` | Define o prazo de aceitação para os pedidos futuros |
| `encerra` | Encerra o sistema de forma ordeira |

### Colaborador (estafeta)

| Comando | Descrição |
|---|---|
| `aceita <id>` | Tenta aceitar o pedido indicado |
| `entregue` | Dá a entrega em curso por concluída |
| `estado` | Mostra se está livre ou ocupado |
| `ganhos` | Mostra entregas concluídas e total em euros |
| `sai` | Abandona o sistema |

## Arquitetura

```mermaid
flowchart LR
    G[gerador] -- pedido --> CP([CENTRAL_PIPE])
    E[estafeta] -- RegistoEst --> CP
    CP --> C[central]
    C <-- "pipes anónimos (stdin/stdout)" --> T[tarifador]
    C -- "/tmp/ent_user_pid_r" --> E
    E -- "/tmp/ent_user_pid_w" --> C
```

**Threads da central:** consola (principal), leitura do pipe central, uma thread por estafeta, prazos e heartbeats. O estado partilhado é protegido por um único mutex. A central não usa `select`/`poll`.

**Decisões principais:**
- Escritas da central para os estafetas são **não bloqueantes** (`O_NONBLOCK`): um estafeta lento ou parado nunca bloqueia a central.
- A central abre os pipes de leitura com `O_RDWR`, para o `open` não bloquear e nunca receber EOF quando os escritores fecham.
- Cada estafeta é libertado na sua própria thread, que é dona do descritor de leitura.
- Heartbeat de 2 s nos dois sentidos, com timeout de 6 s.

## Estrutura do repositório

```
.
├── central.c / central.h    # main da central, instância única, tarifador, parâmetros
├── core.c / core.h          # estado, threads, named pipes, prazos, heartbeats
├── console.c / console.h    # leitura e validação dos comandos do administrador
├── estafeta.c               # programa do colaborador
├── gerador.c                # gerador de pedidos
├── common.h                 # mensagens, constantes e funções partilhadas
├── makefile
└── Relatorio_Final_SO_2627.pdf
```

## Testes realizados

- Várias aceitações simultâneas do mesmo pedido: nenhuma atribuição repetida.
- Nome de estafeta duplicado e limite máximo de estafetas.
- Expiração de pedidos e resposta coerente a `aceita` após o prazo.
- `kill -9` a um estafeta com entrega em curso (detetado em cerca de 1 s) e central parada com `SIGSTOP` (estafeta termina em cerca de 7 s).
- `sai` com entrega em curso, `SIGINT` e `encerra`, sem processos nem FIFOs por limpar.
- Falta do `tarifador`, central inexistente e segunda instância da central.
- Análise com ThreadSanitizer (central) e AddressSanitizer/UBSan (estafeta), sem avisos.

## Limitações

- O tarifador é consultado de forma síncrona, com um mutex.
- Um único mutex serializa todo o estado (adequado para o máximo de 20 estafetas).
- A unicidade do `o-meu-id` entre geradores não é verificada.
- A expulsão de estafetas pelo administrador (opcional) não foi implementada.

## Autoria e ferramentas de IA

Projeto individual de **Gonçalo Pereira** (ISEC). Foram usadas as ferramentas de IA Gemini e Claude para apoio ao desenvolvimento, testes e documentação, como descrito no relatório. O executável `tarifador` é propriedade dos docentes da unidade curricular.

## Nota académica

Trabalho realizado no âmbito de uma unidade curricular. Se estás a fazer a mesma UC, usa este repositório apenas como referência: o código tem de ser teu e percebido por ti.
