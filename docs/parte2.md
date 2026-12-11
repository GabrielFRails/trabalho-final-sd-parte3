# Trabalho Final de Sistemas Distribuídos — Parte 2: banco replicado

Documento de referência da **Parte 2** (construída sobre a
[Parte 1](parte1.md)), consolidando arquitetura, protocolos, decisões de
projeto, resultados de baseline e os **pontos exatos de extensão para a
Parte 3** (multicast com ordem total).

Na Parte 1, os peers trocavam mensagens sem semântica (`(remetente, número)`)
sobre multicast UDP confiável com ordenação FIFO. Na Parte 2, os peers passam a
ser **agências de um banco replicado** e as mensagens passam a carregar
**operações bancárias**, demonstrando na prática como a ausência de ordem total
provoca divergência de estado entre réplicas.

## Integrantes

- Gabriel Freitas — 202003564
- Wevton Santana — 202103785
- Gabriel Soares — 202301444

## Sumário

1. [Aplicação](#aplicação)
2. [Arquitetura](#arquitetura)
3. [Protocolo](#protocolo)
4. [Fluxo de uma rodada](#fluxo-de-uma-rodada)
5. [Melhorias no código-base](#melhorias-no-código-base)
6. [Execução e automação](#execução-e-automação)
7. [Configuração](#configuração)
8. [Resultados de baseline](#resultados-de-baseline)
9. [Limitações da Parte 2](#limitações-da-parte-2)
10. [Referência técnica para a Parte 3 (ordem total)](#referência-técnica-para-a-parte-3-ordem-total)

## Aplicação

### Cenário

Um banco opera com agências em regiões geográficas distintas. Cada agência
mantém uma réplica completa dos saldos de todas as contas para atender
consultas localmente sem depender de um servidor central. Ao receber uma
operação de um cliente (ou do gerador de carga), a agência envia a operação por
multicast para **todas** as agências, inclusive para si mesma. **Nenhuma
agência altera seu estado no momento do envio**: todas aplicam a operação
apenas quando a camada de grupo a entrega, na ordem de entrega.

A máquina de estados em [`bank.py`](../bank.py) é totalmente determinística e
sem E/S: partindo do mesmo estado inicial e aplicando a mesma sequência de
operações na mesma ordem, duas réplicas chegam necessariamente aos mesmos
saldos e ao mesmo `digest` (SHA-256 dos saldos). Logo, qualquer divergência de
estado decorre exclusivamente da ordem de aplicação.

### Operações

| Operação | Campos do `body` | Efeito | Exemplo no cliente |
|---|---|---|---|
| `DEPOSIT` | `account`, `amount` | soma `amount` ao saldo | `deposit 3 100` |
| `WITHDRAW` | `account`, `amount` | saque; **rejeitado** se `saldo < amount` | `withdraw 3 50.25` |
| `TRANSFER` | `account`, `target`, `amount` | transfere se a origem tem saldo; rejeitada se `account == target` ou saldo insuficiente | `transfer 1 4 300` |
| `INTEREST` | `basis_points` | aplica juros em **todas** as contas: `saldo + saldo * bp // 10_000` | `interest 1.5` |
| `balance` | *(consulta local via gRPC `Query`)* | lê os saldos locais da agência, sem multicast | `balance 3` |

- Todos os valores monetários são inteiros em **centavos** (`MAX_AMOUNT = 10**12`)
  e juros em **pontos-base** (`1% = 100`, `MAX_BASIS_POINTS = 10_000`) com
  divisão inteira, eliminando divergências por arredondamento de ponto
  flutuante.
- Comandos inválidos que chegam à réplica são **rejeitados de forma
  determinística** (não ignorados silenciosamente), garantindo que todas as
  réplicas tomem a mesma decisão.
- Toda rodada inicia com `BANK_ACCOUNTS` contas (padrão `10`) com
  `BANK_INITIAL_CENTS` centavos cada (padrão `100000` = R\$ 1000,00).

### Por que a ordem é crítica

As operações não comutam:

- **Depósito × Juros** (exemplo do livro-texto, Cap. 5): partindo de R\$ 1000,00,
  depósito de R\$ 100,00 seguido de juros de 1% resulta em **R\$ 1111,00**; na
  ordem inversa resulta em **R\$ 1110,00**. Além disso, um único `INTEREST`
  fora de ordem afeta todas as contas simultaneamente.
- **Depósito × Saque/Transferência:** com R\$ 100,00 em conta, depositar
  R\$ 50,00 antes de sacar R\$ 120,00 **aceita** o saque; na ordem inversa o
  saque é **rejeitado**, fazendo réplicas divergirem inclusive sobre quais
  operações foram efetivadas.

A Parte 1 garante entrega **exatamente uma vez** e **ordem FIFO por remetente**,
mas FIFO não impõe uma ordenação relativa entre agências diferentes. Com
latência variável (emulada localmente ou real entre regiões da AWS), cada
réplica intercala as operações de forma diferente e os saldos divergem.

## Arquitetura

### Processos

```mermaid
flowchart LR
    subgraph clientes
        C1[bankClient]
        C2[bankClient]
    end
    subgraph grupo[Grupo de réplicas: multicast UDP confiável + FIFO]
        R0[Réplica 0<br/>agência]
        R1[Réplica 1<br/>agência]
        R2[Réplica 2<br/>agência]
    end
    GM[Group Manager<br/>membros e ids]
    CO[Coordenador<br/>rodadas e auditoria]

    C1 -- "gRPC SubmitCommand / Query" --> R0
    C2 -- "gRPC" --> R2
    R0 <-. "UDP: DATA/ACK" .-> R1
    R1 <-. "UDP" .-> R2
    R0 <-. "UDP" .-> R2
    R0 & R1 & R2 -- "gRPC Register" --> GM
    CO -- "gRPC ListPeers" --> GM
    CO -- "gRPC Prepare / Start / Finish / Abort" --> R0 & R1 & R2
    R0 & R1 & R2 -- "gRPC SubmitReport" --> CO
```

| Processo | Arquivo | Papel |
|---|---|---|
| Réplica (agência) | [`replica.py`](../replica.py) | mantém `Bank`, sobe `GroupChannel` por rodada, recebe comandos de clientes (`SubmitCommand`), gera carga (`Workload`) e aplica entregas em `_apply` |
| Cliente | [`bankClient.py`](../bankClient.py) | CLI para listar agências (`branches`), enviar operações e consultar saldos (`balance`), validando argumentos antes do envio |
| Coordenador | [`coordinator.py`](../coordinator.py) | orquestra rodadas em paralelo (`Prepare`, `Start`, `Finish`, `Abort`), coleta `StateReport` e audita entrega, estado e ordem |
| Group Manager | [`GroupMngr.py`](../GroupMngr.py) | mantém o cadastro de réplicas ativas e atribui IDs estáveis por endereço `(host, udp_port, rpc_port)` |

### Camadas internas de uma réplica

```mermaid
flowchart TB
    A["Aplicação — bank.py / replica.py<br/>Bank.apply(cmd): saldos, aceitação/rejeição, digest"]
    G["Grupo — groupComm.py<br/>GroupChannel: handshake (READY), fim da rodada (STOP)<br/>DeliveryPolicy: FifoDelivery (hold-back queue por remetente)"]
    T["Transporte — reliableUDP.py<br/>ReliableChannel: ACK unicast, backoff exponencial,<br/>descarte de duplicatas, _DelayLine (atraso/jitter emulados)"]
    S[(socket UDP único)]
    A -- "multicast(body, before_send)" --> G
    G -- "deliver(src, seq, body)" --> A
    G --> T --> S
```

Cada camada conhece apenas a camada imediatamente inferior:

1. **`reliableUDP.py` (Transporte):** garante entrega *exatamente uma vez* de
   pacotes confiáveis (`DATA`, `READY`, `STOP`) via ACK unicast, retransmissão
   com backoff exponencial (até `MAX_RETRANSMIT_TIMEOUT = 0.5 s`) e conjunto
   `_seen`, sem interpretar `body` nem ordenar mensagens.
2. **`groupComm.py` (Grupo e política de entrega):** coordena `READY`
   (handshake), `STOP` (término da rodada), numeração sequencial `_next_seq` e
   delega a decisão de quando entregar cada `DATA` à `DeliveryPolicy`. Todas as
   chamadas a `deliver(src, seq, body)` ocorrem serializadas na thread de
   recepção (`group-receiver-{my_id}`).
3. **`bank.py` + `replica.py` (Aplicação):** valida comandos, aplica operações
   em `Bank`, acorda clientes bloqueados em `SubmitCommand` (`_Waiter`) e
   reporta o estado final ao coordenador.

### Mapa de arquivos

| Arquivo | Conteúdo |
|---|---|
| [`bank.py`](../bank.py) | máquina de estados determinística: `validate`, `Bank.apply`, `digest`, `describe`, `money` |
| [`workload.py`](../workload.py) | gerador de operações aleatórias determinístico por `(seed, branch_id, n_accounts)` |
| [`groupComm.py`](../groupComm.py) | `DeliveryPolicy`, `FifoDelivery`, `GroupChannel` |
| [`reliableUDP.py`](../reliableUDP.py) | `ReliableChannel`, `_DelayLine`, `ChannelStats`, `encode`/`decode` |
| [`replica.py`](../replica.py) | `Round`, `_Waiter`, `PeerServicer` (servidor gRPC `Peer`) |
| [`coordinator.py`](../coordinator.py) | `ReportCollector`, chamadas paralelas (`call_all`), métricas (`fifo_violations`, `count_inversions`, `order_difference`, `divergent_accounts`) |
| [`bankClient.py`](../bankClient.py) | cliente CLI com validação prévia (`cents`, `basis_points`, `address`, `build_command`) |
| [`GroupMngr.py`](../GroupMngr.py) | servidor gRPC `GroupManager` com IDs estáveis |
| [`rpcClient.py`](../rpcClient.py) | abertura de canais gRPC, conversão comando ↔ protobuf, formatação de erros |
| [`constMP.py`](../constMP.py) | leitura de todas as variáveis de ambiente e `configure_logging()` |
| [`protos/mpcomm.proto`](../protos/mpcomm.proto) | contrato gRPC; stubs `mpcomm_pb2*.py` gerados por [`gen_proto.sh`](../gen_proto.sh) |
| [`run_local.sh`](../run_local.sh) | executa rodadas automáticas locais com um único comando |
| [`aws/run_replica.sh`](../aws/run_replica.sh) | sobe uma réplica numa EC2 (descobre IP público via IMDSv2) |
| [`aws/lab.sh`](../aws/lab.sh) | automação AWS via SSH/rsync (check, deploy, setup, start, run, collect, summary, stop) |
| [`aws/parse_results.py`](../aws/parse_results.py) | gera tabelas Markdown a partir de `coordinator.out` |
| [`Makefile`](../Makefile) | atalhos `make venv`, `make test`, `make local` e `make aws-*` |
| [`.env.example`](../.env.example) | modelo de variáveis do laboratório AWS (copiar para `.env`) |
| [`test_mpcomm.py`](../test_mpcomm.py) | suíte com 32 testes unitários (`python3 -m unittest -v`) |

## Protocolo

### Multicast UDP entre réplicas

Os datagramas seguem o formato JSON da [Parte 1](parte1.md#formato-dos-pacotes),
acrescido do campo opcional `body` (objeto JSON) exclusivamente em pacotes
`DATA`:

```json
{"t": "DATA", "exp": 4, "src": 1, "seq": 7, "dst": 2,
 "body": {"op": "TRANSFER", "account": 1, "target": 4, "amount": 30000}}
{"t": "ACK",  "exp": 4, "src": 2, "seq": 7, "dst": 2, "ack_t": "DATA"}
```

- `RELIABLE_TYPES = ("DATA", "READY", "STOP")`: recebem `ACK` unicast de volta
  ao endereço de origem do datagrama e são retransmitidos até confirmação ou
  `UDP_MAX_RETRIES`.
- `decode(raw)` descarta datagramas malformados, tipos desconhecidos, campos
  não inteiros (`exp`, `src`, `seq`, `dst`), `ACK` com `ack_t` inválido ou
  `body` fora de `DATA` / que não seja `dict`.
- Com atraso emulado (`UDP_DELAY_MS` / `UDP_JITTER_MS`), `ReliableChannel`
  ajusta automaticamente o prazo inicial de retransmissão para
  `retransmit_timeout + 2 * (delay + jitter)` para evitar retransmissões
  espúrias.

### Serviços gRPC ([`protos/mpcomm.proto`](../protos/mpcomm.proto))

| Serviço | Métodos | Clientes |
|---|---|---|
| `GroupManager` | `Register(PeerInfo) -> RegisterReply(id)`, `ListPeers`, `Unregister`, `Stop` | réplicas, coordenador, `bankClient` |
| `Peer` | `PrepareExperiment(PrepareRequest)`, `StartExperiment`, `FinishExperiment`, `AbortExperiment`, `Stop` | coordenador |
| `Peer` | `SubmitCommand(Command) -> CommandReply`, `Query -> QueryReply` | `bankClient` |
| `Coordinator` | `SubmitReport(StateReport)` | réplicas |

Observações importantes do contrato:

- `PrepareRequest` leva `experiment_id`, `n_ops`, `seed` e `interactive`.
- `SubmitCommand` bloqueia na réplica (até o deadline do gRPC) usando `_Waiter`
  registrado via `before_send` em `GroupChannel.multicast(...)`, só respondendo
  após a **própria réplica** aplicar a operação na ordem entregue pelo grupo.
- `StateReport` carrega `peer_id`, `experiment_id`, `originated`, `applied`
  (lista de `AppliedOp` na ordem aplicada), `balances`, `digest`, `stats`
  (`PeerStats`) e `held` (mensagens retidas na fila da política de entrega).

## Fluxo de uma rodada

```mermaid
sequenceDiagram
    participant CO as Coordenador
    participant GM as Group Manager
    participant R as Réplicas (todas)
    participant CL as bankClient
    CO->>GM: ListPeers
    CO->>R: PrepareExperiment(rodada, n_ops, seed, interactive) [paralelo]
    Note over R: Bank inicial, socket UDP, GroupChannel + FifoDelivery
    CO->>R: StartExperiment [paralelo]
    R-->>R: READY (multicast) até handshake_complete
    alt automático (N)
        R-->>R: DATA(operação) x n_ops (multicast com pausa aleatória)
    else interativo (i)
        CL->>R: SubmitCommand(op)
        R-->>R: DATA(op) (multicast)
        R->>CL: CommandReply após _apply local
        CO->>R: FinishExperiment (operador pressiona Enter)
    end
    R-->>R: STOP(qtd enviada) (multicast)
    Note over R: delivery_complete + wait_until_acked
    R->>CO: SubmitReport(saldos, digest, applied, stats, held)
    Note over R: linger de 2 s respondendo ACKs pendentes
    Note over CO: check_delivery, compare_states, compare_orders, print_udp_stats
```

Ao final da rodada, cada réplica também grava
`replica<ID>_round<R>.json` com `branch`, `round`, `digest`, `balances` e a
lista ordenada de operações aplicadas. O coordenador audita:

1. **Entrega (Parte 1):** operações faltantes, duplicadas e violações FIFO.
2. **Estado:** agrupa réplicas por `digest`; se houver mais de um digest, lista
   as contas divergentes e os saldos lado a lado.
3. **Ordem:** compara cada réplica com a de menor `id`, reportando a primeira
   posição divergente, a quantidade de pares invertidos (distância de Kendall
   tau via *merge sort* em $O(n \log n)$) e quantas operações foram aceitas em
   uma réplica e rejeitadas na outra.

## Melhorias no código-base

| # | Antes (Parte 1) | Depois (Parte 2) |
|---|---|---|
| M1 | `MessageHandler` concentrava recepção, handshake, FIFO, fim de rodada e log | Separação em camadas: `GroupChannel` (grupo) e `DeliveryPolicy` (`FifoDelivery`) em `groupComm.py` |
| M2 | `DATA` carregava apenas `(src, seq)` | Campo `body` (objeto JSON) validado em `reliableUDP.decode`; transporte agnóstico à aplicação |
| M3 | ID do peer era a posição na lista montada pelo coordenador | `GroupManager.Register` atribui ID estável por `(host, udp_port, rpc_port)` |
| M4 | `Prepare`/`Start` chamados sequencialmente | Chamadas paralelas em `coordinator.call_all` com `ThreadPoolExecutor` e agregação de erros |
| M5 | Um `print` por mensagem | `logging` estruturado com timestamp em milissegundos e `LOG_LEVEL` (`DEBUG`/`INFO`/`WARNING`) |
| M6 | Divergência de ordem só aparecia na AWS ou sob perda | `_DelayLine` com `UDP_DELAY_MS` + `UDP_JITTER_MS` e ajuste automático do prazo de ACK |
| M7 | Métrica posicional sensível a deslocamentos | Digest SHA-256, contas divergentes, 1ª posição diferente, pares invertidos ($O(n \log n)$), divergência de aceitação |
| M8 | `PrepareExperiment(n_messages=0)` significava encerrar | RPC `Stop` explícita; módulos renomeados conforme papel (`replica.py`, `coordinator.py`) |
| M9 | `bankClient.py` deixava valores inválidos chegarem ao protobuf/rede | Validação prévia de valores/taxas (`inf`, `nan`, precisão), `HOST:PORT`, contas e limites em `bankClient.py`, coberta por `BankClientTest` |

Os mecanismos de tolerância a falhas da [Parte 1](parte1.md#tratamento-de-falhas)
foram preservados: deadlines em todas as RPCs (`RPC_CALL_TIMEOUT`), abort por
timeout (`RPC_LOG_WAIT_TIMEOUT`), descarte de pacotes/relatórios de rodadas
antigas via `experiment_id` e linger de 2 s (`_LINGER`) para ACKs finais.

## Execução e automação

### Fluxo local

```bash
make venv                                              # cria .venv e instala requirements.txt
make test                                              # roda os 32 testes unitários
make local PEERS=5 OPS=50 ROUNDS=3                     # executa ./run_local.sh 5 50 3
UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 3 30   # reproduz divergência localmente
```

Para demonstração interativa, sobe-se `GroupMngr.py`, 3 instâncias de
`replica.py` em portas distintas e `coordinator.py` (digitando `i`), enviando
operações concorrentes via `bankClient.py`.

### Fluxo AWS (duas regiões)

Automatizado via [`Makefile`](../Makefile) + [`aws/lab.sh`](../aws/lab.sh),
configurado pelo arquivo `.env` (copiado de [`.env.example`](../.env.example)):

```bash
cp .env.example .env
chmod 400 ~/.ssh/sua-chave-us-east-1.pem ~/.ssh/sua-chave-us-west-2.pem
make aws-check    # valida SSH, .venv e mede RTT intra e inter-região
make aws-setup    # deploy (rsync) + cria .venv e instala dependências nas EC2
make aws-all      # deploy -> start -> run -> collect -> stop
```

Os artefatos coletados por `make aws-collect` ficam em `results/<timestamp>/`
(`coordinator.out`, `groupmngr.out`, `branches.txt`, `metadata.txt`,
`summary.md` e `replicas/<label>_<região>_<ip>/`). Também há suporte a modo
interativo na AWS (`make aws-interactive` e `make aws-client ARGS="..."`) e a
sobrescrita pontual de parâmetros na linha de comando
(`AWS_ROUNDS="30 30" WORKLOAD_SEED=7 make aws-run`).

## Configuração

Além das variáveis da [Parte 1](parte1.md#configuração), a Parte 2 adiciona:

| Variável | Padrão | Lida por | Finalidade |
|---|---:|---|---|
| `UDP_DELAY_MS` | `0` | réplica | atraso fixo por datagrama enviado (ms) |
| `UDP_JITTER_MS` | `0` | réplica | atraso aleatório adicional `0..UDP_JITTER_MS` (ms) |
| `BANK_ACCOUNTS` | `10` | réplica, cliente | número de contas (deve ser igual em todos) |
| `BANK_INITIAL_CENTS` | `100000` | réplica | saldo inicial por conta em centavos (deve ser igual em todos) |
| `WORKLOAD_SEED` | aleatória | coordenador | fixa a carga entre rodadas/execuções |
| `LOG_LEVEL` | `INFO` | todos | `DEBUG`, `INFO` ou `WARNING` |

Para automação na AWS, o `.env` define ainda `AWS_SSH_USER`, `AWS_REMOTE_DIR`,
`AWS_US_EAST_1_SSH_KEY`, `AWS_US_WEST_2_SSH_KEY`, `AWS_SERVER_REGION`,
`AWS_SERVER_IP`, `AWS_SERVER_SSH_KEY` (opcional), `AWS_US_EAST_1_REPLICA_IPS`,
`AWS_US_WEST_2_REPLICA_IPS`, `AWS_ROUNDS` e `RESULTS_DIR`, além de repassar os
parâmetros de rede/timeout/banco às instâncias EC2.

## Resultados de baseline

Estes resultados servem como **linha de base (FIFO sem ordem total)** para
comparação direta com a Parte 3 (ordem total via relógios de Lamport) e a
Parte 4.

### Testes automáticos

`python3 -m unittest -v` executa **32 testes** (~6 s) em 10 classes em
[`test_mpcomm.py`](../test_mpcomm.py): `DecodeTest`, `ReliableChannelTest`,
`FifoMetricTest`, `DelayTest`, `FifoDeliveryTest`, `GroupChannelTest`,
`BankTest`, `WorkloadTest`, `OrderMetricsTest` e `BankClientTest`.

### Baseline local (3 réplicas, 30 ops/agência = 90 ops/réplica, `WORKLOAD_SEED=7`)

| Cenário | Rodada | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. ag. 0) | Aceita × rejeitada |
|---|---:|---|---:|---:|---|---|
| sem atraso nem perda | 1 | 0 / 0 / 0 | 1 | 0 | – | – |
| sem atraso nem perda | 2 | 0 / 0 / 0 | 2 | 2 | 0 e 2 de 4.005 | 0 |
| sem atraso nem perda | 3 | 0 / 0 / 0 | 1 | 0 | – | – |
| atraso 40 ms + jitter 60 ms | 1 | 0 / 0 / 0 | 3 | 6 | 44 e 39 de 4.005 | 1 e 1 |
| atraso 40 ms + jitter 60 ms | 2 | 0 / 0 / 0 | 3 | 7 | 38 e 36 de 4.005 | 0 e 0 |
| atraso 40 ms + jitter 60 ms | 3 | 0 / 0 / 0 | 3 | 10 | 45 e 46 de 4.005 | 0 e 0 |
| 20% de perda simulada | 1 | 0 / 0 / 0 | 3 | 10 | 578 e 553 de 4.005 | 4 e 3 |

### Baseline AWS em duas regiões (`us-east-1` × `us-west-2`)

Configuração: 6 réplicas — 3 em `us-east-1` (agências `0`, `1`, `2`) e 3 em
`us-west-2` (agências `3`, `4`, `5`) — + 1 instância servidor em `us-east-1`.
RTT mediano (TCP porta 22): **0,32 ms** intra-região contra **57,85 ms**
inter-região (~180×). Parâmetros: `WORKLOAD_SEED=7`,
`UDP_RETRANSMIT_TIMEOUT=0.3`, `UDP_LOSS_RATE=0.0`, `PEER_SEND_MIN_MS=10`,
`PEER_SEND_MAX_MS=100`, 10 contas de R\$ 1000,00.

| Rodada | Ops / agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. ag. 0) | Aceita × rejeitada | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | 0 / 0 / 0 | 3 de 6 | 8 de 10 | 0–46 de 435 (0,0%–10,6%) | 0 | 0,7 s |
| 2 | 10 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 1–87 de 1.770 (0,1%–4,9%) | 0 | 1,0 s |
| 3 | 30 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 8–271 de 16.110 (0,0%–1,7%) | 0–2 | 2,1 s |
| 4 | 50 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 12–450 de 44.850 (0,0%–1,0%) | 0–10 | 3,5 s |
| 5 | 100 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 20–992 de 179.700 (0,0%–0,6%) | 0–9 | 6,0 s |
| 6 | 200 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 40–1.827 de 719.400 (0,0%–0,3%) | 2–33 | 11,9 s |
| 7 | 500 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 106–4.630 de 4.498.500 (0,0%–0,1%) | 8–58 | 29,1 s |
| 8 | 1000 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 224–9.492 de 17.997.000 (0,0%–0,1%) | 28–79 | 57,3 s |

Principais observações do baseline:

- Em todas as rodadas houve `retransmissions=0`, `duplicates=0`, `gave_up=0`,
  `held=0` e 0 violações FIFO.
- A partir de 30 ops/agência todas as 10 contas divergem; a partir de 100
  ops/agência todas as 6 réplicas terminam com digests distintos (`6 de 6`).
- As réplicas de `us-west-2` (`3`, `4`, `5`) acumulam cerca de **40× mais
  inversões** em relação à agência 0 (`us-east-1`) do que as réplicas locais
  (`1`, `2`), chegando a **79 divergências de aceitação/rejeição** na rodada 8.

## Limitações da Parte 2

- **FIFO não garante consistência de réplicas:** objetivo demonstrado nesta
  parte e problema a ser resolvido na Parte 3.
- **Leituras locais (`Query`):** refletem o estado local no instante da
  consulta; mesmo com ordem total na Parte 3, uma leitura no meio da rodada
  pode refletir um prefixo mais curto que o de outra réplica.
- **Grupo estático por rodada:** membros fixados no `PrepareExperiment`; não há
  heartbeat nem reconfiguração dinâmica em caso de queda de réplica.
- **Estado em memória por rodada:** cada rodada reinicia os saldos para manter
  comparabilidade experimental.
- **Comunicação sem autenticação/TLS:** gRPC `insecure` e UDP sem assinatura.

## Referência técnica para a Parte 3 (ordem total)

Conforme [`docs/especificacao_trabalho_final.md`](especificacao_trabalho_final.md),
a **Parte 3** projeta e implementa um mecanismo de coordenação baseado em
**ordenação total de mensagens** (relógios lógicos de Lamport, Cap. 5 do
livro-texto) e verifica sua eficácia para manter a consistência entre as
réplicas.

Esta seção mapeia exatamente o que já está pronto na base da Parte 2 e onde
entram as alterações da Parte 3.

### 1. O que pode ser reutilizado sem mudanças

- **[`bank.py`](../bank.py):** máquina de estados determinística — se todas as
  réplicas entregarem a mesma sequência de operações, `Bank` garante saldos e
  `digest` idênticos.
- **[`workload.py`](../workload.py), [`bankClient.py`](../bankClient.py),
  [`GroupMngr.py`](../GroupMngr.py):** não dependem da política de ordenação.
- **[`coordinator.py`](../coordinator.py):** já verifica entrega exata, FIFO,
  `digest` (deve passar a imprimir `Replica states: CONSISTENT`), contas
  divergentes e pares invertidos. Opcionalmente pode ganhar exibição de novos
  contadores de controle (ex.: mensagens de ACK de Lamport) para comparação de
  custo com a Parte 4.
- **[`Makefile`](../Makefile), [`aws/lab.sh`](../aws/lab.sh),
  [`aws/parse_results.py`](../aws/parse_results.py) e `.env`:** reutilizáveis
  para rodar o mesmo experimento com `WORKLOAD_SEED=7` e comparar diretamente
  com a tabela de [Baseline AWS](#baseline-aws-em-duas-regiões-us-east-1--us-west-2).

### 2. Separação entre ACK de transporte e ACK de Lamport

> **Ponto crítico de projeto:** o `ACK` existente em
> [`reliableUDP.py`](../reliableUDP.py) é um **ACK de transporte unicast**
> (enviado apenas de volta ao remetente para confirmar o recebimento do
> datagrama UDP). No algoritmo de multicast totalmente ordenado com relógios de
> Lamport (Cap. 5), ao receber uma mensagem de dados cada processo precisa
> **multicastar um ACK lógico (carimbado com seu relógio) para todos os
> membros do grupo**, para que todos saibam quando uma mensagem no topo da fila
> já foi vista por todo o grupo.

Portanto, o ACK de Lamport **não substitui** o ACK de transporte: ele trafega
**sobre** o `ReliableChannel` como um pacote confiável da camada de grupo (por
exemplo, um novo tipo em `RELIABLE_TYPES`, como `LAMPORT_ACK` / `ORDER_ACK`, ou
uma mensagem de controle dedicada).

### 3. Pontos de extensão em [`reliableUDP.py`](../reliableUDP.py)

1. **Tipos confiáveis e validação (`RELIABLE_TYPES`, `decode`):**
   - Hoje `RELIABLE_TYPES = (DATA, READY, STOP)` e `decode()` valida apenas
     `exp`, `src`, `seq`, `dst`, `ack_t` e `body` (restrito a `DATA`).
   - Se a Parte 3 adicionar um tipo confiável para o ACK lógico de Lamport (ou
     um campo `ts` inteiro no pacote `DATA` / `ORDER_ACK`), atualizar
     `RELIABLE_TYPES`, `decode()` e `ReliableChannel._send_reliable()`.
2. **Chave de `_pending` e `_seen`:**
   - Em `ReliableChannel`, pacotes pendentes são indexados por
     `(dst, packet_type, seq)` e duplicatas por `(packet_type, src, seq)`.
   - Logo, qualquer novo tipo confiável multicastado por um processo precisa
     usar um `seq` **único e monotônico por `(src, packet_type)`** (por
     exemplo, um contador próprio de `ORDER_ACK`s enviados por aquele processo,
     levando o identificador `(orig_src, orig_seq)` e o `ts` da mensagem
     confirmada em campos extras ou no `body`). Nunca reutilizar `orig_seq`
     como `seq` do pacote `ORDER_ACK`, pois dois remetentes diferentes podem
     ter o mesmo `orig_seq`.
3. **Estatísticas (`ChannelStats`):**
   - `data_sent` hoje conta apenas `packet_type == DATA`. Vale adicionar um
     contador separado (ex.: `control_sent` ou `order_acks_sent`) para medir o
     custo de coordenação da Parte 3 (e compará-lo com a solução mais leve da
     Parte 4).

### 4. Evolução de `DeliveryPolicy` e `GroupChannel` em [`groupComm.py`](../groupComm.py)

A interface atual de `DeliveryPolicy` foi desenhada pensando em políticas
puramente passivas (`FifoDelivery`):

```python
class DeliveryPolicy:
    def on_receive(self, src, seq, body): ...
    def delivered_count(self, src): ...
```

Para implementar `TotalOrderDelivery` (Lamport, Cap. 5), essa fronteira precisa
acomodar quatro requisitos que não existiam no FIFO:

1. **Relógio lógico compartilhado entre envio e recepção:**
   - No envio de `DATA`: incrementar o relógio lógico $L_i \leftarrow L_i + 1$ e
     carimbar o pacote com `ts = L_i`.
   - Na recepção de qualquer pacote carimbado (`DATA` ou `ORDER_ACK`):
     atualizar $L_i \leftarrow \max(L_i, ts) + 1$.
   - **Concorrência:** `GroupChannel.multicast()` roda na thread do gerador de
     carga ou nas threads do servidor gRPC (`SubmitCommand`), enquanto
     `_handle()` roda na thread `group-receiver-{my_id}`. O relógio lógico e a
     fila de entrega precisam ser protegidos por lock (ou `GroupChannel` passa
     a consultar a política sob lock ao montar o pacote antes do envio).
2. **Emissão de `ORDER_ACK` ao receber `DATA`:**
   - Ao receber um `DATA` `(src, seq, ts, body)`, o processo insere a mensagem na
     fila de prioridade ordenada por `(ts, src)` (desempate determinístico pelo
     ID estável do Group Manager), atualiza $L_i$ e **faz multicast de um
     `ORDER_ACK`** para todos os membros do grupo (incluindo a si mesmo, ou
     contabilizando a própria confirmação localmente).
   - A política pode receber um callback de envio (ex.: `send_ack`) no
     construtor, ou `GroupChannel` delegar o gancho `on_send` / `on_control` à
     política, mantendo `FifoDelivery` compatível.
3. **Condição de entrega da cabeça da fila (regra de Lamport):**
   - A fila é ordenada pela chave `(ts, src)` (e, se necessário, `seq` como
     critério secundário para mensagens do mesmo remetente, embora $L_i$ seja
     estritamente crescente por processo).
   - Uma mensagem `m` no topo da fila só pode ser entregue à aplicação quando:
     - ela foi confirmada (`ORDER_ACK`) por **todos** os `member_ids` do grupo
       (ou, equivalentemente, o processo já recebeu uma mensagem/ACK de cada
       membro com timestamp maior que `m.ts`, assumindo comunicação FIFO por
       remetente — atenção: lembre que `ReliableChannel` entrega pacotes na
       ordem de chegada da rede, **não** em FIFO! Portanto, se a regra de
       entrega depender da propriedade FIFO entre pares de processos, é preciso
       preservar o sequenciamento FIFO antes de processar timestamps, ou usar a
       condição explícita de confirmação de `m` por todos os membros combinada
       com o avanço de relógio de todos os membros).
   - **Atenção especial a `ReliableChannel` não ser FIFO:** em redes com perda
     ou jitter (`UDP_LOSS_RATE > 0` ou `UDP_JITTER_MS > 0`), um `ORDER_ACK` de
     um processo $P_j$ com timestamp `t2` pode chegar antes de um `DATA`
     anterior de $P_j$ com timestamp `t1 < t2` se o `DATA` foi atrasado ou
     retransmitido! Verificar esse cenário nos testes unitários com
     `delay_ms`/`jitter_ms` e `loss_rate=0.3` é fundamental — manter uma camada
     FIFO por remetente (ou sequenciamento de envio unificado por remetente)
     evita entregar uma mensagem antes de uma anterior com timestamp menor que
     ainda está em trânsito.
4. **Condição de término da rodada (`_check_complete` e `wait_until_acked`):**
   - `GroupChannel._check_complete()` verifica se todos enviaram `STOP` e se
     `policy.delivered_count(src) >= count` para todos os remetentes. Como toda
     mensagem `DATA` gerará `ORDER_ACK`s de todos os membros vivos, todas as
     mensagens na fila serão eventualmente liberadas e `delivery_complete` será
     sinalizado sem alterar `STOP`.
   - Em seguida, `replica.py` chama `group.wait_until_acked(...)` e mantém o
     socket aberto por `_LINGER = 2.0 s`, garantindo que os últimos
     `ORDER_ACK`s confiáveis também cheguem aos demais membros antes do
     encerramento do socket.

### 5. Injeção da política, configuração e testes

- **Seleção configurável ([`constMP.py`](../constMP.py) e
  [`replica.py`](../replica.py)):** adicionar uma variável de ambiente (ex.:
  `DELIVERY_ORDER=total`, aceitando `fifo` e `total`) para instanciar
  `TotalOrderDelivery` ou `FifoDelivery` em `Round.__init__` ao criar
  `GroupChannel(..., policy=...)`. Isso permite executar testes A/B (FIFO vs.
  Ordem Total) com o mesmo código e a mesma `WORKLOAD_SEED`.
- **Contrato gRPC ([`protos/mpcomm.proto`](../protos/mpcomm.proto)):** caso
  sejam adicionados novos contadores em `PeerStats` ou campos em `StateReport`
  (por exemplo, `order_acks_sent` ou `delivery_order`), lembrar de regenerar os
  stubs com `sh gen_proto.sh` dentro do `.venv`.
- **Timeouts em modo interativo:** com ordem total, `SubmitCommand` passa a
  esperar ao menos um RTT completo do grupo (propagação do `DATA` + recepção
  dos `ORDER_ACK`s de todas as réplicas). Entre regiões (~60 ms RTT) isso cabe
  com folga em `RPC_CALL_TIMEOUT=15`, mas em testes locais com perda alta pode
  exigir atenção.
- **Testes recomendados para [`test_mpcomm.py`](../test_mpcomm.py):**
  1. Testes unitários de `TotalOrderDelivery`: desempate por `(ts, src)`,
     retenção até confirmação de todos os membros e atualização do relógio de
     Lamport.
  2. Teste de integração com 3+ `GroupChannel` reais no loopback sob
     **`delay_ms` + `jitter_ms` + `loss_rate=0.3`**, alimentando instâncias de
     `Bank` e comprovando que **todas as réplicas terminam com a mesma ordem
     exata de aplicação e o mesmo `digest`** (0 inversões, 0 contas
     divergentes).
  3. Teste específico de regressão para o cenário de **reordenação de rede**
     (um `ORDER_ACK` com timestamp maior chegando antes de um `DATA` atrasado
     do mesmo remetente com timestamp menor).

### 6. Checklist de validação comparativa na Parte 3

Ao finalizar a Parte 3, repetir os cenários da seção
[Resultados de baseline](#resultados-de-baseline) com `WORKLOAD_SEED=7` e
conferir:

| Métrica | Parte 2 (FIFO — baseline) | Esperado na Parte 3 (Ordem Total) |
|---|---|---|
| Faltando / duplicadas / violações FIFO | `0 / 0 / 0` | `0 / 0 / 0` |
| Estados distintos (local com atraso/perda e AWS) | até `3 de 3` (local) e `6 de 6` (AWS) | sempre **`1 de N` (`CONSISTENT`)** |
| Contas divergentes | até `10 de 10` | sempre **`0 de 10`** |
| Pares invertidos | até `9.492` na AWS (rodada 8) | sempre **`0`** |
| Aceita × rejeitada diferente | até `79` na AWS (rodada 8) | sempre **`0`** |
| Overhead de mensagens e tempo de rodada | 0 ACKs lógicos; 0,7 s a 57,3 s (AWS) | medir aumento de mensagens de controle (`N²` por operação) e latência para servir de referência à Parte 4 |
