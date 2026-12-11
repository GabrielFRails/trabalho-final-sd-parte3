# Trabalho Final de Sistemas Distribuídos — Parte 3: coordenação com ordenação total de mensagens

Continuação iterativa da [Parte 2](docs/parte2.md) (banco replicado sobre
multicast UDP confiável + FIFO) e da [Parte 1](docs/parte1.md) (migração para
gRPC, confiabilidade UDP e ordenação FIFO).

Na Parte 2, demonstramos na prática que **entrega confiável + ordem FIFO por
remetente não bastam** para manter consistentes réplicas de uma base de dados
quando há operações que não comutam (como depósitos, juros, saques e
transferências). Nesta **Parte 3**, projetamos e implementamos um **mecanismo
de coordenação baseado em ordenação total de mensagens com relógios lógicos de
Lamport** (Tanenbaum & van Steen, Cap. 5) e verificamos experimentalmente sua
eficácia e seu custo de comunicação.

## Integrantes

- Gabriel Freitas — 202003564
- Wevton Santana — 202103785
- Gabriel Soares — 202301444

## Sumário

1. [Problema e aplicação (resumo da Parte 2)](#problema-e-aplicação-resumo-da-parte-2)
2. [Mecanismo de coordenação: ordem total com relógios de Lamport](#mecanismo-de-coordenação-ordem-total-com-relógios-de-lamport)
3. [Arquitetura e evoluções da Parte 2 para a Parte 3](#arquitetura-e-evoluções-da-parte-2-para-a-parte-3)
4. [Protocolo](#protocolo)
5. [Execução e configuração](#execução-e-configuração)
6. [Resultados experimentais](#resultados-experimentais)
7. [Considerações sobre garantia de consistência](#considerações-sobre-garantia-de-consistência)
8. [Limitações e ponte para a Parte 4](#limitações-e-ponte-para-a-parte-4)

---

## Problema e aplicação (resumo da Parte 2)

Cada réplica representa uma **agência de um banco replicado** com uma cópia
completa de todas as contas (`BANK_ACCOUNTS=10`, saldo inicial de R\$ 1000,00 em
centavos inteiros). Ao receber uma operação (`DEPOSIT`, `WITHDRAW`, `TRANSFER`
ou `INTEREST`), a agência a envia por multicast a **todas** as agências
(inclusive a si mesma) e **só altera seus saldos quando a camada de grupo
entrega a operação**.

A máquina de estados ([`bank.py`](bank.py)) é totalmente determinística e sem
ponto flutuante: partindo do mesmo estado inicial, duas réplicas terminam com
saldos e `digest` (SHA-256) idênticos **se aplicarem a mesma sequência de
operações na mesma ordem**. Como as operações não comutam:

- **Depósito × Juros** (exemplo do livro-texto, Cap. 5): depósito de R\$ 100,00
  antes de juros de 1% resulta em **R\$ 1111,00**; na ordem inversa,
  **R\$ 1110,00**. Além disso, um `INTEREST` fora de ordem afeta todas as contas
  ao mesmo tempo.
- **Depósito × Saque/Transferência:** a ordem determina se o saldo é suficiente
  ou se a operação é **rejeitada**, gerando divergência inclusive sobre quais
  transações foram efetivadas.

Detalhes completos da aplicação e dos experimentos de linha de base (FIFO) estão
documentados em [`docs/parte2.md`](docs/parte2.md).

---

## Mecanismo de coordenação: ordem total com relógios de Lamport

A solução implementada em [`TotalOrderDelivery`](groupComm.py) segue o algoritmo
de **multicast totalmente ordenado com relógios lógicos de Lamport** (Cap. 5),
adaptado para operar sobre o transporte UDP confiável (`ReliableChannel`) sem
alterar a aplicação bancária.

### 1. Relógio lógico e ordenação global

Cada processo $P_i$ mantém um contador inteiro $L_i$ (inicializado em `0`) e
segue as regras de Lamport:

1. **Envio de `DATA`:** antes de enviar uma operação ao grupo, $P_i$ faz
   $L_i \leftarrow L_i + 1$ e carimba o pacote com `ts` $= L_i$.
2. **Recepção de `DATA` ou `ORDER_ACK`:** ao processar qualquer pacote carimbado
   com timestamp $ts$, $P_i$ atualiza $L_i \leftarrow \max(L_i, ts) + 1$.
3. **Emissão de `ORDER_ACK`:** ao processar um `DATA` $(src, seq, ts)$, $P_i$
   insere a operação na **fila de prioridade (*hold-back queue*)** ordenada pela
   chave `(ts, src, seq)`, incrementa novamente $L_i \leftarrow L_i + 1$ e faz
   **multicast de um `ORDER_ACK`** para todos os membros do grupo (inclusive
   para si mesmo), confirmando o recebimento de `(orig_src=src, orig_seq=seq)`.
4. **Regra de entrega:** enquanto a operação no **topo** (menor chave
   `(ts, src, seq)`) da fila de prioridade possuir `ORDER_ACK` de **todos** os
   membros do grupo, ela é removida da fila e entregue à máquina de estados
   `Bank`.

O desempate por `src` (ID estável atribuído pelo `GroupManager`) garante que
duas operações concorrentes com o mesmo carimbo lógico `ts` sejam ordenadas da
mesma maneira em todas as réplicas.

### 2. Separação entre ACK de transporte e ACK lógico (`ORDER_ACK`)

É fundamental distinguir os dois tipos de confirmação presentes no sistema:

| Camada | Pacote | Destino | Função |
|---|---|---|---|
| Transporte (`reliableUDP.py`) | `ACK` | **Unicast** (volta só ao remetente) | Garantir entrega *exatamente uma vez* do datagrama UDP (retransmissão + descarte de duplicatas). |
| Grupo (`groupComm.py`) | `ORDER_ACK` | **Multicast** (para todos os $N$ membros) | Informar a todo o grupo que $P_i$ já recebeu o `DATA` e avançou seu relógio para além de `ts`. |

O `ORDER_ACK` trafega **sobre** o `ReliableChannel` como um pacote confiável
(portanto também recebe `ACK` unicast de transporte e é retransmitido em caso de
perda).

### 3. Por que uma fila FIFO unificada (`fseq`) é indispensável

O algoritmo clássico de Lamport assume que **mensagens de um mesmo remetente
chegam na ordem em que foram enviadas** (canais confiáveis e FIFO). Contudo,
`ReliableChannel` garante entrega *exatamente uma vez*, **não** entrega em ordem
FIFO: sob perda (`UDP_LOSS_RATE > 0`) ou jitter (`UDP_JITTER_MS > 0`), um
datagrama mais novo pode ultrapassar um datagrama anterior retransmitido ou mais
atrasado.

Sem uma camada FIFO unificada abrangendo **`DATA` e `ORDER_ACK`** de cada
remetente, ocorreria a seguinte violação de ordem total:

```mermaid
sequenceDiagram
    participant P0 as Agência 0
    participant P1 as Agência 1
    participant P2 as Agência 2

    P0--xP2: DATA m0 (ts=1, fseq=0) [atrasado / perdido]
    P1->>P0: DATA m1 (ts=2, fseq=0)
    P1->>P2: DATA m1 (ts=2, fseq=0)
    Note over P0: L0 = max(1,2)+1 = 3
    P0->>P2: ORDER_ACK(m1) (ts=4, fseq=1)
    Note over P2: Buffer FIFO de P0 espera fseq=0!<br/>Retém ORDER_ACK(m1) (fseq=1).<br/>m1 NÃO é entregue antes de m0.
    P0->>P2: DATA m0 (ts=1, fseq=0) [retransmissão chega]
    Note over P2: Processa fseq=0 (m0 entra na frente de m1 no heap),<br/>depois libera fseq=1 (ORDER_ACK de m1).
    Note over P2: Entrega garantida: m0 (ts=1), depois m1 (ts=2)!
```

Por isso, `TotalOrderDelivery` atribui a cada pacote enviado por $P_i$ (seja
`DATA` ou `ORDER_ACK`) uma sequência monotônica unificada `fseq = 0, 1, 2, ...`
alocada atomicamente sob o mesmo lock do relógio lógico. No receptor, cada
remetente possui um buffer FIFO indexado por `fseq`: um `ORDER_ACK` posterior de
$P_j$ só é processado depois que **todos** os `DATA` e `ORDER_ACK` anteriores de
$P_j$ já foram processados e enfileirados.

> **Prova resumida de corretude:** quando uma operação $m = (ts_m, src_m)$ está
> no topo da fila de prioridade de $P_i$ e possui `ORDER_ACK` de **todos** os
> membros $P_j \in G$, então, para cada $P_j$:
> - todo `DATA` enviado por $P_j$ *antes* do seu `ORDER_ACK(m)` já foi entregue
>   pelo canal FIFO unificado (`fseq`) e já está na fila de prioridade de $P_i$;
> - todo `DATA` enviado por $P_j$ *depois* do seu `ORDER_ACK(m)` tem carimbo
>   $ts > ts_{\text{ack}} > ts_m$, logo ficará *atrás* de $m$ na fila.
>
> Portanto, nenhuma mensagem com chave menor que $(ts_m, src_m)$ poderá chegar
> no futuro. Como $m$ já é o mínimo da fila, todas as réplicas entregam o mesmo
> elemento no topo e, por indução, a mesma sequência global.

### 4. Fluxo completo de uma operação em ordem total

```mermaid
sequenceDiagram
    participant C as Cliente / Workload
    participant R0 as Réplica 0 (origem)
    participant R1 as Réplica 1
    participant R2 as Réplica 2

    C->>R0: DEPOSIT acc 3 100.00
    Note over R0: L0 += 1 (ts=1), fseq=0
    R0->>R0: DATA(0,0, ts=1, fseq=0)
    R0->>R1: DATA(0,0, ts=1, fseq=0)
    R0->>R2: DATA(0,0, ts=1, fseq=0)

    Note over R0,R2: Cada réplica recebe DATA via buffer fseq,<br/>atualiza Li = max(Li, ts)+1, enfileira no heap<br/>e incrementa Li += 1 para emitir ORDER_ACK

    R0-->>R1: ORDER_ACK(0,0) [multicast a todos]
    R0-->>R2: ORDER_ACK(0,0)
    R1-->>R0: ORDER_ACK(0,0) [multicast a todos]
    R1-->>R2: ORDER_ACK(0,0)
    R2-->>R0: ORDER_ACK(0,0) [multicast a todos]
    R2-->>R1: ORDER_ACK(0,0)

    Note over R0,R2: Topo do heap (ts=1, src=0) confirmado por {0,1,2}:<br/>todas aplicam Bank.apply(DEPOSIT) na mesma posição!
    R0->>C: CommandReply (accepted, balance)
```

---

## Arquitetura e evoluções da Parte 2 para a Parte 3

### Camadas internas de uma réplica

A separação em camadas introduzida na Parte 2 permitiu inserir a ordenação total
como uma nova `DeliveryPolicy`, sem modificar uma única linha da máquina de
estados [`bank.py`](bank.py), do gerador [`workload.py`](workload.py) ou do
[`GroupMngr.py`](GroupMngr.py):

```mermaid
flowchart TB
    A["Aplicação — bank.py / replica.py<br/>Bank.apply(cmd): máquina de estados determinística"]
    G["Grupo — groupComm.py<br/>GroupChannel: READY, STOP, lock de envio/recepção"]
    P1["TotalOrderDelivery (padrão — Parte 3)<br/>Relógio de Lamport + buffer FIFO (fseq)<br/>+ heap (ts, src, seq) + multicast ORDER_ACK"]
    P2["FifoDelivery (baseline — Parte 2)<br/>Hold-back queue FIFO por remetente"]
    T["Transporte — reliableUDP.py<br/>ReliableChannel: DATA, READY, STOP, ORDER_ACK<br/>ACK unicast, backoff exponencial, duplicatas, _DelayLine"]
    S[(socket UDP único)]

    A -- "multicast(body)" --> G
    G -- "deliver(src, seq, body)" --> A
    G --> P1
    G -. "DELIVERY_ORDER=fifo" .-> P2
    P1 --> T
    P2 --> T
    T --> S
```

### Principais alterações da Parte 2 para a Parte 3

| Módulo | Evolução realizada na Parte 3 |
|---|---|
| [`reliableUDP.py`](reliableUDP.py) | Novo tipo confiável `ORDER_ACK` em `RELIABLE_TYPES`; validação rigorosa de `ts`, `fseq`, `orig_src`, `orig_seq` em `decode()`; suporte a cabeçalhos extras (`extra`) em `multicast()`; novo contador `order_acks_sent` em `ChannelStats`. |
| [`groupComm.py`](groupComm.py) | Extensão de `DeliveryPolicy` (`on_send` e `on_packet` retornando `(ready, outgoing)`); implementação pura e testável de `TotalOrderDelivery` (Lamport + FIFO unificado `fseq` + min-heap + métricas `clock`, `max_queue_size`, `fifo_held_count`); fábrica `make_policy("total"\|"fifo")`; sincronização sob `_send_lock` sem inversão de locks com `Round._state_lock`. |
| [`protos/mpcomm.proto`](protos/mpcomm.proto) | Adição de `PeerStats.order_acks_sent` e `StateReport.delivery_order`, com stubs `mpcomm_pb2*.py` regenerados via `gen_proto.sh`. |
| [`constMP.py`](constMP.py) e [`replica.py`](replica.py) | Variável `DELIVERY_ORDER` (`total` por padrão; `fifo` para comparação A/B com a Parte 2); registro da política, `final_clock`, `max_queue_size` e `fifo_held` no log e nos JSONs `replica<ID>_round<R>.json`. |
| [`coordinator.py`](coordinator.py) | Exibição da política ativa (`Delivery policy: ...`); execução **incondicional** de `compare_orders()` mesmo quando os digests coincidem (permitindo detectar inversões mascaradas por operações comutativas); exibição de `order_acks_sent` nos totais UDP. |
| [`rpcClient.py`](rpcClient.py) | Opção `("grpc.enable_http_proxy", 0)` nos canais gRPC para impedir que variáveis de proxy HTTP do sistema interceptem conexões locais ou entre EC2. |
| [`aws/lab.sh`](aws/lab.sh), [`aws/parse_results.py`](aws/parse_results.py), [`.env.example`](.env.example) | Suporte completo a `DELIVERY_ORDER` (inclusive sobrescrita por linha de comando `DELIVERY_ORDER=fifo make aws-all`), atualização de `AWS_REMOTE_DIR` para `~/trabalho-final-sd-parte3` e coluna `DATA / ORDER_ACK` na geração automática de tabelas Markdown. |
| [`test_mpcomm.py`](test_mpcomm.py) | Ampliação de **32 para 42 testes**, cobrindo validação de `ORDER_ACK`, regras do relógio de Lamport, desempate por ID, regressão de reordenação `ORDER_ACK` antes de `DATA` e integração com 3 réplicas + `Bank` sob atraso, jitter e 30% de perda. |

---

## Protocolo

### Pacotes UDP ([`reliableUDP.py`](reliableUDP.py))

```json
{"t": "DATA",      "exp": 4, "src": 1, "seq": 7,  "dst": 2, "ts": 15, "fseq": 21,
 "body": {"op": "TRANSFER", "account": 1, "target": 4, "amount": 30000}}
{"t": "ORDER_ACK", "exp": 4, "src": 2, "seq": 14, "dst": 0, "ts": 17, "fseq": 19,
 "orig_src": 1, "orig_seq": 7}
{"t": "ACK",       "exp": 4, "src": 0, "seq": 14, "dst": 0, "ack_t": "ORDER_ACK"}
```

- Quando `DELIVERY_ORDER=fifo`, os campos `ts` e `fseq` são omitidos de `DATA` e
  nenhum `ORDER_ACK` é emitido, mantendo compatibilidade total com a Parte 2.
- Em `ORDER_ACK`, o campo `seq` é um contador monotônico exclusivo por
  `(src, ORDER_ACK)`, evitando colisões nas tabelas `_pending` e `_seen` do
  `ReliableChannel`. O par `(orig_src, orig_seq)` identifica qual `DATA` está
  sendo confirmado.
- No término da rodada (`STOP`), `GroupChannel._check_complete()` aguarda todos
  os `STOP`s e a entrega final de todos os `DATA`s anunciados; em seguida,
  `wait_until_acked()` garante que todos os `DATA`, `STOP` **e `ORDER_ACK`**
  enviados pela réplica tenham recebido ACK de transporte antes de iniciar o
  período de *linger* de 2 s.

### Serviços gRPC ([`protos/mpcomm.proto`](protos/mpcomm.proto))

| Serviço | Métodos | Alteração na Parte 3 |
|---|---|---|
| `GroupManager` | `Register`, `ListPeers`, `Unregister`, `Stop` | inalterado |
| `Peer` | `PrepareExperiment`, `StartExperiment`, `FinishExperiment`, `AbortExperiment`, `SubmitCommand`, `Query`, `Stop` | `SubmitCommand` agora responde após a entrega em ordem total na própria réplica |
| `Coordinator` | `SubmitReport` | `StateReport` passa a incluir `delivery_order` e `PeerStats.order_acks_sent` |

---

## Execução e configuração

### Requisitos e ambiente virtual

- Python 3.10 ou superior;
- dependências em [`requirements.txt`](requirements.txt) (`grpcio`, `protobuf` e `grpcio-tools`).

```bash
make venv          # cria .venv e instala as dependências
make test          # executa os 42 testes unitários e de integração
```

### Rodadas automáticas locais e comparação A/B (`total` × `fifo`)

Por padrão, `DELIVERY_ORDER` é **`total`** (ordem total com Lamport). Para
comparar diretamente com a linha de base da Parte 2 usando a mesma carga
(`WORKLOAD_SEED=7`):

```bash
# Ordem total (padrão da Parte 3) sob latência variável
WORKLOAD_SEED=7 UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 3 30 3

# Baseline FIFO (Parte 2) sob as mesmas condições
WORKLOAD_SEED=7 DELIVERY_ORDER=fifo UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 3 30 3

# Ordem total sob 20% de perda de pacotes
WORKLOAD_SEED=7 UDP_LOSS_RATE=0.2 ./run_local.sh 3 30 1

# Escala com 6 réplicas e atraso emulado
WORKLOAD_SEED=7 UDP_DELAY_MS=40 UDP_JITTER_MS=60 ./run_local.sh 6 30 1
```

### Rodada interativa (exemplo clássico Depósito × Juros)

Em terminais separados (com `.venv` ativado):

```bash
python3 GroupMngr.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6789 PEER_RPC_PORT=5700 python3 replica.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6790 PEER_RPC_PORT=5701 python3 replica.py
UDP_DELAY_MS=40 UDP_JITTER_MS=60 PEER_UDP_PORT=6791 PEER_RPC_PORT=5702 python3 replica.py
python3 coordinator.py        # digite i
```

Em outro terminal, dispare as operações concorrentes na conta 3:

```bash
python3 bankClient.py --branch 0 deposit 3 100 & python3 bankClient.py --branch 2 interest 1 & wait
for b in 0 1 2; do python3 bankClient.py --branch $b balance 3; done
```

Diferente da Parte 2 (em que duas agências ficavam com R\$ 1110,00 e uma com
R\$ 1111,00), com `DELIVERY_ORDER=total` todas as três agências aplicam as duas
operações na mesma ordem e convergem para o **mesmo saldo e mesmo digest**.

### Execução na AWS (duas regiões: `us-east-1` × `us-west-2`)

O fluxo automatizado via [`Makefile`](Makefile) e [`aws/lab.sh`](aws/lab.sh) foi
atualizado para a Parte 3 (configuração em [`.env.example`](.env.example)):

```bash
cp .env.example .env       # preencha IPs das EC2 e caminhos das chaves .pem
make aws-check             # valida SSH e mede RTT intra e inter-região
make aws-setup             # deploy + .venv + dependências nas EC2
make aws-all               # deploy -> start -> run -> collect -> stop (DELIVERY_ORDER=total)

# Para repetir a linha de base FIFO na mesma infraestrutura e seed:
DELIVERY_ORDER=fifo RUN_ID=aws-fifo make aws-all
```

### Variáveis de configuração adicionadas/atualizadas

Além de todas as variáveis documentadas nas [Parte 1](docs/parte1.md#configuração)
e [Parte 2](docs/parte2.md#configuração):

| Variável | Padrão | Lida por | Finalidade |
|---|---|---|---|
| `DELIVERY_ORDER` | `total` | réplica, `aws/lab.sh` | `total` (Lamport, Parte 3) ou `fifo` (baseline, Parte 2) |
| `AWS_REMOTE_DIR` | `~/trabalho-final-sd-parte3` | `aws/lab.sh` | diretório remoto nas EC2 |

---

## Resultados experimentais

### 1. Testes automáticos (`make test`)

`python3 -m unittest -v` executa **42 testes** (~12 s) em 12 classes de
[`test_mpcomm.py`](test_mpcomm.py), usando sockets UDP reais no loopback:

| Grupo | Testes | O que verifica |
|---|---:|---|
| `DecodeTest` | 4 | descarte de datagramas inválidos; round-trip de `DATA` com `(ts, fseq)`, `ORDER_ACK` e `ACK` de `ORDER_ACK` |
| `ReliableChannelTest` | 4 | entrega exatamente uma vez sob 30% de perda; perda sem retransmissão; descarte de duplicatas |
| `DelayTest` | 1 | atraso e reordenação emulados sem retransmissões espúrias |
| `FifoDeliveryTest` & `FifoMetricTest` | 7 | fila FIFO, independência entre remetentes, encerramento só após lacunas preenchidas |
| `GroupChannelTest` | 2 | grupo de 3 membros com atraso e perda em FIFO; recusa de envio após `finish()` |
| **`TotalOrderDeliveryTest`** | **7** | **regras de Lamport no envio/recepção; desempate determinístico por `(ts, src)`; espera por todos os `ORDER_ACK`s; `ORDER_ACK` chegando antes do `DATA`; regressão de `ORDER_ACK` (`fseq=1`) chegando antes de `DATA` anterior (`fseq=0`); `DATA` retido liberado por `ORDER_ACK` emitindo confirmação; grupo unitário ($N=1$)** |
| **`TotalOrderIntegrationTest`** | **2** | **3 réplicas reais de `Bank` sob `delay=10 ms`, `jitter=40 ms` e `loss_rate=0.3` (75 ops): 0 inversões, digests idênticos, exatamente $N^2$ `ORDER_ACK`s por op; depósito × juros concorrentes convergindo para o mesmo saldo** |
| `BankTest`, `WorkloadTest`, `OrderMetricsTest`, `BankClientTest` | 15 | máquina de estados determinística, gerador com semente, inversões $O(n \log n)$ e validação do cliente |

### 2. Experimentos locais A/B: FIFO (Parte 2) × Ordem Total (Parte 3)

Executados localmente com `./run_local.sh` (macOS, Python 3.14.7, `WORKLOAD_SEED=7`,
10 contas iniciais de R\$ 1000,00, 30 operações por agência), comparando
`DELIVERY_ORDER=fifo` e `DELIVERY_ORDER=total` exatamente sob os mesmos
parâmetros de rede e carga:

| Cenário | Réplicas × ops | Política | Falt. / dup. / FIFO | Estados distintos | Contas diverg. | Pares invertidos (vs. ag. 0) | Aceita × rej. dif. | DATA / ORDER_ACK | Retransm. | Tempo |
|---|---|---|---|---:|---:|---|---:|---:|---:|---:|
| Sem atraso nem perda (R1) | 3 × 30 | `fifo` | 0 / 0 / 0 | 1 de 3 | 0 | 0 de 4.005 | 0 | 270 / 0 | 0 | 1,9 s |
| Sem atraso nem perda (R2) | 3 × 30 | `fifo` | 0 / 0 / 0 | 1 de 3\* | 0 | **1 de 4.005** | 0 | 270 / 0 | 0 | 1,8 s |
| Sem atraso nem perda (R3) | 3 × 30 | `fifo` | 0 / 0 / 0 | 1 de 3\* | 0 | **2 de 4.005** | 0 | 270 / 0 | 0 | 2,1 s |
| Sem atraso nem perda (R1–R3) | 3 × 30 | **`total`** | 0 / 0 / 0 | **1 de 3** | **0** | **0 de 4.005** | **0** | 270 / 810 | 0 | 1,8–1,9 s |
| Atraso 40 ms + jitter 60 ms (R1) | 3 × 30 | `fifo` | 0 / 0 / 0 | 3 de 3 | 7 de 10 | 28–32 de 4.005 (0,7–0,8%) | 0 | 270 / 0 | 0 | 2,2 s |
| Atraso 40 ms + jitter 60 ms (R2) | 3 × 30 | `fifo` | 0 / 0 / 0 | 3 de 3 | 9 de 10 | 37 de 4.005 (0,9%) | 0 | 270 / 0 | 0 | 2,3 s |
| Atraso 40 ms + jitter 60 ms (R3) | 3 × 30 | `fifo` | 0 / 0 / 0 | 3 de 3 | 10 de 10 | 33–39 de 4.005 (0,8–1,0%) | 1 | 270 / 0 | 0 | 2,2 s |
| Atraso 40 ms + jitter 60 ms (R1–R3) | 3 × 30 | **`total`** | 0 / 0 / 0 | **1 de 3** | **0** | **0 de 4.005** | **0** | 270 / 810 | 0 | 2,3–2,4 s |
| Perda simulada de 20% | 3 × 30 | `fifo` | 0 / 0 / 0 | 3 de 3 | 10 de 10 | 254–342 de 4.005 (6,3–8,5%) | 0 | 270 / 0 | 182 | 3,0 s |
| Perda simulada de 20% | 3 × 30 | **`total`** | 0 / 0 / 0 | **1 de 3** | **0** | **0 de 4.005** | **0** | 270 / 810 | 616 | 4,6 s |
| Escala: 6 réplicas + atraso 40/60 ms | 6 × 30 | `fifo` | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 173–219 de 16.110 (1,1–1,4%) | 3–7 | 1.080 / 0 | 0 | 2,2 s |
| Escala: 6 réplicas + atraso 40/60 ms | 6 × 30 | **`total`** | 0 / 0 / 0 | **1 de 6** | **0** | **0 de 16.110** | **0** | 1.080 / 6.480 | 0 | 2,2 s |
| Rajada (`0 ms`) + atraso 30/50 ms | 3 × 30 | `fifo` | 0 / 0 / 0 | 3 de 3 | 10 de 10 | 30–332 de 4.005 (0,7–8,3%) | 0–1 | 270 / 0 | 0 | 0,2 s |
| Rajada (`0 ms`) + atraso 30/50 ms | 3 × 30 | **`total`** | 0 / 0 / 0 | **1 de 3** | **0** | **0 de 4.005** | **0** | 270 / 810 | 0 | 0,3 s |

*\* Nas rodadas R2 e R3 sem atraso em `fifo`, os digests coincidiram apenas por
acaso porque os pares invertidos tocavam contas distintas (comutavam).*

#### Métricas internas do algoritmo de Lamport (observadas na agência 0)

| Cenário (`DELIVERY_ORDER=total`) | Relógio final ($L_0$) | Pico da fila de prioridade (`max_queue`) | Pacotes reordenados no buffer `fseq` (`fifo_reordered`) |
|---|---:|---:|---:|
| Sem atraso nem perda (3 × 30) | 536–537 | 2 | 0 |
| Atraso 40 ms + jitter 60 ms (3 × 30) | 480–481 | 8–10 | 126–131 |
| Perda simulada de 20% (3 × 30) | 566 | 58 | 273 |
| Escala: 6 réplicas + atraso 40/60 ms (6 × 30) | 1.470 | 18 | 655 |
| Rajada (`0 ms`) + atraso 30/50 ms (3 × 30) | 480 | 90 | 310 |

Note o valor de **`fifo_reordered`**: com 6 réplicas e jitter, **655 pacotes
chegaram fora de ordem do mesmo remetente** apenas na agência 0; sob rajada,
todas as 90 operações chegaram a coexistir na fila de prioridade (`max_queue=90`)
e 310 pacotes exigiram reordenação FIFO. Em todos os casos, o buffer unificado
`fseq` preservou a premissa do algoritmo de Lamport e produziu **0 inversões**.

### 3. Experimento multi-região na AWS (`us-east-1` × `us-west-2`)

Executado em 11/12/2026 com a mesma topologia da Parte 2: 1 servidor (Group
Manager + coordenador) e 3 réplicas em `us-east-1` (agências 0–2), mais 3
réplicas em `us-west-2` (agências 3–5), todas `t3.micro` com Ubuntu 26.04,
`WORKLOAD_SEED=7`, intervalo de 10–100 ms entre envios e sem perda simulada. O
RTT medido por `make aws-check` foi de **0,26–0,31 ms** dentro de `us-east-1` e
de **63–64 ms** entre as regiões (na Parte 2: 0,32 ms e 57,85 ms). Para que a
comparação fosse justa, a linha de base `fifo` foi **reexecutada nas mesmas
instâncias**, logo após a rodada `total`:

```bash
RUN_ID=aws-total make aws-all                      # Parte 3: ordem total
DELIVERY_ORDER=fifo RUN_ID=aws-fifo make aws-all   # linha de base da Parte 2, mesma infraestrutura
```

Os artefatos completos (`coordinator.out`, `summary.md`, logs e JSONs de cada
réplica) estão em [`results/aws-total/`](results/aws-total/) e
[`results/aws-fifo/`](results/aws-fifo/).

Cada célula traz **estados distintos · contas divergentes · pares invertidos
(vs. agência 0) · operações aceitas × rejeitadas divergentes · tempo da rodada**:

| Ops / agência | Parte 2 — `fifo` (05/12) | `fifo` — mesma infraestrutura (11/12) | **Parte 3 — `total` (11/12)** |
|---:|---|---|---|
| 5 | 3 de 6 · 8/10 · 0–46 · 0 · 0,7 s | 3 de 6 · 9/10 · 1–47 · 0 · 0,7 s | **1 de 6 · 0/10 · 0 · 0** · 0,8 s |
| 10 | 3 de 6 · 9/10 · 1–87 · 0 · 1,0 s | 3 de 6 · 8/10 · 0–92 · 0 · 1,2 s | **1 de 6 · 0/10 · 0 · 0** · 1,0 s |
| 30 | 4 de 6 · 10/10 · 8–271 · 0–2 · 2,1 s | 4 de 6 · 10/10 · 6–305 · 0 · 2,2 s | **1 de 6 · 0/10 · 0 · 0** · 2,3 s |
| 50 | 4 de 6 · 10/10 · 12–450 · 0–10 · 3,5 s | 6 de 6 · 10/10 · 8–522 · 0–3 · 3,4 s | **1 de 6 · 0/10 · 0 · 0** · 3,6 s |
| 100 | 6 de 6 · 10/10 · 20–992 · 0–9 · 6,0 s | 6 de 6 · 10/10 · 17–975 · 0–13 · 6,7 s | **1 de 6 · 0/10 · 0 · 0** · 6,1 s |
| 200 | 6 de 6 · 10/10 · 40–1.827 · 2–33 · 11,9 s | 6 de 6 · 10/10 · 38–2.097 · 0–33 · 12,3 s | **1 de 6 · 0/10 · 0 · 0** · 12,2 s |

Tráfego e métricas internas da ordem total (somadas nas 6 réplicas; o pico da
fila de prioridade é o `max_queue_size` de cada réplica, agrupado por região):

| Ops / agência | Ops no grupo | `DATA` | `ORDER_ACK` | ACKs de transporte (`total` × `fifo`) | Retransm. | Pico da fila: `us-east-1` / `us-west-2` |
|---:|---:|---:|---:|---|---:|---|
| 5 | 30 | 180 | 1.080 | 1.332 × 252 | 0 | 8–9 / 8–9 |
| 10 | 60 | 360 | 2.160 | 2.592 × 432 | 0 | 10–11 / 10 |
| 30 | 180 | 1.080 | 6.480 | 7.632 × 1.152 | 0 | 11 / 8–9 |
| 50 | 300 | 1.800 | 10.800 | 12.672 × 1.872 | 0 | 12 / 9 |
| 100 | 600 | 3.600 | 21.600 | 25.272 × 3.672 | 0 | 12 / 14–15 |
| 200 | 1.200 | 7.200 | 43.200 | 50.472 × 7.272 | 0 | 12 / 10–11 |

**Análise:**

- **A ordem total mantém as réplicas consistentes mesmo de um lado a outro do
  continente.** Nas 6 rodadas `total`, as 6 réplicas terminaram com o mesmo
  digest, 0 contas divergentes, 0 divergências de aceitação/rejeição e **0 pares
  invertidos em até 719.400 pares comparados**, inclusive nas agências 3–5 em
  `us-west-2`. Nas mesmas instâncias e com a mesma carga, `fifo` divergiu em
  **todas** as rodadas: de 3 a 6 estados distintos e até 33 operações aceitas em
  uma agência e rejeitadas em outra.
- **No `fifo`, a divergência vem da distância geográfica.** Na rodada de 200
  ops, as agências 1 e 2 (mesma região da agência 0) tiveram 70 e 38 pares
  invertidos, enquanto as agências 3–5 (`us-west-2`) tiveram de 2.025 a 2.097,
  cerca de 30 a 55 vezes mais, além de 31–33 divergências de aceitação/rejeição (contra 0
  e 2). A reexecução do `fifo` reproduziu a linha de base da Parte 2 (38–2.097
  contra 40–1.827 pares invertidos; 0–33 contra 2–33 divergências), o que mostra
  que a diferença em relação ao `total` vem da política de entrega, e não da
  infraestrutura.
- **Custo em mensagens:** cada operação gera $N = 6$ `DATA` e $N^2 = 36$
  `ORDER_ACK`, e 18 desses 36 cruzam o continente. Na rodada de 200 ops foram
  7.200 `DATA` + 43.200 `ORDER_ACK` = 50.400 pacotes confiáveis, **7× o `fifo`**
  (7.200). Somando os ACKs de transporte, foram ~101 mil datagramas UDP contra
  ~14,5 mil. Como a rede da AWS não perdeu pacotes, houve 0 retransmissões, e
  `fifo_held = 0` em todas as réplicas: nenhum pacote de um mesmo remetente
  chegou fora de ordem, ao contrário dos testes locais com jitter e perda, em que
  o buffer `fseq` precisou reordenar centenas de pacotes.
- **Latência:** o tempo de rodada ficou praticamente igual ao do `fifo`
  (diferenças entre −0,6 s e +0,2 s, sem tendência; 12,2 s × 12,3 s com 200 ops).
  Esse tempo é dominado pelo intervalo de 10–100 ms entre os envios de cada
  agência, e a coleta de `ORDER_ACK`s acontece em paralelo aos envios. O custo
  aparece no **atraso de entrega de cada operação**: a agência de origem e as
  demais da mesma região, que no `fifo` aplicavam a operação em ~0 ms, passam a
  esperar o `ORDER_ACK` das réplicas da outra costa, ou seja, pelo menos ~1 RTT
  inter-regional (~63 ms). O pico de 8 a 15 operações aguardando na fila de
  prioridade é coerente com esse atraso: pela Lei de Little, ~109 ops/s × ~0,063 s
  ≈ 7 operações em espera, em média. O coordenador mede apenas o tempo total da
  rodada; medir a latência por operação é uma melhoria natural para a
  comparação com a Parte 4.

---

## Considerações sobre garantia de consistência

### 1. Eficácia na garantia de consistência entre réplicas

Os experimentos confirmam que a coordenação por ordenação total de Lamport
**elimina completamente a divergência de estado** entre as réplicas em todos os
cenários testados:

- Em **100% das rodadas com `DELIVERY_ORDER=total`** (incluindo latência
  variável, 20% e 30% de perda de pacotes, rajada de envios, grupos de 6
  réplicas e as 6 rodadas multi-região na AWS, com até 1.200 operações), todas as
  réplicas encerraram com **1 único digest (`CONSISTENT`)**, **0 contas
  divergentes**, **0 operações com divergência de aceitação/rejeição** e **0
  pares invertidos**.
- Sob as mesmas condições e mesma semente (`WORKLOAD_SEED=7`), a política `fifo`
  divergiu em **todas** as rodadas com latência ou perda, chegando a **6 estados
  distintos em 6 réplicas**, **10 de 10 contas divergentes** e até **7 operações
  aceitas em uma agência e rejeitadas em outra** localmente (por exemplo, a conta
  1 variou de R\$ 595,43 a R\$ 1482,61 entre agências no cenário de 6 réplicas!)
  e até **33 na AWS**.

### 2. Consistência real vs. consistência por coincidência

Ao tornar `compare_orders()` incondicional no [`coordinator.py`](coordinator.py),
revelou-se uma sutileza importante no experimento local sem atraso: nas rodadas
2 e 3 em modo `fifo`, as 3 réplicas apresentaram o **mesmo digest**, porém
haviam aplicado operações em **ordens diferentes** (1 e 2 pares invertidos, como
`DEPOSIT acc 5` × `DEPOSIT acc 8`). O estado final só coincidiu porque, por pura
sorte, as operações invertidas atuavam sobre contas disjuntas e comutavam. Se
uma delas fosse `INTEREST` ou operasse na mesma conta, os saldos teriam
divergido. Com `total`, o número de inversões cai para **zero absoluto**,
garantindo consistência por construção, e não por coincidência.

### 3. O que a ordem total garante — e o que ela NÃO garante

- **Garante consistência de réplicas (replicação de máquina de estados / ordem
  sequencial global):** toda réplica executa exatamente a mesma sequência de
  transições de estado e toma exatamente as mesmas decisões de
  aceitação/rejeição.
- **Não fixa um único estado entre execuções diferentes:** mesmo fixando
  `WORKLOAD_SEED=7`, três rodadas consecutivas em `total` geraram digests
  distintos entre si (`d654c17c...`, `bd644112...`, `54beb2ef...`), pois o
  atraso aleatório entre envios altera os timestamps de Lamport atribuídos às
  operações concorrentes. O que a ordem total garante é que **dentro de cada
  execução todas as réplicas concordam com a mesma ordenação válida** (que
  também respeita a relação causal *happens-before*).
- **Leituras locais (`Query` / `balance`) durante a rodada:** como `Query` lê o
  estado local sem enviar multicast, uma consulta realizada *no meio* de uma
  rodada pode refletir um **prefixo** mais curto do histórico global em uma
  agência mais lenta (por exemplo, em `us-west-2`) do que em outra (`us-east-1`).
  Isso oferece **consistência sequencial / de prefixo**, não linearizabilidade
  estrita para leituras — para linearizabilidade de leituras seria necessário
  também ordenar ou sincronizar as consultas no grupo.

### 4. Premissas operacionais e impacto de falhas

- **Dependência de canais confiáveis e FIFO:** a garantia só vale porque
  `ReliableChannel` elimina perdas e duplicatas e a fila `fseq` restaura a ordem
  FIFO unificada de `DATA` e `ORDER_ACK`. Sem `fseq`, a reordenação causada por
  retransmissões ou jitter quebraria o invariante de Lamport.
- **Bloqueio total diante de falha por parada (*crash*):** como cada entrega
  exige `ORDER_ACK` de **todos** os $N$ membros, basta uma única réplica cair ou
  ficar congelada (`kill -9` / `kill -STOP`) para que **nenhuma** réplica consiga
  avançar o topo da fila de prioridade. No sistema atual, o coordenador detecta o
  estouro de `RPC_LOG_WAIT_TIMEOUT` e aborta a rodada — ou seja, o protocolo
  prioriza **consistência (segurança)** em detrimento de **disponibilidade
  (progresso)** sob falhas de processo.

### 5. Custo de comunicação ($O(N^2)$) e latência

Os dados coletados quantificam diretamente o custo clássico do algoritmo de
Lamport (Cap. 5):

- Para cada operação multicastada em um grupo de $N$ réplicas:
  - $N$ pacotes `DATA` (1 multicast da origem);
  - $N^2$ pacotes `ORDER_ACK` ($N$ réplicas confirmando para $N$ destinos);
  - $N + N^2$ pacotes `ACK` unicast de transporte.
  - Total no grupo: **$N(N+1)$ pacotes confiáveis** (ou $2N(N+1)$ datagramas
    UDP contando ACKs de transporte) por operação — crescimento **quadrático**
    em $N$.
- Nos experimentos locais:
  - Com **$N = 3$** (90 ops): os pacotes confiáveis subiram de `270` (`fifo`)
    para `270 DATA + 810 ORDER_ACK = 1.080` (**4×** mais tráfego confiável).
  - Com **$N = 6$** (180 ops): os pacotes confiáveis subiram de `1.080` (`fifo`)
    para `1.080 DATA + 6.480 ORDER_ACK = 7.560` (**7×** mais tráfego confiável).
  - Na **AWS** ($N = 6$, 1.200 ops, `us-east-1` × `us-west-2`): `7.200 DATA +
    43.200 ORDER_ACK = 50.400` pacotes confiáveis (**7×**), metade dos
    `ORDER_ACK`s cruzando o continente; sem perda na rede, 0 retransmissões.
  - Sob **20% de perda** ($N = 3$): como os `ORDER_ACK`s também sofrem perda e
    precisam ser retransmitidos, as retransmissões saltaram de `182` para `616`
    (**3,4×**) e o tempo de rodada aumentou de `3,0 s` para `4,6 s` (**+53%**).
  - Sob **rajada** (`0 ms` entre envios, atraso 30–80 ms): o tempo de rodada
    subiu de `0,2 s` para `0,3 s` (**+50%**), refletindo o RTT adicional
    obrigatório para coletar os `ORDER_ACK`s antes da entrega.
