# Experimento 2: Depósito × Juros entre regiões (AWS, 11/12/2026)

## Configuração

| Item | Valor |
|---|---|
| Servidor (Group Manager + coordenador) | `us-east-1`, 3.221.53.250 |
| Agências 0 e 1 | `us-east-1`: 44.202.82.188, 3.80.150.154 |
| Agências 2 e 3 | `us-west-2`: 54.212.88.204, 35.93.72.231 |
| RTT `us-east-1` → `us-west-2` | 61,6–66,7 ms (`make aws-check`) |
| Estado inicial | 10 contas com R$ 1000,00 |
| Operações | `deposit 3 100` na agência 0 e `interest 1` na agência 2, disparadas no mesmo segundo (`aws/deposito_juros.sh`) |

Resultados possíveis para a conta 3:

- depósito antes dos juros: (1000 + 100) × 1,01 = R$ 1111,00;
- juros antes do depósito: 1000 × 1,01 + 100 = R$ 1110,00.

## Resultado

| Política | Agência 0 (`us-east-1`) | Agência 1 (`us-east-1`) | Agência 2 (`us-west-2`) | Agência 3 (`us-west-2`) | Estados distintos | Pares invertidos | `ORDER_ACK` |
|---|---|---|---|---|---:|---|---:|
| `fifo`  | R$ 1111,00 | R$ 1111,00 | R$ 1110,00 | R$ 1110,00 | **2 de 4** | 1 de 1 (agências 2 e 3) | 0 |
| `total` | R$ 1111,00 | R$ 1111,00 | R$ 1111,00 | R$ 1111,00 | **1 de 4** | 0 | 32 |

Digests: em `fifo`, `feaad926a5e1540e` (agências 0 e 1) e `cef056fc5ff28637`
(agências 2 e 3); em `total`, `feaad926a5e1540e` nas 4 agências.

## Ordem de aplicação em cada réplica

Horários tirados dos logs das réplicas (relógio UTC das EC2), em segundos
depois do disparo.

| Réplica | `fifo`: 1ª operação | `fifo`: 2ª operação | `total`: 1ª operação | `total`: 2ª operação |
|---|---|---|---|---|
| agência 0 (`us-east-1`) | `DEPOSIT` +0,019 s | `INTEREST` +0,045 s | `DEPOSIT` +0,086 s | `INTEREST` +0,086 s |
| agência 1 (`us-east-1`) | `DEPOSIT` +0,020 s | `INTEREST` +0,047 s | `DEPOSIT` +0,089 s | `INTEREST` +0,090 s |
| agência 2 (`us-west-2`) | `INTEREST` +0,013 s | `DEPOSIT` +0,053 s | `DEPOSIT` +0,055 s | `INTEREST` +0,080 s |
| agência 3 (`us-west-2`) | `INTEREST` +0,013 s | `DEPOSIT` +0,054 s | `DEPOSIT` +0,055 s | `INTEREST` +0,084 s |

## Análise

- **`fifo`:** cada região aplica primeiro a operação que nasceu nela e só
  recebe a da outra costa entre 26 e 40 ms depois. As duas regiões aplicam as
  operações em ordens opostas e terminam com saldos diferentes. Não houve
  perda, duplicata nem violação de FIFO: a divergência vem só da ordem.
- **`total`:** as 4 réplicas aplicam `DEPOSIT` e depois `INTEREST`. As duas
  operações foram concorrentes; a ordem segue o carimbo de Lamport e, no
  empate, o desempate pelo ID do remetente (agência 0 < agência 2). Todas
  terminam com o mesmo saldo e o mesmo digest.
- **Custo:** cada operação gerou N² = 16 `ORDER_ACK` (32 no total), contra
  nenhum em `fifo`. Cada réplica também passa a esperar os `ORDER_ACK` da
  outra costa antes de aplicar uma operação. A agência 0 aplicou o próprio
  depósito em +0,086 s em vez de +0,019 s, e a agência 2 aplicou os próprios
  juros em +0,080 s em vez de +0,013 s: cerca de 1 RTT inter-regional a mais.

## Arquivos

- `aws-exp2-fifo/` e `aws-exp2-total/`, cada um com:
  - `client.out`: disparo das operações e saldos da conta 3 nas 4 agências;
  - `coordinator.out`: saída completa do coordenador, com a análise da rodada;
  - `ordem_aplicacao.txt`: ordem e horário de aplicação em cada réplica.
