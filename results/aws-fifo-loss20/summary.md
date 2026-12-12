### Resumo para o README (AWS)

| Rodada | Política | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | DATA / ORDER_ACK | Tempo |
|---:|---|---:|---|---:|---|---|---|---:|---:|
| 1 | fifo | 30 | 0 / 0 / 0 | 4 de 4 | 10 de 10 | 709–996 de 7140 (9.9%–13.9%) | 2–8 | 480 / 0 | 4.4 s |
| 2 | fifo | 100 | 0 / 0 / 0 | 4 de 4 | 10 de 10 | 3782–5278 de 79800 (4.7%–6.6%) | 17–23 | 1600 / 0 | 8.0 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — `fifo`, 30 ops/agência (seed 7), agências `[0, 1, 2, 3]`:
  - UDP: `data_sent=480`, `order_acks_sent=0`, `retransmissions=322`, `duplicates=138`, `gave_up=0`, `held=305`
  - agência 1: 1ª diferença pos 1, 709/7140 invertidos (9.9%), 4 aceita×rejeitada
  - agência 2: 1ª diferença pos 2, 988/7140 invertidos (13.8%), 8 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 996/7140 invertidos (13.9%), 2 aceita×rejeitada
- **Rodada 2** — `fifo`, 100 ops/agência (seed 7), agências `[0, 1, 2, 3]`:
  - UDP: `data_sent=1600`, `order_acks_sent=0`, `retransmissions=889`, `duplicates=369`, `gave_up=0`, `held=1081`
  - agência 1: 1ª diferença pos 3, 5278/79800 invertidos (6.6%), 21 aceita×rejeitada
  - agência 2: 1ª diferença pos 0, 4933/79800 invertidos (6.2%), 23 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 3782/79800 invertidos (4.7%), 17 aceita×rejeitada
