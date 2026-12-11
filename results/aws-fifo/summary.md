### Resumo para o README (AWS)

| Rodada | Política | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | DATA / ORDER_ACK | Tempo |
|---:|---|---:|---|---:|---|---|---|---:|---:|
| 1 | fifo | 5 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 1–47 de 435 (0.2%–10.8%) | 0 | 180 / 0 | 0.7 s |
| 2 | fifo | 10 | 0 / 0 / 0 | 3 de 6 | 8 de 10 | 0–92 de 1770 (0.0%–5.2%) | 0 | 360 / 0 | 1.2 s |
| 3 | fifo | 30 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 6–305 de 16110 (0.0%–1.9%) | 0 | 1080 / 0 | 2.2 s |
| 4 | fifo | 50 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 8–522 de 44850 (0.0%–1.2%) | 0–3 | 1800 / 0 | 3.4 s |
| 5 | fifo | 100 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 17–975 de 179700 (0.0%–0.5%) | 0–13 | 3600 / 0 | 6.7 s |
| 6 | fifo | 200 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 38–2097 de 719400 (0.0%–0.3%) | 0–33 | 7200 / 0 | 12.3 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — `fifo`, 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=180`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: 1ª diferença pos 4, 2/435 invertidos (0.5%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 19, 1/435 invertidos (0.2%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 46/435 invertidos (10.6%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 47/435 invertidos (10.8%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 46/435 invertidos (10.6%), 0 aceita×rejeitada
- **Rodada 2** — `fifo`, 10 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=360`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: 1ª diferença pos 2, 92/1770 invertidos (5.2%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 91/1770 invertidos (5.1%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 92/1770 invertidos (5.2%), 0 aceita×rejeitada
- **Rodada 3** — `fifo`, 30 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=1080`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: 1ª diferença pos 1, 10/16110 invertidos (0.1%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 47, 6/16110 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 2, 300/16110 invertidos (1.9%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 305/16110 invertidos (1.9%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 301/16110 invertidos (1.9%), 0 aceita×rejeitada
- **Rodada 4** — `fifo`, 50 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=1800`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: 1ª diferença pos 11, 15/44850 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 26, 8/44850 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 518/44850 invertidos (1.2%), 2 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 522/44850 invertidos (1.2%), 2 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 522/44850 invertidos (1.2%), 3 aceita×rejeitada
- **Rodada 5** — `fifo`, 100 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=3600`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: 1ª diferença pos 10, 33/179700 invertidos (0.0%), 4 aceita×rejeitada
  - agência 2: 1ª diferença pos 37, 17/179700 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 3, 961/179700 invertidos (0.5%), 12 aceita×rejeitada
  - agência 4: 1ª diferença pos 3, 975/179700 invertidos (0.5%), 13 aceita×rejeitada
  - agência 5: 1ª diferença pos 3, 940/179700 invertidos (0.5%), 12 aceita×rejeitada
- **Rodada 6** — `fifo`, 200 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=7200`, `order_acks_sent=0`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=0`
  - agência 1: 1ª diferença pos 3, 70/719400 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 13, 38/719400 invertidos (0.0%), 2 aceita×rejeitada
  - agência 3: 1ª diferença pos 1, 2084/719400 invertidos (0.3%), 33 aceita×rejeitada
  - agência 4: 1ª diferença pos 1, 2097/719400 invertidos (0.3%), 33 aceita×rejeitada
  - agência 5: 1ª diferença pos 1, 2025/719400 invertidos (0.3%), 31 aceita×rejeitada
