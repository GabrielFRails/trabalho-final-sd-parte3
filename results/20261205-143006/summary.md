### Resumo para o README (AWS)

| Rodada | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 1–34 de 435 (0.2%–7.8%) | 0 | 0.7 s |
| 2 | 10 | 0 / 0 / 0 | 3 de 6 | 7 de 10 | 2–88 de 1770 (0.1%–5.0%) | 0 | 1.0 s |
| 3 | 30 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 5–274 de 16110 (0.0%–1.7%) | 0–1 | 2.1 s |
| 4 | 50 | 0 / 0 / 0 | 5 de 6 | 10 de 10 | 24–438 de 44850 (0.1%–1.0%) | 0–13 | 3.7 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 22, 1/435 invertidos (0.2%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 22, 1/435 invertidos (0.2%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 3, 34/435 invertidos (7.8%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 3, 30/435 invertidos (6.9%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 3, 30/435 invertidos (6.9%), 0 aceita×rejeitada
- **Rodada 2** — 10 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 1, 2/1770 invertidos (0.1%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 1, 2/1770 invertidos (0.1%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 2, 88/1770 invertidos (5.0%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 85/1770 invertidos (4.8%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 85/1770 invertidos (4.8%), 0 aceita×rejeitada
- **Rodada 3** — 30 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 9, 5/16110 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 9, 6/16110 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 2, 274/16110 invertidos (1.7%), 1 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 265/16110 invertidos (1.6%), 1 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 265/16110 invertidos (1.6%), 1 aceita×rejeitada
- **Rodada 4** — 50 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 1, 24/44850 invertidos (0.1%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 1, 27/44850 invertidos (0.1%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 438/44850 invertidos (1.0%), 13 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 420/44850 invertidos (0.9%), 12 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 420/44850 invertidos (0.9%), 12 aceita×rejeitada
