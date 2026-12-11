### Resumo para o README (AWS)

| Rodada | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | 0 / 0 / 0 | 3 de 6 | 8 de 10 | 0–46 de 435 (0.0%–10.6%) | 0 | 0.7 s |
| 2 | 10 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 1–87 de 1770 (0.1%–4.9%) | 0 | 1.0 s |
| 3 | 30 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 8–271 de 16110 (0.0%–1.7%) | 0–2 | 2.1 s |
| 4 | 50 | 0 / 0 / 0 | 4 de 6 | 10 de 10 | 12–450 de 44850 (0.0%–1.0%) | 0–10 | 3.5 s |
| 5 | 100 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 20–992 de 179700 (0.0%–0.6%) | 0–9 | 6.0 s |
| 6 | 200 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 40–1827 de 719400 (0.0%–0.3%) | 2–33 | 11.9 s |
| 7 | 500 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 106–4630 de 4498500 (0.0%–0.1%) | 8–58 | 29.1 s |
| 8 | 1000 | 0 / 0 / 0 | 6 de 6 | 10 de 10 | 224–9492 de 17997000 (0.0%–0.1%) | 28–79 | 57.3 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: 1ª diferença pos 0, 43/435 invertidos (9.9%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 41/435 invertidos (9.4%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 46/435 invertidos (10.6%), 0 aceita×rejeitada
- **Rodada 2** — 10 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 26, 1/1770 invertidos (0.1%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 26, 1/1770 invertidos (0.1%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 87/1770 invertidos (4.9%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 79/1770 invertidos (4.5%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 85/1770 invertidos (4.8%), 0 aceita×rejeitada
- **Rodada 3** — 30 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 20, 8/16110 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 20, 8/16110 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 271/16110 invertidos (1.7%), 2 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 253/16110 invertidos (1.6%), 2 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 265/16110 invertidos (1.6%), 2 aceita×rejeitada
- **Rodada 4** — 50 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 24, 12/44850 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 24, 12/44850 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 0, 450/44850 invertidos (1.0%), 8 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 421/44850 invertidos (0.9%), 8 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 447/44850 invertidos (1.0%), 10 aceita×rejeitada
- **Rodada 5** — 100 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 2, 21/179700 invertidos (0.0%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 2, 20/179700 invertidos (0.0%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 1, 992/179700 invertidos (0.6%), 7 aceita×rejeitada
  - agência 4: 1ª diferença pos 1, 924/179700 invertidos (0.5%), 9 aceita×rejeitada
  - agência 5: 1ª diferença pos 1, 966/179700 invertidos (0.5%), 9 aceita×rejeitada
- **Rodada 6** — 200 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 3, 42/719400 invertidos (0.0%), 2 aceita×rejeitada
  - agência 2: 1ª diferença pos 3, 40/719400 invertidos (0.0%), 2 aceita×rejeitada
  - agência 3: 1ª diferença pos 1, 1827/719400 invertidos (0.3%), 33 aceita×rejeitada
  - agência 4: 1ª diferença pos 1, 1729/719400 invertidos (0.2%), 31 aceita×rejeitada
  - agência 5: 1ª diferença pos 1, 1825/719400 invertidos (0.3%), 31 aceita×rejeitada
- **Rodada 7** — 500 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 28, 106/4498500 invertidos (0.0%), 9 aceita×rejeitada
  - agência 2: 1ª diferença pos 12, 109/4498500 invertidos (0.0%), 8 aceita×rejeitada
  - agência 3: 1ª diferença pos 2, 4603/4498500 invertidos (0.1%), 47 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 4374/4498500 invertidos (0.1%), 58 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 4630/4498500 invertidos (0.1%), 53 aceita×rejeitada
- **Rodada 8** — 1000 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 6, 224/17997000 invertidos (0.0%), 28 aceita×rejeitada
  - agência 2: 1ª diferença pos 6, 235/17997000 invertidos (0.0%), 34 aceita×rejeitada
  - agência 3: 1ª diferença pos 2, 9485/17997000 invertidos (0.1%), 79 aceita×rejeitada
  - agência 4: 1ª diferença pos 2, 8993/17997000 invertidos (0.0%), 71 aceita×rejeitada
  - agência 5: 1ª diferença pos 2, 9492/17997000 invertidos (0.1%), 70 aceita×rejeitada
