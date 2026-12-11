### Resumo para o README (AWS)

| Rodada | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | 0 / 0 / 0 | 3 de 6 | 9 de 10 | 0–52 de 435 (0.0%–12.0%) | 0 | 0.7 s |
| 2 | 5 | 0 / 0 / 0 | 2 de 6 | 7 de 10 | 0–45 de 435 (0.0%–10.3%) | 0 | 0.7 s |
| 3 | 5 | 0 / 0 / 0 | 3 de 6 | 6 de 10 | 2–34 de 435 (0.5%–7.8%) | 0 | 0.7 s |
| 4 | 5 | 0 / 0 / 0 | 2 de 6 | 9 de 10 | 3–56 de 435 (0.7%–12.9%) | 0 | 0.7 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: 1ª diferença pos 0, 52/435 invertidos (12.0%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 49/435 invertidos (11.3%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 49/435 invertidos (11.3%), 0 aceita×rejeitada
- **Rodada 2** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: 1ª diferença pos 0, 45/435 invertidos (10.3%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 0, 44/435 invertidos (10.1%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 0, 44/435 invertidos (10.1%), 0 aceita×rejeitada
- **Rodada 3** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 2, 2/435 invertidos (0.5%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 2, 2/435 invertidos (0.5%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 3, 34/435 invertidos (7.8%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 3, 31/435 invertidos (7.1%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 3, 31/435 invertidos (7.1%), 0 aceita×rejeitada
- **Rodada 4** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held_fifo=0`
  - agência 1: 1ª diferença pos 6, 3/435 invertidos (0.7%), 0 aceita×rejeitada
  - agência 2: 1ª diferença pos 6, 3/435 invertidos (0.7%), 0 aceita×rejeitada
  - agência 3: 1ª diferença pos 1, 56/435 invertidos (12.9%), 0 aceita×rejeitada
  - agência 4: 1ª diferença pos 1, 56/435 invertidos (12.9%), 0 aceita×rejeitada
  - agência 5: 1ª diferença pos 1, 56/435 invertidos (12.9%), 0 aceita×rejeitada
