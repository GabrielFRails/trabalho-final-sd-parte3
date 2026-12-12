### Resumo para o README (AWS)

| Rodada | Política | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | DATA / ORDER_ACK | Tempo |
|---:|---|---:|---|---:|---|---|---|---:|---:|
| 1 | total | 30 | 0 / 0 / 0 | 1 de 4 | 0 | 0 de 7140 (0.0%) | 0 | 480 / 1920 | 6.9 s |
| 2 | total | 100 | 0 / 0 / 0 | 1 de 4 | 0 | 0 de 79800 (0.0%) | 0 | 1600 / 6400 | 10.1 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — `total`, 30 ops/agência (seed 7), agências `[0, 1, 2, 3]`:
  - UDP: `data_sent=480`, `order_acks_sent=1920`, `retransmissions=1314`, `duplicates=611`, `gave_up=0`, `held=480`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
- **Rodada 2** — `total`, 100 ops/agência (seed 7), agências `[0, 1, 2, 3]`:
  - UDP: `data_sent=1600`, `order_acks_sent=6400`, `retransmissions=4459`, `duplicates=2049`, `gave_up=0`, `held=1600`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
