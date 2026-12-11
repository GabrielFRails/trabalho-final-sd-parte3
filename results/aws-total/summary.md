### Resumo para o README (AWS)

| Rodada | Política | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | DATA / ORDER_ACK | Tempo |
|---:|---|---:|---|---:|---|---|---|---:|---:|
| 1 | total | 5 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 435 (0.0%) | 0 | 180 / 1080 | 0.8 s |
| 2 | total | 10 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 1770 (0.0%) | 0 | 360 / 2160 | 1.0 s |
| 3 | total | 30 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 16110 (0.0%) | 0 | 1080 / 6480 | 2.3 s |
| 4 | total | 50 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 44850 (0.0%) | 0 | 1800 / 10800 | 3.6 s |
| 5 | total | 100 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 179700 (0.0%) | 0 | 3600 / 21600 | 6.1 s |
| 6 | total | 200 | 0 / 0 / 0 | 1 de 6 | 0 | 0 de 719400 (0.0%) | 0 | 7200 / 43200 | 12.2 s |

### Detalhes UDP e ordem por agência

- **Rodada 1** — `total`, 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=180`, `order_acks_sent=1080`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=180`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
- **Rodada 2** — `total`, 10 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=360`, `order_acks_sent=2160`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=360`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
- **Rodada 3** — `total`, 30 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=1080`, `order_acks_sent=6480`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=1080`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
- **Rodada 4** — `total`, 50 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=1800`, `order_acks_sent=10800`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=1800`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
- **Rodada 5** — `total`, 100 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=3600`, `order_acks_sent=21600`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=3600`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
- **Rodada 6** — `total`, 200 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - UDP: `data_sent=7200`, `order_acks_sent=43200`, `retransmissions=0`, `duplicates=0`, `gave_up=0`, `held=7200`
  - agência 1: mesma ordem que a referência
  - agência 2: mesma ordem que a referência
  - agência 3: mesma ordem que a referência
  - agência 4: mesma ordem que a referência
  - agência 5: mesma ordem que a referência
