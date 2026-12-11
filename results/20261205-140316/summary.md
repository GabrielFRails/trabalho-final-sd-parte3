### Resumo para o README (AWS)

| Rodada | Operações por agência | Faltando / dup. / FIFO | Estados distintos | Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | Tempo |
|---:|---:|---|---:|---:|---|---|---:|
| 1 | 5 | FALHOU: branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded | – | – | – | – | – |
| 2 | 5 | FALHOU: branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded | – | – | – | – | – |
| 3 | 5 | FALHOU: branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded | – | – | – | – | – |
| 4 | 5 | FALHOU: branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded | – | – | – | – | – |

### Detalhes UDP e ordem por agência

- **Rodada 1** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - Falhou: `branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded`
- **Rodada 2** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - Falhou: `branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded`
- **Rodada 3** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - Falhou: `branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded`
- **Rodada 4** — 5 ops/agência (seed 7), agências `[0, 1, 2, 3, 4, 5]`:
  - Falhou: `branch 3 (16.146.107.32:5679): DEADLINE_EXCEEDED: Deadline Exceeded`
