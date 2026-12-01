# Data Pipeline Observability

Componentes reutilizáveis de observabilidade operacional em Python e SQLite. A implementação é independente e utiliza exclusivamente dados fictícios.

## Arquitetura

```mermaid
flowchart LR
 A[Pipeline consumidor] --> B[Monitor de execução]
 B --> C[Eventos JSON estruturados]
 B --> D[Auditoria persistente SQLite]
 A --> E[Métricas agregadas por lote]
 E --> B
 D --> F[Indicadores por pipeline]
 F --> G[Análise operacional e SLA]
```

## Funcionalidades

- Identificador único de execução e vínculo entre etapas por parent_id.
- Estados running, success e failure; finalização condicional impede sobrescrita de estado terminal.
- Registro de início, fim, duração monotônica e violação de SLA.
- Contagens de recebidos, aceitos e rejeitados, com invariantes de integridade.
- Classificação de falhas de qualidade, transitórias e inesperadas; exceções são propagadas.
- Logs JSON correlacionados por run_id, sem payload ou mensagem de exceção.
- Indicadores agregados por pipeline e início de execução: taxa de sucesso, rejeição, duração média e violações de SLA.

## Decisões técnicas

O monitor persiste início e fim em transações curtas e agrega métricas em memória por lote, evitando escrita por registro. O índice composto atende consultas por pipeline e período. A taxa de sucesso considera apenas execuções finalizadas. Os volumes representam operações observadas, não entidades distintas: ao instrumentar várias etapas, uma entidade pode ser contada mais de uma vez. O SLA é um limite de duração verificado na finalização, não um mecanismo de cancelamento ou alerta externo. Interrupções abruptas podem deixar execuções running para reconciliação pelo consumidor. A persistência da auditoria é independente da transação de negócio; falhas do próprio armazenamento de auditoria são propagadas.

## Exemplo

```python
from observability import Monitor
from scenarios import process

monitor = Monitor("observability.sqlite3")
with monitor.track("pedidos", "qualidade", sla_seconds=30) as (run_id, metrics):
    process(10000, 1000, metrics.add)
print(monitor.summary("pedidos"))
```

O cenário gera pedidos com oito atributos, incluindo datas, quantidade, preço, cliente e referência de pagamento. Defeitos determinísticos de domínio e completude permitem calcular previamente a quantidade de registros aceitos e rejeitados.

## Testes e benchmark

Python 3.10 ou superior; nenhuma dependência externa.

```bash
python demo.py
python -m unittest discover -s tests -v
python benchmark.py --sizes 10000 100000 1000000 --repeats 5
```

O benchmark compara o mesmo processamento sem instrumentação persistente e com monitoramento por lote, incluindo duas transações SQLite e logs JSON locais. Usa aquecimento, cinco repetições, ordem alternada, arquivos temporários independentes e verificação dos resultados esperados. A inicialização do banco e consulta final de indicadores ficam fora da medição. O objetivo é medir o custo incremental da instrumentação, não comparar mecanismos de processamento distribuído.

Resultados serão incorporados após validação.
