"""Exemplo de execução monitorada com dados fictícios."""
import json
import logging
from observability import Monitor, QualityError
from scenarios import process


def main():
    logging.basicConfig(level=logging.INFO,format="%(message)s")
    monitor = Monitor("observability.sqlite3")
    with monitor.track("pedidos","qualidade",30) as (run_id,metrics):
        process(10000,1000,metrics.add)
        if metrics.rejected / metrics.received > 0.05:
            raise QualityError("Limite de rejeição excedido.")
        with monitor.track("pedidos","publicacao_simulada",10,parent_id=run_id):
            pass
    print(json.dumps(monitor.summary("pedidos"),ensure_ascii=False,indent=2))


if __name__ == "__main__":
    main()
