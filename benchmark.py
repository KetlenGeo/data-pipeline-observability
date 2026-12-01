"""Compara processamento idêntico sem e com instrumentação agregada por lote."""
import argparse
import json
import logging
import platform
import sqlite3
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter

from observability import Monitor
from scenarios import process, expected_rejections


def measure(size: int, repeats: int, batch_size: int) -> dict:
    samples = {"baseline": [], "monitored": []}
    expected = (size-expected_rejections(size),expected_rejections(size))
    with tempfile.TemporaryDirectory() as directory:
        for i in range(repeats+1):
            for mode in (list(samples) if i%2==0 else list(reversed(samples))):
                # Inicialização do banco fora da medição; início/fim persistentes dentro.
                logger = logging.Logger("benchmark",level=logging.INFO)
                path = Path(directory)/f"{i}-{mode}.sqlite3"
                with (Path(directory)/f"{i}-{mode}.jsonl").open("w",encoding="utf-8") as stream:
                    handler = logging.StreamHandler(stream)
                    logger.addHandler(handler)
                    monitor = Monitor(str(path),logger) if mode=="monitored" else None
                    started = perf_counter()
                    if monitor is None:
                        result = process(size,batch_size,lambda *_: None)
                    else:
                        with monitor.track("pedidos","quality",3600) as (_,metrics):
                            result = process(size,batch_size,metrics.add)
                    elapsed = perf_counter()-started
                    if result != expected:
                        raise RuntimeError("Resultado funcional divergente.")
                    if monitor is not None:
                        summary = monitor.summary("pedidos")
                        if (summary["accepted"],summary["rejected"],summary["succeeded"]) != (*expected,1):
                            raise RuntimeError("Auditoria divergente.")
                    if i:
                        samples[mode].append(elapsed)
                    logger.removeHandler(handler)
                    handler.close()
    times = {k:median(v) for k,v in samples.items()}
    return {"rows":size,"batch_size":batch_size,"accepted":expected[0],"rejected":expected[1],
            "samples_seconds":samples,"median_seconds":times,
            "overhead_seconds":times["monitored"]-times["baseline"],
            "overhead_percent":(times["monitored"]/times["baseline"]-1)*100}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes",nargs="+",type=int,default=[10000,100000,1000000])
    parser.add_argument("--repeats",type=int,default=5)
    parser.add_argument("--batch-size",type=int,default=1000)
    args = parser.parse_args()
    if min(args.sizes)<1 or args.repeats<1 or args.batch_size<1:
        parser.error("Parâmetros devem ser positivos.")
    print(json.dumps({"scenario":"monitoring_overhead","python":platform.python_version(),
                      "sqlite":sqlite3.sqlite_version,"platform":platform.platform(),"repeats":args.repeats}),flush=True)
    for size in args.sizes:
        print(json.dumps(measure(size,args.repeats,args.batch_size)),flush=True)


if __name__ == "__main__":
    main()
