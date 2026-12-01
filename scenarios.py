"""Lotes fictícios de pedidos com defeitos de domínio controlados."""
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True, slots=True)
class Order:
    order_id: int
    customer_id: int
    order_date: date
    product: str
    quantity: int
    unit_price_cents: int
    channel: str
    payment_ref: str | None


def orders(size: int) -> Iterator[Order]:
    for i in range(size):
        yield Order(i, i % 1000, date(2025,1,1)+timedelta(days=i%365),
                    f"produto-{i%250}", -1 if i%100==0 else i%8+1,
                    1000+i%90000, ("APP","WEB","STORE")[i%3],
                    None if i%100==1 else f"ref-{i}")


def process(size: int, batch_size: int, on_batch) -> tuple[int,int]:
    if size < 0 or batch_size < 1:
        raise ValueError("Volume ou tamanho de lote inválido.")
    accepted = rejected = batch_accepted = batch_rejected = 0
    for order in orders(size):
        if order.quantity > 0 and order.payment_ref is not None:
            batch_accepted += 1
        else:
            batch_rejected += 1
        if batch_accepted + batch_rejected == batch_size:
            on_batch(batch_size,batch_accepted,batch_rejected)
            accepted += batch_accepted
            rejected += batch_rejected
            batch_accepted = batch_rejected = 0
    if batch_accepted + batch_rejected:
        on_batch(batch_accepted+batch_rejected,batch_accepted,batch_rejected)
        accepted += batch_accepted
        rejected += batch_rejected
    return accepted,rejected


def expected_rejections(size: int) -> int:
    return (size+99)//100 + (size+98)//100
