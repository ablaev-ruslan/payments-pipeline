import numpy as np
import pandas as pd
import uuid
import os

PROVIDERS = np.array(["stripe", "adyen", "paypal", "payfast"])
APPROVAL = np.array([0.93, 0.92, 0.90, 0.78])

COUNTRIES = np.array(["US", "DE", "GB", "UA", "BR"])
CURRENCIES = np.array(["USD", "EUR", "GBP", "UAH", "BRL"])
CHARGEBACK = np.array([0.005, 0.004, 0.005, 0.006, 0.030])

MCCS = np.array(["5411", "5812", "5999", "4829", "7995"])
DECLINE_REASONS = np.array(["insufficient_funds", "do_not_honor", "expired_card", "suspected_fraud"])

def make_transactions(n, rng, start, end):
    prov_idx = rng.integers(0, len(PROVIDERS), n)
    country_idx = rng.integers(0, len(COUNTRIES), n)

    approved = rng.random(n) < APPROVAL[prov_idx]

    span = int((end - start).total_seconds())
    offsets = rng.integers(0, span, n)
    base_time = start.value // 10**9 + offsets

    return pd.DataFrame({
        "transaction_id": [str(uuid.uuid4()) for _ in range(n)],
        "merchant_id": "m-" + rng.integers(1, 51, n).astype(str),
        "provider": PROVIDERS[prov_idx],
        "country": COUNTRIES[country_idx],
        "currency": CURRENCIES[country_idx],
        "cb_rate": CHARGEBACK[country_idx],
        "mcc": MCCS[rng.integers(0, len(MCCS), n)],
        "card_bin": rng.integers(400000, 560000, n).astype(str),
        "amount": np.round(rng.lognormal(3.5, 1.0, n), 2),
        "approved": approved,
        "base_ts": base_time,
    })

def expand_to_events(tx, rng):
    n = len(tx)  # сколько транзакций пришло (число строк)
    parts = []  # сюда сложим таблицы событий разных типов

    auth = tx.copy()  # копия таблицы: у каждой транзакции есть authorization
    auth["event_type"] = "authorization"  # новая колонка, во всех строках одно значение
    auth["status"] = np.where(tx["approved"], "approved", "declined")  # np.where: если условие True берём первое, иначе второе
    auth["decline_reason"] = np.where(tx["approved"], None, rng.choice(DECLINE_REASONS, n))  # у одобренных пусто, у отклонённых случайная причина
    
    auth["event_ts"] = tx["base_ts"]  # время события = время транзакции
    parts.append(auth)  # добавляем таблицу в список

    cap = tx[tx["approved"]].copy()  # фильтр: только одобренные транзакции
    cap["event_type"] = "capture"  # тип события: списание
    cap["status"] = "captured"  # статус: деньги списаны
    cap["decline_reason"] = None  # причины отказа нет
    cap["event_ts"] = cap["base_ts"] + rng.integers(1, 61, len(cap))  # время + случайные 1-60 секунд (61 не входит)
    parts.append(cap)

    r = rng.random(len(cap))  # случайное число 0..1 для каждого capture
    is_refund = r < 0.03  # True примерно у 3% строк: это возвраты
    is_cb = (~is_refund) & (rng.random(len(cap)) < cap["cb_rate"].to_numpy())  # ~ значит "не", & значит "и": чарджбэк только без возврата и по вероятности страны

    ref = cap[is_refund].copy()  # только строки с возвратом
    ref["event_type"] = "refund"  # тип события
    ref["status"] = "refunded"  # статус
    ref["event_ts"] = ref["event_ts"] + rng.integers(1, 11, len(ref)) * 86400  # +1-10 дней (в сутках 86400 секунд)
    parts.append(ref)

    cb = cap[is_cb].copy()  # только строки с чарджбэком
    cb["event_type"] = "chargeback"  # тип события
    cb["status"] = "lost"  # статус: спор проигран
    cb["event_ts"] = cb["event_ts"] + rng.integers(5, 41, len(cb)) * 86400  # +5-40 дней
    parts.append(cb)

    return pd.concat(parts, ignore_index=True)  # склеить все таблицы в одну, нумерация строк с 0

def finalize(ev, rng):
    n = len(ev)  # число событий
    ev["event_id"] = [str(uuid.uuid4()) for _ in range(n)]  # уникальный id каждого события
    ev["latency_ms"] = rng.lognormal(5.3, 0.5, n).astype(int)  # задержка: те же параметры, что в events.py; astype(int) отбрасывает дробную часть
    ev["event_time"] = pd.to_datetime(ev["event_ts"], unit="s", utc=True)  # unix-секунды в дату-время с часовым поясом UTC

    ev.loc[rng.random(n) < 0.02, "mcc"] = None  # у ~2% строк стираем mcc (.loc[маска, колонка] меняет только выбранные строки)
    ev.loc[rng.random(n) < 0.02, "card_bin"] = None  # то же для card_bin, маска новая, поэтому пропуски независимы

    cols = [
        "event_id", "transaction_id", "event_type", "merchant_id", "provider",
        "country", "mcc", "card_bin", "amount", "currency", "status",
        "decline_reason", "latency_ms", "event_time",
    ]  # итоговая схема, как у события в Kafka
    return ev[cols]  # оставляем только эти колонки в этом порядке

def add_duplicates(ev, rng, rate=0.02):
    dup = ev[rng.random(len(ev)) < rate]  # выбираем ~2% строк, маска из True/False
    return pd.concat([ev, dup], ignore_index=True)  # дописываем копии в конец: тот же event_id, это и есть дубли

def write_history(total_tx, chunk_size, out_dir, seed=42):
    os.makedirs(out_dir, exist_ok=True)  # создать папку; exist_ok: не ругаться, если она уже есть
    rng = np.random.default_rng(seed)  # один генератор на все чанки
    start = pd.Timestamp("2026-01-01")  # начало периода
    end = pd.Timestamp("2026-12-01")  # конец периода
    n_chunks = (total_tx + chunk_size - 1) // chunk_size  # сколько чанков (деление с округлением вверх)
    total_events = 0  # счётчик записанных событий

    for i in range(n_chunks):  # цикл по чанкам
        n = min(chunk_size, total_tx - i * chunk_size)  # в последнем чанке может быть меньше
        tx = make_transactions(n, rng, start, end)  # транзакции чанка
        ev = finalize(expand_to_events(tx, rng), rng)  # события по схеме Kafka
        ev = add_duplicates(ev, rng)  # подмешиваем дубли
        path = os.path.join(out_dir, f"events_{i:04d}.parquet")  # имя файла: events_0000.parquet (:04d: число из 4 цифр с нулями)
        ev.to_parquet(path, index=False)  # записать в Parquet, index=False: не писать номера строк
        total_events += len(ev)  # прибавляем размер чанка
        print(f"chunk {i + 1}/{n_chunks}: {len(ev)} events -> {path}")  # прогресс

    print("total events:", total_events)  # итог


if __name__ == "__main__":
    write_history(total_tx=6_000_000, chunk_size=500_000, out_dir="data/history")