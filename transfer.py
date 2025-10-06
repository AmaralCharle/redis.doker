import os
import time
from typing import Tuple
from dotenv import load_dotenv
import redis

load_dotenv()
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_PWD = os.getenv("REDIS_PASSWORD") # opcional

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB,
                password=REDIS_PWD, decode_responses=True)

print(f"Conectando ao Redis em {REDIS_HOST}:{REDIS_PORT}, db={REDIS_DB}")
try:
    print("Ping Redis:", r.ping())
except Exception as e:
    print("Falha ao conectar ao Redis:", e)
    exit(1)

def get_balances(src: str, dst: str) -> Tuple[int, int]:
    """Lê saldos atuais (inteiros). Se não existir, considera 0."""
    p = r.pipeline()
    p.get(src)
    p.get(dst)
    a, b = p.execute()
    a = int(a) if a is not None else 0
    b = int(b) if b is not None else 0
    return a, b

def transfer_atomic(src: str, dst: str, amount: int, max_retries: int = 8, backoff: float = 0.05) -> str:
    """
    Transfere `amount` de `src` para `dst` com atomicidade usando WATCH + MULTI/EXEC.
    Reexecuta automaticamente em caso de conflito (optimistic locking) com backoff exponencial.
    """
    if amount <= 0:
        return "Valor inválido"
    for attempt in range(1, max_retries + 1):
        try:
            with r.pipeline() as pipe:
                pipe.watch(src, dst)
                a_balance = pipe.get(src)
                a_balance = int(a_balance) if a_balance is not None else 0
                if a_balance < amount:
                    pipe.unwatch()
                    return "Saldo insuficiente"
                pipe.multi()
                pipe.decrby(src, amount)
                pipe.incrby(dst, amount)
                pipe.execute()
                return "Transferência bem-sucedida"
        except redis.WatchError:
            time.sleep(backoff * (2 ** (attempt - 1)))  # backoff exponencial
            continue
    return "Transação abortada após múltiplas tentativas (alta concorrência)"

def transfer_chain(a: str, b: str, c: str, amount_ab: int, amount_bc: int) -> str:
    """
    Transfere de A para B e de B para C em uma única transação/pipeline.
    Garante atomicidade das duas transferências.
    """
    with r.pipeline() as pipe:
        while True:
            try:
                pipe.watch(a, b, c)
                a_balance = pipe.get(a)
                b_balance = pipe.get(b)
                a_balance = int(a_balance) if a_balance is not None else 0
                b_balance = int(b_balance) if b_balance is not None else 0
                if a_balance < amount_ab or b_balance < amount_bc:
                    pipe.unwatch()
                    return "Saldo insuficiente em A ou B"
                pipe.multi()
                pipe.decrby(a, amount_ab)
                pipe.incrby(b, amount_ab)
                pipe.decrby(b, amount_bc)
                pipe.incrby(c, amount_bc)
                pipe.execute()
                return "Transferência em cadeia bem-sucedida"
            except redis.WatchError:
                time.sleep(0.05)
                continue

import threading

def transfer_job_worker(job_list: str, stop_event):
    """
    Consome jobs de transferência de uma lista Redis e aplica transfer_atomic.
    Cada job é uma string: src,dst,amount
    """
    while not stop_event.is_set():
        job = r.lpop(job_list)
        if job:
            try:
                src, dst, amt = job.split(",")
                amt = int(amt)
                result = transfer_atomic(src, dst, amt)
                print(f"Job {job}: {result}")
            except Exception as e:
                print(f"Erro no job {job}: {e}")
        else:
            time.sleep(0.1)

def start_transfer_workers(job_list: str, num_workers: int = 4, duration: int = 5):
    """
    Inicia múltiplos workers para consumir jobs de transferência.
    """
    stop_event = threading.Event()
    threads = []
    for _ in range(num_workers):
        t = threading.Thread(target=transfer_job_worker, args=(job_list, stop_event))
        t.start()
        threads.append(t)
    time.sleep(duration)
    stop_event.set()
    for t in threads:
        t.join()

def load_test(src: str, dst: str, amount: int, num_clients: int = 10, attempts: int = 20):
    """
    Simula múltiplos clientes concorrendo pela mesma conta.
    Mede taxa de abortos e re-tentativas.
    """
    aborts = 0
    successes = 0
    def client():
        nonlocal aborts, successes
        for _ in range(attempts):
            result = transfer_atomic(src, dst, amount)
            if "bem-sucedida" in result:
                successes += 1
            elif "abortada" in result:
                aborts += 1
    threads = []
    for _ in range(num_clients):
        t = threading.Thread(target=client)
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    print(f"Sucessos: {successes}, Abortos: {aborts}")

if __name__ == "__main__":
    try:
        SRC = os.getenv("SRC", "account_A")
        DST = os.getenv("DST", "account_B")
        AMT = int(os.getenv("AMOUNT", "30"))

        # Inicializa contas se não existirem
        if r.get(SRC) is None:
            r.set(SRC, 100)
            print(f"Conta {SRC} inicializada com saldo 100")
        if r.get(DST) is None:
            r.set(DST, 50)
            print(f"Conta {DST} inicializada com saldo 50")
        # Inicializa account_C para testes de cadeia/fila
        if r.get("account_C") is None:
            r.set("account_C", 30)
            print("Conta account_C inicializada com saldo 30")

        before = get_balances(SRC, DST)
        print(f"Saldos antes: {SRC}={before[0]} | {DST}={before[1]}")
        result = transfer_atomic(SRC, DST, AMT)
        print("Resultado:", result)
        after = get_balances(SRC, DST)
        print(f"Saldos depois: {SRC}={after[0]} | {DST}={after[1]}")

        # Teste de transferência em cadeia
        try:
            print("\nTeste: transfer_chain")
            before_chain = (r.get("account_A"), r.get("account_B"), r.get("account_C"))
            print(f"Saldos antes: A={before_chain[0]}, B={before_chain[1]}, C={before_chain[2]}")
            chain_result = transfer_chain("account_A", "account_B", "account_C", 10, 5)
            print("Resultado:", chain_result)
            after_chain = (r.get("account_A"), r.get("account_B"), r.get("account_C"))
            print(f"Saldos depois: A={after_chain[0]}, B={after_chain[1]}, C={after_chain[2]}")
        except Exception as e:
            print("Erro no teste de cadeia:", e)

        # Teste de fila de transferências
        try:
            print("\nTeste: fila de transferências")
            r.rpush("transfer_jobs", "account_A,account_B,10", "account_B,account_C,5")
            start_transfer_workers("transfer_jobs", num_workers=2, duration=2)
            print("Saldos após fila:", r.get("account_A"), r.get("account_B"), r.get("account_C"))
        except Exception as e:
            print("Erro no teste de fila:", e)

        # Teste de carga
        try:
            print("\nTeste: carga concorrente")
            load_test("account_A", "account_B", 1, num_clients=5, attempts=10)
            print("Saldos após carga:", r.get("account_A"), r.get("account_B"))
        except Exception as e:
            print("Erro no teste de carga:", e)

    except Exception as e:
        print("Erro durante execução:", e)