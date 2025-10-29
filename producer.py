from confluent_kafka import Producer
import json, random, time, datetime

p = Producer({'bootstrap.servers': 'localhost:9092'})

clientes = ['C001', 'C002', 'C003', 'C004', 'C005']
cidades = ['Juazeiro', 'Crato', 'Barbalha', 'Milagres', 'Brejo']

def gerar_transacao():
    return {
        "cliente_id": random.choice(clientes),
        "cidade": random.choice(cidades),
        "amount": round(random.uniform(50, 22000), 2),
        "timestamp": datetime.datetime.now().isoformat()
    }

def entrega(err, msg):
    if err:
        print("Erro ao enviar:", err)

if __name__ == "__main__":
    print("Producer rodando. Enviando transação a cada 3s...")
    try:
        while True:
            transacao = gerar_transacao()
            p.produce('transacoes', json.dumps(transacao).encode('utf-8'), callback=entrega)
            p.poll(0)
            print("Enviado:", transacao)
            time.sleep(3)
    except KeyboardInterrupt:
        print("Producer finalizado.")
    finally:
        p.flush()
