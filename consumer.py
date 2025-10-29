from confluent_kafka import Consumer
import json, datetime
from database import salvar_transacao, create_table

create_table()

c = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'fraude_group',
    'auto.offset.reset': 'earliest'
})
c.subscribe(['transacoes'])

historico = {}

def detectar_fraude(t):
    cliente = t["cliente_id"]
    cidade = t["cidade"]
    amount = float(t["amount"])
    tempo = datetime.datetime.fromisoformat(t["timestamp"])
    alerta = None

    if amount >= 10000:
        alerta = "ALTO_VALOR"

    if cliente not in historico:
        historico[cliente] = []
    historico[cliente].append((tempo, cidade, amount))

    agora = tempo

    rec_60s = [x for x in historico[cliente] if (agora - x[0]).total_seconds() < 60]
    if len(rec_60s) >= 4:
        alerta = "TEMPO_60s"

    rec_10m = [x for x in historico[cliente] if (agora - x[0]).total_seconds() < 600]
    cidades_diff = {x[1] for x in rec_10m}
    if len(cidades_diff) >= 2:
        alerta = "GEO_10m"

    historico[cliente] = [x for x in historico[cliente] if (agora - x[0]).total_seconds() < 3600]

    return alerta

print("Consumer rodando. Aguardando mensagens...")
try:
    while True:
        msg = c.poll(1.0)
        if msg is None: continue
        if msg.error(): continue

        transacao = json.loads(msg.value().decode('utf-8'))
        alerta = detectar_fraude(transacao)
        salvar_transacao(transacao["cliente_id"], transacao["cidade"], transacao["amount"], transacao["timestamp"], alerta)

        if alerta:
            print(f"🚨 FRAUDE ({alerta}) -> {transacao}")
        else:
            print("Transação OK ->", transacao)
except KeyboardInterrupt:
    print("Consumer finalizado.")
finally:
    c.close()
