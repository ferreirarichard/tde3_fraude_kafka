import sqlite3

DB = 'transacoes.db'

def create_table():
    conn = sqlite3.connect(DB)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS transacoes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cliente_id TEXT,
            cidade TEXT,
            amount REAL,
            timestamp TEXT,
            alerta TEXT
        )
    ''')
    conn.commit()
    conn.close()

def salvar_transacao(cliente_id, cidade, amount, timestamp, alerta=None):
    conn = sqlite3.connect(DB)
    cursor = conn.cursor()
    cursor.execute('''
        INSERT INTO transacoes (cliente_id, cidade, amount, timestamp, alerta)
        VALUES (?, ?, ?, ?, ?)
    ''', (cliente_id, cidade, amount, timestamp, alerta))
    conn.commit()
    conn.close()
