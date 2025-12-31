import json
import random
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer
from faker import Faker
import pandas as pd

print("=" * 70)
print("🏦 GÉNÉRATEUR DE TRANSACTIONS BANCAIRES")
print("=" * 70)

# ============================================
# CONFIGURATION
# ============================================

KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'transactions'
TRANSACTIONS_PER_SECOND = 5
FRAUD_RATE = 0.05  # 5% de fraudes

# ============================================
# INITIALISATION
# ============================================

fake = Faker(['fr_FR', 'ar_AA', 'en_US'])

print(f"\n📡 Connexion à Kafka ({KAFKA_BROKER})...")

try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=15000,
        request_timeout_ms=110000
    )
    print("✅ Connecté à Kafka avec succès !")
except Exception as e:
    print(f"❌ Erreur de connexion à Kafka : {e}")
    print("\n🔧 Vérifications à faire :")
    print("   1. Le conteneur hadoop-master est démarré ?")
    print("   2. Kafka tourne dans le conteneur ? (jps)")
    print("   3. Le port 9092 est exposé ?")
    exit(1)

# ============================================
# DONNÉES DE RÉFÉRENCE
# ============================================

COUNTRIES = ['Morocco', 'France', 'USA', 'UK', 'Germany', 'Spain', 'UAE']

CITIES = {
    'Morocco': ['Casablanca', 'Rabat', 'Marrakech', 'Fes', 'Tangier', 'Agadir'],
    'France': ['Paris', 'Lyon', 'Marseille', 'Nice', 'Toulouse'],
    'USA': ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Miami'],
    'UK': ['London', 'Manchester', 'Birmingham', 'Liverpool'],
    'Germany': ['Berlin', 'Munich', 'Hamburg', 'Frankfurt'],
    'Spain': ['Madrid', 'Barcelona', 'Valencia', 'Seville'],
    'UAE': ['Dubai', 'Abu Dhabi', 'Sharjah']
}

MERCHANTS = [
    'Carrefour', 'Marjane', 'Amazon', 'Walmart', 'Target',
    'McDonalds', 'KFC', 'Pizza Hut', 'Starbucks',
    'Shell', 'Total', 'BP', 'Afriquia',
    'Booking.com', 'Airbnb', 'Expedia',
    'Netflix', 'Spotify', 'Apple Store', 'Google Play'
]

MERCHANT_CATEGORIES = [
    'retail', 'restaurant', 'gas_station', 
    'online_shopping', 'travel', 'entertainment',
    'grocery', 'electronics', 'fashion'
]

CARD_TYPES = ['VISA', 'MASTERCARD', 'AMEX', 'DISCOVER']

TRANSACTION_TYPES = ['purchase', 'withdrawal', 'transfer', 'online_payment']

# Pool d'utilisateurs (pour cohérence)
NUM_USERS = 500
USERS = [f"USER_{i:04d}" for i in range(NUM_USERS)]

# Liste pour sauvegarder
transactions_list = []

# ============================================
# FONCTIONS DE GÉNÉRATION
# ============================================

def generate_normal_transaction():
    """Génère une transaction normale"""
    user_id = random.choice(USERS)
    country = random.choice(COUNTRIES)
    city = random.choice(CITIES[country])
    merchant = random.choice(MERCHANTS)
    category = random.choice(MERCHANT_CATEGORIES)
    
    # Montant normal (10 - 1000 USD)
    amount = round(random.uniform(10, 1000), 2)
    
    # Heure normale (6h - 23h)
    hour = random.randint(6, 23)
    
    transaction = {
        'transaction_id': f"TXN_{fake.uuid4()[:12]}",
        'timestamp': datetime.now().isoformat(),
        'user_id': user_id,
        'card_number': fake.credit_card_number()[-4:],  # Masqué (4 derniers chiffres)
        'card_type': random.choice(CARD_TYPES),
        'amount': amount,
        'currency': 'USD',
        'merchant': merchant,
        'merchant_category': category,
        'transaction_type': random.choice(TRANSACTION_TYPES),
        'country': country,
        'city': city,
        'is_fraud': False,
        'fraud_type': None,
        'hour': hour,
        'day_of_week': datetime.now().weekday(),
        'account_age_days': random.randint(30, 3650),
        'distance_from_home_km': random.randint(0, 50)
    }
    
    return transaction

def generate_fraudulent_transaction():
    """Génère une transaction frauduleuse"""
    
    fraud_patterns = [
        'high_amount',          # Montant très élevé
        'foreign_country',      # Pays suspect
        'unusual_time',         # Heure inhabituelle
        'rapid_succession',     # Transactions rapides
        'multiple_countries'    # Plusieurs pays
    ]
    
    fraud_type = random.choice(fraud_patterns)
    user_id = random.choice(USERS)
    
    if fraud_type == 'high_amount':
        amount = round(random.uniform(5000, 25000), 2)
        country = random.choice(COUNTRIES)
        hour = random.randint(6, 23)
        
    elif fraud_type == 'foreign_country':
        amount = round(random.uniform(500, 3000), 2)
        country = random.choice(['Russia', 'Nigeria', 'China', 'Unknown'])
        hour = random.randint(6, 23)
        
    elif fraud_type == 'unusual_time':
        amount = round(random.uniform(500, 3000), 2)
        country = random.choice(COUNTRIES)
        hour = random.randint(0, 5)  # 0h - 5h du matin
        
    elif fraud_type == 'rapid_succession':
        amount = round(random.uniform(300, 1500), 2)
        country = random.choice(COUNTRIES)
        hour = random.randint(6, 23)
        
    else:  # multiple_countries
        amount = round(random.uniform(500, 2500), 2)
        country = random.choice(['Brazil', 'Indonesia', 'Philippines'])
        hour = random.randint(6, 23)
    
    city = 'Unknown' if country in ['Russia', 'Nigeria', 'China', 'Unknown'] else random.choice(CITIES.get(country, ['Unknown']))
    merchant = random.choice(MERCHANTS)
    category = random.choice(MERCHANT_CATEGORIES)
    
    transaction = {
        'transaction_id': f"TXN_{fake.uuid4()[:12]}",
        'timestamp': datetime.now().isoformat(),
        'user_id': user_id,
        'card_number': fake.credit_card_number()[-4:],
        'card_type': random.choice(CARD_TYPES),
        'amount': amount,
        'currency': 'USD',
        'merchant': merchant,
        'merchant_category': category,
        'transaction_type': random.choice(TRANSACTION_TYPES),
        'country': country,
        'city': city,
        'is_fraud': True,
        'fraud_type': fraud_type,
        'hour': hour,
        'day_of_week': datetime.now().weekday(),
        'account_age_days': random.randint(1, 365),  # Comptes plus récents
        'distance_from_home_km': random.randint(1000, 10000)  # Très loin
    }
    
    return transaction

def generate_transaction():
    """Génère une transaction (normale ou frauduleuse)"""
    if random.random() < FRAUD_RATE:
        return generate_fraudulent_transaction()
    else:
        return generate_normal_transaction()

# ============================================
# BOUCLE PRINCIPALE
# ============================================

def main():
    print("\n" + "=" * 70)
    print("📊 CONFIGURATION")
    print("=" * 70)
    print(f"📡 Kafka Topic: {KAFKA_TOPIC}")
    print(f"⚡ Rate: {TRANSACTIONS_PER_SECOND} transactions/seconde")
    print(f"🚨 Taux de fraude: {FRAUD_RATE * 100}%")
    print(f"👥 Pool d'utilisateurs: {NUM_USERS} users")
    print("=" * 70)
    print("\n⌨️  Appuyez sur Ctrl+C pour arrêter\n")
    
    transaction_count = 0
    fraud_count = 0
    start_time = time.time()
    
    try:
        while True:
            # Générer transaction
            transaction = generate_transaction()
            
            # Envoyer à Kafka
            producer.send(KAFKA_TOPIC, transaction)
            # Sauvegarder localement
            transactions_list.append(transaction)
            
            # Compteurs
            transaction_count += 1
            if transaction['is_fraud']:
                fraud_count += 1
            
            # Affichage
            fraud_indicator = "🚨 FRAUDE" if transaction['is_fraud'] else "✅ NORMAL"
            fraud_type_str = f"({transaction['fraud_type']})" if transaction['is_fraud'] else ""
            
            print(f"{fraud_indicator:12} | {transaction['transaction_id']} | "
                  f"User: {transaction['user_id']} | "
                  f"${transaction['amount']:8.2f} | "
                  f"{transaction['country']:15} | "
                  f"{fraud_type_str}")
            
            # Stats toutes les 50 transactions
            if transaction_count % 50 == 0:
                elapsed = time.time() - start_time
                rate = transaction_count / elapsed if elapsed > 0 else 0
                fraud_rate_actual = (fraud_count / transaction_count) * 100
                
                print("\n" + "=" * 70)
                print("📊 STATISTIQUES")
                print("=" * 70)
                print(f"   Total transactions: {transaction_count}")
                print(f"   Fraudes détectées: {fraud_count} ({fraud_rate_actual:.2f}%)")
                print(f"   Transactions normales: {transaction_count - fraud_count}")
                print(f"   Rate actuel: {rate:.2f} txn/sec")
                print(f"   Durée: {elapsed:.2f} secondes")
                print("=" * 70 + "\n")
            
            # Délai pour respecter le rate
            time.sleep(1 / TRANSACTIONS_PER_SECOND)
            
    except KeyboardInterrupt:
        print("\n\n" + "=" * 70)
        print("⏹️  ARRÊT DU GÉNÉRATEUR")
        print("=" * 70)
        
        # Sauvegarder le dataset
        print("\n💾 Sauvegarde du dataset...")
        df = pd.DataFrame(transactions_list)
        output_file = '../datasets/transactions.csv'
        df.to_csv(output_file, index=False)
        
        # Stats finales
        elapsed = time.time() - start_time
        print(f"\n✅ Dataset sauvegardé : {output_file}")
        print(f"   Fichier: {len(transactions_list)} transactions")
        print(f"   Taille: {len(df)} lignes x {len(df.columns)} colonnes")
        
        print("\n📊 STATISTIQUES FINALES")
        print("=" * 70)
        print(f"   Total transactions: {transaction_count}")
        print(f"   Fraudes: {fraud_count} ({(fraud_count/transaction_count)*100:.2f}%)")
        print(f"   Normales: {transaction_count - fraud_count}")
        print(f"   Durée totale: {elapsed:.2f} secondes")
        print(f"   Rate moyen: {transaction_count/elapsed:.2f} txn/sec")
        print("=" * 70)
        
        # Fermer la connexion Kafka
        producer.close()
        print("\n✅ Générateur arrêté avec succès")

if __name__ == "__main__":
    # Attendre que Kafka soit prêt
    print("\n⏳ Attente de 5 secondes pour que Kafka soit prêt...")
    time.sleep(5)
    
    main()