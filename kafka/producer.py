#!/usr/bin/env python3
"""
Kafka Producer - Twitter Stream Simulator
Bu script Tweets.csv dosyasını okur ve her satırı Kafka'ya gönderir
"""

import csv
import json
import time
import random
from kafka import KafkaProducer
from kafka.errors import KafkaError
import sys
import os
from pathlib import Path
import argparse

# Kafka konfigürasyonu
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'tweets_topic'

def resolve_csv_path(cli_path: str | None) -> Path:
    """Tweets.csv yolu için sağlam çözümleme ve geri dönüşler.
    Öncelik: CLI -> ENV -> mevcut dizin -> script dizini
    """
    env_path = os.environ.get('CSV_PATH')
    candidates: list[Path] = []

    if cli_path:
        candidates.append(Path(cli_path).expanduser())
    if env_path:
        candidates.append(Path(env_path).expanduser())

    cwd = Path.cwd()
    script_dir = Path(__file__).resolve().parent
    repo_root = script_dir.parent

    candidates.extend([
        cwd / 'data' / 'Tweets.csv',
        repo_root / 'data' / 'Tweets.csv',
    ])

    for p in candidates:
        if p.is_file():
            return p

    # Hiçbiri bulunamazsa, son aday olarak repo_root altında döndür
    return repo_root / 'data' / 'Tweets.csv'

# Producer'ı oluştur
def create_producer():
    """Kafka Producer'ını oluştur"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            max_in_flight_requests_per_connection=1
        )
        print(f"✓ Kafka Producer başarıyla oluşturuldu: {KAFKA_BROKER}")
        return producer
    except Exception as e:
        print(f"✗ Kafka Producer oluşturulamadı: {e}")
        sys.exit(1)

def read_and_send_tweets(producer, csv_path: Path):
    """CSV dosyasını oku ve her satırı Kafka'ya gönder"""
    
    tweets_sent = 0
    errors = 0
    
    try:
        with open(csv_path, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            
            print(f"\n{'='*60}")
            print(f"CSV dosyası okunuyor: {csv_path}")
            print(f"Hedef Topic: {KAFKA_TOPIC}")
            print(f"{'='*60}\n")
            
            for row in reader:
                # Gerekli alanları çıkar ve temizle
                tweet_data = {
                    'tweet_id': row.get('tweet_id', ''),
                    'airline_sentiment': row.get('airline_sentiment', ''),
                    'airline': row.get('airline', ''),
                    'retweet_count': int(row.get('retweet_count', 0)) if row.get('retweet_count', '').isdigit() else 0,
                    'text': row.get('text', ''),
                    'tweet_created': row.get('tweet_created', '')
                }
                
                # Kafka'ya gönder
                try:
                    future = producer.send(
                        KAFKA_TOPIC,
                        key=tweet_data['tweet_id'],
                        value=tweet_data
                    )
                    
                    # Gönderimi onayla
                    record_metadata = future.get(timeout=10)
                    
                    tweets_sent += 1
                    
                    # Her 100 tweet'te bir ilerleme göster
                    if tweets_sent % 100 == 0:
                        print(f"✓ {tweets_sent} tweet gönderildi... "
                              f"(partition: {record_metadata.partition}, "
                              f"offset: {record_metadata.offset})")
                    
                    # Gerçek zamanlı akışı simüle et (0.01-0.1 saniye arası bekle)
                    time.sleep(random.uniform(0.01, 0.1))
                    
                except KafkaError as ke:
                    errors += 1
                    print(f"✗ Kafka hatası: {ke}")
                    if errors > 10:
                        print("Çok fazla hata! Durduruluyor...")
                        break
                    continue
                    
    except FileNotFoundError:
        print(f"✗ Dosya bulunamadı: {csv_path}")
        print("Lütfen aşağıdaki yollardan birini kullanın:")
        print("  - CSV'yi data/Tweets.csv konumuna yerleştirin (proje kökü)")
        print("  - --csv /tam/yol/Tweets.csv ile dosya yolunu belirtin")
        print("  - CSV_PATH ortam değişkeni ile dosya yolunu belirtin")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n\nKullanıcı tarafından durduruldu...")
    except Exception as e:
        print(f"✗ Beklenmeyen hata: {e}")
        sys.exit(1)
    finally:
        # İstatistikleri göster
        print(f"\n{'='*60}")
        print(f"ÖZET:")
        print(f"  Toplam gönderilen: {tweets_sent}")
        print(f"  Hatalar: {errors}")
        print(f"  Başarı oranı: {(tweets_sent/(tweets_sent+errors)*100):.2f}%" if (tweets_sent+errors) > 0 else "N/A")
        print(f"{'='*60}\n")
        
        # Producer'ı kapat
        producer.flush()
        producer.close()
        print("Producer kapatıldı.")

def main():
    """Ana fonksiyon"""
    print("\n" + "="*60)
    print("TWITTER STREAM SIMULATOR - KAFKA PRODUCER")
    print("="*60)
    
    parser = argparse.ArgumentParser(description="Kafka Producer - Twitter Stream Simulator")
    parser.add_argument("--csv", dest="csv", help="Tweets.csv tam veya göreli yolu")
    args = parser.parse_args()

    csv_path = resolve_csv_path(args.csv)
    print(f"✓ CSV yolu çözümlendi: {csv_path}")
    
    # Producer'ı oluştur
    producer = create_producer()
    
    # Tweet'leri oku ve gönder
    read_and_send_tweets(producer, csv_path)

if __name__ == "__main__":
    main()