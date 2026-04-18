"""
elasticsearch_writer.py — Elasticsearch Yazma Servisi
=======================================================
İşlenmiş CDC eventlerini Elasticsearch'e async olarak yazar.

Neden Batch Yazma?
------------------
Her mesajı tek tek yazmak yerine batch'ler halinde yazıyoruz çünkü:
- Elasticsearch bulk API, bireysel isteklerden 10-100x daha hızlıdır
- Network overhead azalır
- Elasticsearch'in refresh interval'ından verimli yararlanılır

Upsert kullanıyoruz (insert or update):
- Aynı ürün birden fazla update edilirse son hali kalır
- Sıra dışı mesajlar sorun çıkarmaz (idempotent)
"""

import asyncio
import logging
import time
from typing import Any
from elasticsearch import AsyncElasticsearch
from elasticsearch.helpers import async_bulk

from config import settings
from metrics import messages_indexed_total, elasticsearch_batch_duration

logger = logging.getLogger(__name__)



class ElasticsearchWriter:
    """
    Elasticsearch'e async batch yazma yapan sınıf.

    Kullanım:
        async with ElasticsearchWriter() as writer:
            await writer.write(doc)
    """

    def __init__(self):
        # Elasticsearch async client
        self.client = AsyncElasticsearch(
            hosts=[settings.elasticsearch_url],
            # Bağlantı havuzu ayarları
            max_retries=3,
            retry_on_timeout=True,
        )
        self.index = settings.elasticsearch_index
        logger.info(f"Elasticsearch writer hazır: {settings.elasticsearch_url}")

    async def ensure_index_exists(self) -> None:
        """
        Elasticsearch index'ini ve mapping'ini oluşturur.
        Index zaten varsa hata vermez.

        Mapping neden önemli?
        - Elasticsearch tipi otomatik tahmin eder ama yanılabilir
        - price alanını keyword yerine float olarak tanımlamalıyız
        - cdc_operation alanını keyword olarak tanımlamalıyız (aggregation için)
        """
        mapping = {
            "mappings": {
                "properties": {
                    "id":            {"type": "integer"},
                    "name":          {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
                    "description":   {"type": "text"},
                    "price":         {"type": "float"},
                    "stock":         {"type": "integer"},
                    "category":      {"type": "keyword"},
                    "is_active":     {"type": "boolean"},
                    "created_at":    {"type": "date"},
                    "updated_at":    {"type": "date"},
                    "indexed_at":    {"type": "date"},
                    "cdc_operation": {"type": "keyword"},   # c, u, d, r
                    "cdc_table":     {"type": "keyword"},
                    "cdc_source_ts_ms": {"type": "long"},
                }
            },
            "settings": {
                "number_of_shards": 1,       # Dev ortamı için tek shard yeterli
                "number_of_replicas": 0,     # Dev ortamında replica gereksiz
                "refresh_interval": "1s",    # Her 1 saniyede bir refresh (prod'da artır)
            }
        }

        # Index yoksa oluştur
        if not await self.client.indices.exists(index=self.index):
            await self.client.indices.create(index=self.index, body=mapping)
            logger.info(f"Elasticsearch index oluşturuldu: {self.index}")
        else:
            logger.info(f"Elasticsearch index zaten var: {self.index}")

    async def bulk_upsert(self, documents: list[dict]) -> tuple[int, int]:
        """
        Belge listesini Elasticsearch'e bulk upsert yapar.

        Upsert = insert + update:
        - Belge yoksa ekle (insert)
        - Belge varsa güncelle (update)
        - Belge ID olarak ürünün id'sini kullanıyoruz

        Args:
            documents: Elasticsearch'e yazılacak dict listesi

        Returns:
            (başarılı_sayısı, hatalı_sayısı) tuple'ı
        """
        if not documents:
            return 0, 0

        start_time = time.monotonic()

        # Bulk API için action listesi oluştur
        # Her action: _index, _id ve _source içerir
        actions = []
        for doc in documents:
            action = {
                "_index": self.index,
                "_id": str(doc["id"]),    # Ürün ID'si → ES document ID
                "_source": doc,
                # update_or_insert: belge yoksa ekle, varsa güncelle
                # doc_as_upsert=True: eğer belge yoksa yeni oluştur
            }
            actions.append(action)

        # async_bulk ile toplu yazma
        # raise_on_error=False → kısmi hatalar exception fırlatmasın
        success_count, error_list = await async_bulk(
            client=self.client,
            actions=actions,
            raise_on_error=False,
            raise_on_exception=False,
        )

        # Hata varsa logla
        error_count = len(error_list) if error_list else 0
        if error_count > 0:
            for error in error_list[:3]:  # İlk 3 hatayı logla
                logger.error(f"Elasticsearch yazma hatası: {error}")

        # Metrik güncelle
        duration = time.monotonic() - start_time
        elasticsearch_batch_duration.observe(duration)

        if success_count > 0:
            messages_indexed_total.labels(
                index=self.index,
                operation="bulk_upsert"
            ).inc(success_count)

        logger.info(
            f"Elasticsearch batch: {success_count} başarılı, "
            f"{error_count} hatalı, {duration:.3f}s"
        )

        return success_count, error_count

    async def handle_delete(self, product_id: int) -> bool:
        """
        Ürün silme event'ini Elasticsearch'e yansıtır.
        CDC'de delete event geldiğinde çağrılır.

        Silme yerine is_active=false da yapabilirdik (soft delete),
        burada hard delete tercih ediyoruz.
        """
        try:
            await self.client.delete(
                index=self.index,
                id=str(product_id),
                ignore=[404],    # Zaten yoksa hata verme
            )
            logger.info(f"Elasticsearch'ten silindi: product_id={product_id}")
            return True
        except Exception as e:
            logger.error(f"Elasticsearch silme hatası: {e}")
            return False

    async def close(self) -> None:
        """Bağlantıyı kapatır. Graceful shutdown'da çağrılır."""
        await self.client.close()
        logger.info("Elasticsearch bağlantısı kapatıldı")

    # Context manager desteği (async with ElasticsearchWriter() as writer)
    async def __aenter__(self):
        await self.ensure_index_exists()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
