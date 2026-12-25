"""Partitioned Event Bus supporting Apache Kafka (3+ partitions) and built-in 3-partition broker."""
from __future__ import annotations

import json
import threading
import zlib
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, List

from backend.config import BROKER_MODE, KAFKA_BOOTSTRAP_SERVERS, KAFKA_PARTITIONS, TOPICS


class PartitionedBroker:
    """Kafka-compatible 3+ partition event broker with live partition metrics."""

    def __init__(
        self,
        num_partitions: int = KAFKA_PARTITIONS,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        mode: str = BROKER_MODE,
    ) -> None:
        self.num_partitions = max(3, num_partitions)
        self.bootstrap_servers = bootstrap_servers
        self._lock = threading.Lock()
        self._queues: Dict[str, Dict[int, Deque[Dict[str, Any]]]] = {}
        self._offsets: Dict[str, Dict[int, int]] = {}
        self._subscribers: Dict[str, List[Callable[[Dict[str, Any]], None]]] = defaultdict(list)
        self._total_published: Dict[str, int] = defaultdict(int)
        self._partition_counts: Dict[str, Dict[int, int]] = {}

        for topic in TOPICS.values():
            self._init_topic(topic)

        self.backend_type = "memory-3p"
        self._kafka_producer = None
        if mode in ("kafka", "auto"):
            self._try_connect_kafka(required=(mode == "kafka"))

    def _init_topic(self, topic: str) -> None:
        if topic not in self._queues:
            self._queues[topic] = {p: deque(maxlen=5000) for p in range(self.num_partitions)}
            self._offsets[topic] = {p: 0 for p in range(self.num_partitions)}
            self._partition_counts[topic] = {p: 0 for p in range(self.num_partitions)}

    def _try_connect_kafka(self, required: bool = False) -> None:
        try:
            from kafka import KafkaProducer
            from kafka.admin import KafkaAdminClient, NewTopic

            admin = KafkaAdminClient(bootstrap_servers=self.bootstrap_servers, request_timeout_ms=1500)
            existing = set(admin.list_topics())
            to_create = [
                NewTopic(name=t, num_partitions=self.num_partitions, replication_factor=1)
                for t in TOPICS.values()
                if t not in existing
            ]
            if to_create:
                admin.create_topics(new_topics=to_create, validate_only=False)
            admin.close()

            self._kafka_producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k else None,
            )
            self.backend_type = "kafka"
        except Exception:
            self._kafka_producer = None
            if required:
                raise

    def partition_for_key(self, key: str) -> int:
        return zlib.crc32(str(key).encode("utf-8")) % self.num_partitions

    def publish(self, topic: str, key: str, value: Dict[str, Any]) -> Dict[str, Any]:
        self._init_topic(topic)
        partition = self.partition_for_key(key)

        if self._kafka_producer is not None:
            self._kafka_producer.send(topic, key=key, value=value, partition=partition)

        with self._lock:
            offset = self._offsets[topic][partition]
            self._offsets[topic][partition] += 1
            self._partition_counts[topic][partition] += 1
            self._total_published[topic] += 1
            envelope = {
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "key": key,
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "value": value,
            }
            self._queues[topic][partition].append(envelope)
            subs = list(self._subscribers.get(topic, []))

        for cb in subs:
            try:
                cb(envelope)
            except Exception:
                pass
        return envelope

    def subscribe(self, topic: str, callback: Callable[[Dict[str, Any]], None]) -> None:
        self._init_topic(topic)
        with self._lock:
            self._subscribers[topic].append(callback)

    def recent_events(self, topic: str, limit: int = 30) -> List[Dict[str, Any]]:
        self._init_topic(topic)
        with self._lock:
            items: List[Dict[str, Any]] = []
            for p in range(self.num_partitions):
                items.extend(self._queues[topic][p])
        items.sort(key=lambda e: e["ingested_at"], reverse=True)
        return items[:limit]

    def metrics(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "backend": self.backend_type,
                "num_partitions": self.num_partitions,
                "topics": {
                    topic: {
                        "total_messages": self._total_published[topic],
                        "partitions": dict(self._partition_counts[topic]),
                    }
                    for topic in self._queues
                },
            }
