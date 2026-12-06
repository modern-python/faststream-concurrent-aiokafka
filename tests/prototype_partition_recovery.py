"""Throwaway Redpanda spike. Run with uv run --no-sync python -m tests.prototype_partition_recovery."""

import asyncio
import os
import uuid

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.structs import ConsumerRecord, TopicPartition
from faststream.exceptions import NackMessage


class PartitionRecovery(ConsumerRebalanceListener):
    def __init__(self, consumer: AIOKafkaConsumer) -> None:
        self.consumer = consumer
        self.tokens: dict[TopicPartition, object] = {}
        self.assigned = asyncio.Event()
        self.revoked = asyncio.Event()
        self.slot = asyncio.Semaphore(1)
        self.attempts: list[int] = []

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        for partition in revoked:
            self.tokens.pop(partition, None)
        if revoked:
            self.revoked.set()

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        for partition in assigned:
            self.tokens[partition] = object()
        if assigned:
            self.assigned.set()

    async def dispatch_fetched(self, record: ConsumerRecord, waiting: asyncio.Event, permission: asyncio.Event) -> bool:
        partition = TopicPartition(record.topic, record.partition)
        token = self.tokens[partition]
        waiting.set()
        async with self.slot:
            await permission.wait()
            if self.tokens.get(partition) is not token:
                return False
            self.attempts.append(record.offset)
            return True

    def pause_for_recovery(self, partition: TopicPartition) -> object:
        self.consumer.pause(partition)
        token = object()
        self.tokens[partition] = token
        return token

    def resume_if_owned(self, partition: TopicPartition, token: object, offset: int) -> bool:
        if self.tokens.get(partition) is not token:
            return False
        self.consumer.seek(partition, offset)
        self.consumer.resume(partition)
        return True


async def run_scenario(bootstrap: str, *, rebalance: bool) -> None:
    topic = f"nv12795-prototype-{uuid.uuid4().hex}"
    partition = TopicPartition(topic, 0)
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(topic, 1, 1)])
        try:
            async with AIOKafkaProducer(bootstrap_servers=bootstrap) as producer:
                for value in (b"failed", b"already fetched"):
                    await producer.send_and_wait(topic, value)
            await verify_recovery(bootstrap, partition, rebalance=rebalance)
        finally:
            await admin.delete_topics([topic])
    finally:
        await admin.close()


async def verify_recovery(bootstrap: str, partition: TopicPartition, *, rebalance: bool) -> None:  # noqa: PLR0915
    options = {
        "bootstrap_servers": bootstrap,
        "group_id": partition.topic,
        "enable_auto_commit": False,
        "auto_offset_reset": "earliest",
    }
    consumer = AIOKafkaConsumer(**options)
    recovery = PartitionRecovery(consumer)
    observer = AIOKafkaConsumer(**options)
    consumer.subscribe([partition.topic], listener=recovery)
    async with consumer, observer:
        await recovery.assigned.wait()
        failed = await consumer.getone(partition)
        assert failed.offset == 0
        await consumer.commit({partition: failed.offset})

        release_failure = asyncio.Event()
        failure_started = asyncio.Event()

        async def publish_failed_handoff() -> None:
            await release_failure.wait()
            raise NackMessage

        async def fail_handoff() -> object:
            async with recovery.slot:
                recovery.attempts.append(failed.offset)
                failure_started.set()
                try:
                    await publish_failed_handoff()
                except NackMessage:
                    return recovery.pause_for_recovery(partition)
                raise AssertionError

        async with asyncio.TaskGroup() as tasks:
            handoff = tasks.create_task(fail_handoff())
            await failure_started.wait()
            fetched = await consumer.getone(partition)
            assert fetched.offset == 1
            waiting = asyncio.Event()
            permission = asyncio.Event()
            stale = tasks.create_task(recovery.dispatch_fetched(fetched, waiting, permission))
            await waiting.wait()
            assert not stale.done()
            release_failure.set()
            token = await handoff
            assert await observer.committed(partition) == 0

            if rebalance:
                recovery.assigned.clear()
                async with AIOKafkaConsumer(partition.topic, **options):
                    await recovery.revoked.wait()
                    assert not recovery.resume_if_owned(partition, token, failed.offset)
                await recovery.assigned.wait()
                assert not recovery.resume_if_owned(partition, token, failed.offset)
            else:
                assert recovery.resume_if_owned(partition, token, failed.offset)

            permission.set()
            assert not await stale

        for offset in (0, 1):
            replay = await consumer.getone(partition)
            assert replay.offset == offset
            assert await recovery.dispatch_fetched(replay, asyncio.Event(), permission)
            await consumer.commit({partition: offset + 1})
        assert recovery.attempts == [0, 0, 1]
        assert await observer.committed(partition) == 2
        print(f"rebalance={rebalance}: fenced offset 1; attempts={recovery.attempts}; committed 0 → 2")  # noqa: T201


async def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    async with asyncio.timeout(60):
        await run_scenario(bootstrap, rebalance=False)
        await run_scenario(bootstrap, rebalance=True)


if __name__ == "__main__":
    asyncio.run(main())
