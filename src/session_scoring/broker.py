"""Shared RabbitMQ connection and queue declaration contract."""

import asyncio
import random

import aio_pika


BROKER_ERRORS = (aio_pika.exceptions.AMQPException, aio_pika.exceptions.ChannelInvalidStateError,
                 ConnectionError, OSError, asyncio.TimeoutError)


async def open_broker(settings):
    connection = await aio_pika.connect(
        host=settings.mq_host, port=settings.mq_port, login=settings.mq_user,
        password=settings.mq_password, heartbeat=30, timeout=10,
        client_properties={"connection_name": "session-scoring"})
    try:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=settings.prefetch)
        queue = await channel.declare_queue(settings.mq_queue, durable=True, auto_delete=False,
            arguments={"x-queue-type": "classic", "x-max-length-bytes": settings.queue_bytes,
                       "x-overflow": "reject-publish"})
        return connection, channel, queue
    except BaseException:
        await connection.close()
        raise


async def backoff(attempt, stop):
    delay = min(30, 2 ** min(attempt, 5)) * random.uniform(0.8, 1.2)
    try:
        await asyncio.wait_for(stop.wait(), timeout=delay)
    except asyncio.TimeoutError:
        pass
