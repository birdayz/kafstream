"""One command of tests/interop.rs, for librdkafka. The same commands and lines as dev/interop/java/Interop.java."""

import json
import select
import sys
import time

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TIMESTAMP_LOG_APPEND_TIME,
    TopicPartition,
)


def say(event, **fields):
    print(json.dumps({"e": event, "at": int(time.time() * 1000), **fields}), flush=True)


def unhex(text):
    return None if text is None else bytes.fromhex(text)


def tohex(data):
    return None if data is None else data.hex()


def config(brokers, settings):
    pairs = dict(setting.split("=", 1) for setting in settings)
    return {"bootstrap.servers": brokers, **pairs}


def produce(settings):
    transactional = "transactional.id" in settings
    producer = Producer(settings)
    if transactional:
        producer.init_transactions(30)
    sent = []

    def delivered(at):
        def callback(error, message):
            if error is not None:
                # What an abort takes back before it is sent has no offset.
                sent[at] = {"p": message.partition(), "o": -1, "error": str(error)}
            else:
                sent[at] = {"p": message.partition(), "o": message.offset()}

        return callback

    for text in sys.stdin:
        line = json.loads(text)
        if "txn" in line:
            if line["txn"] == "begin":
                producer.begin_transaction()
            elif line["txn"] == "commit":
                producer.commit_transaction(30)
            else:
                # An abort drops what has not been sent yet.
                producer.flush(30)
                producer.abort_transaction(30)
            continue
        sent.append(None)
        fields = {
            "key": unhex(line["key"]),
            "value": unhex(line["value"]),
            "headers": [(name, unhex(value)) for name, value in line["headers"]],
            "on_delivery": delivered(len(sent) - 1),
        }
        if line["partition"] is not None:
            fields["partition"] = line["partition"]
        if line["timestamp"] is not None:
            fields["timestamp"] = line["timestamp"]
        producer.produce(line["topic"], **fields)
        producer.poll(0)
    if producer.flush(60) != 0:
        raise RuntimeError("not all records were sent")
    for at in sent:
        say("sent", **at)


def headers(message):
    return [[name, tohex(value)] for name, value in message.headers() or []]


def consume(settings, what):
    ends = {}
    for part in what.split(","):
        topic, partition, end = part.split(":")
        ends[(topic, int(partition))] = int(end)
    consumer = Consumer({"group.id": "interop-reader", "enable.partition.eof": True, **settings})
    consumer.assign([TopicPartition(t, p, 0) for t, p in ends])
    left = {tp for tp, end in ends.items() if end > 0}
    deadline = time.time() + 60
    while left:
        if time.time() > deadline:
            raise RuntimeError(f"no end in sight: {left}")
        message = consumer.poll(0.1)
        if message is None:
            continue
        at = (message.topic(), message.partition())
        if message.error() is not None:
            if message.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(message.error())
            if message.offset() >= ends[at]:
                left.discard(at)
            continue
        kind, timestamp = message.timestamp()
        say(
            "record",
            t=message.topic(),
            p=message.partition(),
            o=message.offset(),
            timestamp=timestamp,
            append=kind == TIMESTAMP_LOG_APPEND_TIME,
            key=tohex(message.key()),
            value=tohex(message.value()),
            headers=headers(message),
        )
    consumer.close()


def partitions(list_):
    return [[tp.topic, tp.partition] for tp in list_]


def member(settings, topics):
    consumer = Consumer({"enable.auto.commit": False, **settings})
    # Without a call of assign in these, the client does what its protocol asks for.
    consumer.subscribe(
        topics.split(","),
        on_assign=lambda _, list_: say("assigned", partitions=partitions(list_)),
        on_revoke=lambda _, list_: say("revoked", partitions=partitions(list_)),
        on_lost=lambda _, list_: say("lost", partitions=partitions(list_)),
    )
    while True:
        if select.select([sys.stdin], [], [], 0)[0]:
            if sys.stdin.readline().strip() in ("stop", ""):
                break
        messages = consumer.consume(500, 0.1)
        ahead = {}
        for message in messages:
            if message.error() is not None:
                say("error", m=str(message.error()))
                continue
            say("record", t=message.topic(), p=message.partition(), o=message.offset())
            ahead[(message.topic(), message.partition())] = message.offset() + 1
        if not ahead:
            continue
        try:
            offsets = [TopicPartition(t, p, o) for (t, p), o in ahead.items()]
            for done in consumer.commit(offsets=offsets, asynchronous=False):
                if done.error is not None:
                    say("commit-failed", m=str(done.error))
                else:
                    say("committed", t=done.topic, p=done.partition, o=done.offset)
        except KafkaException as error:
            say("commit-failed", m=str(error))
    consumer.close()
    say("closed")


def committed(settings, what):
    consumer = Consumer(settings)
    wanted = []
    for part in what.split(","):
        topic, partition = part.split(":")
        wanted.append(TopicPartition(topic, int(partition)))
    for tp in consumer.committed(wanted, 30):
        none = tp.offset < 0
        say(
            "offset",
            t=tp.topic,
            p=tp.partition,
            o=None if none else tp.offset,
            epoch=None if none or tp.leader_epoch is None or tp.leader_epoch < 0 else tp.leader_epoch,
            metadata=None if none else tp.metadata or "",
        )
    consumer.close()


def commit(settings):
    consumer = Consumer(settings)
    offsets = []
    for text in sys.stdin:
        line = json.loads(text)
        fields = {}
        if line["metadata"]:
            fields["metadata"] = line["metadata"]
        if line["epoch"] is not None:
            fields["leader_epoch"] = line["epoch"]
        offsets.append(TopicPartition(line["t"], line["p"], line["o"], **fields))
    for done in consumer.commit(offsets=offsets, asynchronous=False):
        if done.error is not None:
            raise KafkaException(done.error)
    consumer.close()


def main():
    command, brokers, *rest = sys.argv[1:]
    if command == "produce":
        produce(config(brokers, rest))
    elif command == "consume":
        consume(config(brokers, rest[1:]), rest[0])
    elif command == "member":
        member(config(brokers, rest[1:]), rest[0])
    elif command == "committed":
        committed(config(brokers, rest[1:]), rest[0])
    elif command == "commit":
        commit(config(brokers, rest))
    else:
        raise ValueError(command)


main()
