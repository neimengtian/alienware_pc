import time
import random
import logging
from confluent_kafka import Producer
from loguru import logger



def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        logger.error('Message delivery failed: {}'.format(err))
        # raise IOError
        # todo 
        # what if the message can not be delivered to the target topic?
    else:
        # logger.info('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))
        pass

def encode(data):
    if isinstance(data, str):
        return data.encode('utf-8')
    else:
        return data

def produce_msgs(msgs, keys, svr, topic, use_delta=True):
    p = Producer(
        {
            'bootstrap.servers': svr,
        }
    )

    for data, key in zip(msgs, keys):
        # Trigger any available delivery report callbacks from previous produce() calls
        p.poll(0)
        if use_delta:
            time.sleep(random.randint(0, 3))
        if key is None:
            # Asynchronously produce a message, the delivery report callback
            # will be triggered from poll() above, or flush() below, when the message has
            # been successfully delivered or failed permanently.
            p.produce(topic, encode(data), callback=delivery_report)
        else:
            p.produce(topic, encode(data), key, callback=delivery_report)

    # Wait for any outstanding messages to be delivered and delivery report
    # callbacks to be triggered.
    p.flush()