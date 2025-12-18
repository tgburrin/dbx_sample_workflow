import sys
import uuid
import datetime
import json

from kafka_utilities import get_kafka_producer
from json_utilities import CustomJsonEncoder, CustomJsonDecoder


def create_customers(kp):
    for i in range(0, 50000):
        msg = {
            "id": uuid.uuid1(),
            "timestamp": datetime.datetime.utcnow(),
            "name": f"client{str(i+1).zfill(10)}"
        }
        print(json.dumps(msg, cls=CustomJsonEncoder))
        kp.send(topic, json.dumps(msg, cls=CustomJsonEncoder).encode())

    kp.flush()

topic = "customers_topic"
producer = get_kafka_producer()

create_customers(producer)
# msg = {
#     "id": "16781f90-dacc-11f0-8248-c676684a80c3",
#     "timestamp": datetime.datetime.utcnow(),
#     "name": "sample.user@nowhere.com",
# }
# print(json.dumps(msg, cls=CustomJsonEncoder))
# producer.send(topic, json.dumps(msg, cls=CustomJsonEncoder).encode())

producer.flush()
producer.close()

sys.exit(0)