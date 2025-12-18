import os
import sys
import uuid
import json
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from databricks import sql

from json_utilities import CustomJsonEncoder
from kafka_utilities import get_kafka_producer


topic = "products_topic"
producer = get_kafka_producer()

connection = sql.connect(
    server_hostname=os.environ['DATABRICKS_HOST'],
    http_path=os.environ['DATABRICKS_PATH'],
    access_token=os.environ['DATABRICKS_TOKEN'],
    _tls_no_verify=True,
)

cursor = connection.cursor()
cursor.execute('SELECT * from main.silver.current_products')
product_list = {r['name']: r.asDict() for r in cursor}
cursor.close()
connection.close()

print(json.dumps(product_list, indent=4, cls=CustomJsonEncoder)+"\n")

PRODUCTS = [
    ('product a', 500, None),
    ('product b', 2000, None),
    ('product c', 1500, None),
    ('product d', 5000, None),
    ('product e', 2500, None),
    ('product f', 3000, None),
    ('product g', 4000, None),
    ('product h', 5000, None),
    ('product i', 4500, None),
    ('product j', 2500, None),
    ('product k', 2500, None),
    ('product l', 1050, 'product y'),
    ('product m', 42500, 'product z'),
]

nname = set()
for (product_name, price, oldname) in PRODUCTS:
    if product_name in nname:
        raise ValueError(f"Duplicate product name: {product_name}")
    else:
        nname.add(product_name)

# rec = {
#     "id": '04d66401-4fbb-4a91-90a4-9a1c01f56f42',
#     "name": 'product y',
#     "price": 1050,
# }
# print(json.dumps(rec, cls=CustomJsonEncoder))
# producer.send(topic, json.dumps(rec, cls=CustomJsonEncoder).encode())
#
# producer.flush()
# producer.close()
# sys.exit(0)

for (product_name, price, oldname) in PRODUCTS:
    if oldname is not None and oldname in product_list.keys():
        rec_id = product_list[oldname]['id']
        print(f"{oldname} -> {product_name}")
    elif product_name in product_list.keys():
        rec_id = product_list[product_name]['id']

        if product_list[product_name]['price'] == price:
            # If the only other attribute is the same, no-op this
            continue

        print(f"Updating {product_name}")

    else:
        rec_id = str(uuid.uuid4())
        print(f"Creating {product_name}")

    rec = {
        "id": rec_id,
        "name": product_name,
        "price": price,
    }
    print(json.dumps(rec, cls=CustomJsonEncoder))
    producer.send(topic, json.dumps(rec, cls=CustomJsonEncoder).encode())

producer.flush()
producer.close()

sys.exit(0)