import os
import sys
import random
import datetime
import json
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from databricks import sql

from kafka_utilities import get_kafka_producer
from json_utilities import CustomJsonEncoder, CustomJsonDecoder


topic = "products_topic"
producer = get_kafka_producer()

connection = sql.connect(
    server_hostname=os.environ['DATABRICKS_HOST'],
    http_path=os.environ['DATABRICKS_PATH'],
    access_token=os.environ['DATABRICKS_TOKEN'],
    _tls_no_verify=True,
)

cursor = connection.cursor()

cursor.execute('SELECT id, name from main.silver.current_customers')
customer_list = [c.asDict() for c in cursor]

cursor.execute('SELECT id, name, price from main.silver.current_products')
product_list = [p.asDict() for p in cursor]

cursor.close()
connection.close()

print(f"{len(customer_list)} customers found")
print("Products found:")
print(json.dumps(product_list, indent=4)+"\n")

topic = "invoices_topic"
producer = get_kafka_producer()

invoice_count = 1000
current_dt = None
ic = 1
for i in range(1,invoice_count + 1):  # 10000001
    dt = datetime.datetime.utcnow()
    if current_dt is not None and current_dt == dt:
        ic += 1
    else:
        ic = 1
        current_dt = dt
    invoice_id = f"in{current_dt.strftime('%Y%m%d%H%M%S%f')}-{str(ic).zfill(4)}"

    customer_id = customer_list[random.randrange(len(customer_list))]

    total = 0
    line_items = {}
    for k in range(random.randrange(1, 3)):
        product_id = product_list[random.randrange(len(product_list))]
        total += product_id['price']
        if product_id['id'] in line_items.keys():
            line_items[product_id['id']]['quantity'] += 1
        else:
            line_items[product_id['id']] = {'quantity': 1, 'product_id': product_id['id'], 'price': product_id['price']}

    invoice = {
        "timestamp": datetime.datetime.utcnow().isoformat(),
        "invoice_id": invoice_id,
        "customer_id": customer_id['id'],
        "total": total,
        "line_items": [v for k, v in line_items.items()]
    }
    print(json.dumps(invoice, cls=CustomJsonEncoder))
    producer.send(topic, json.dumps(invoice, cls=CustomJsonEncoder).encode())

producer.flush()
producer.close()

sys.exit(0)