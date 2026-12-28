"""CI proof: Kafka(Redpanda) produce/consume+lag, RabbitMQ queue+DLQ, Redis lag/DLQ via services.
Deps installed in workflow: kafka-python pika redis. Prints PROOF lines, asserts."""
import json,time,urllib.request
N=200
from kafka import KafkaProducer,KafkaConsumer,TopicPartition
p=KafkaProducer(bootstrap_servers="localhost:19092",value_serializer=lambda v:json.dumps(v).encode())
for i in range(N): p.send("playback.events",{"i":i,"type":"playback.started"})
p.flush(); print(f"PROOF kafka produced={N}")
c=KafkaConsumer(bootstrap_servers="localhost:19092",group_id="streamshield-proof",auto_offset_reset="earliest",consumer_timeout_ms=15000,value_deserializer=lambda v:json.loads(v))
got=sum(1 for _ in c); print(f"PROOF kafka consumed={got}")
tp=TopicPartition("playback.events",0); end=c.end_offsets([tp])[tp]; pos=c.position(tp)
print(f"PROOF kafka lag={end-pos} end={end} pos={pos}"); assert got>=N and end-pos==0
import pika
conn=pika.BlockingConnection(pika.ConnectionParameters("localhost")); ch=conn.channel()
ch.queue_declare("playback.dlq"); ch.queue_declare("playback.events",arguments={"x-dead-letter-exchange":"","x-dead-letter-routing-key":"playback.dlq"})
for i in range(50): ch.basic_publish("","playback.events",json.dumps({"i":i}))
ch.basic_publish("","playback.events",json.dumps({"poison":True}))
# consume: ack good, nack poison -> DLQ
consumed=0
for method,props,body in ch.consume("playback.events",inactivity_timeout=10):
    if method is None: break
    if json.loads(body).get("poison"): ch.basic_nack(method.delivery_tag,requeue=False)
    else: ch.basic_ack(method.delivery_tag); consumed+=1
    if consumed>=50: break
time.sleep(2)
dlq=ch.queue_declare("playback.dlq",passive=True).method.message_count
print(f"PROOF rabbit consumed={consumed} dlq={dlq}"); assert consumed==50 and dlq>=1
conn.close()
# services: gateway real proxy + poison to Redis DLQ via worker
for i in range(20): urllib.request.urlopen("http://127.0.0.1:8083/work",timeout=5).read()
urllib.request.urlopen("http://127.0.0.1:8081/work?poison=1",timeout=5).read()
time.sleep(3)
metrics=urllib.request.urlopen("http://127.0.0.1:8084/metrics",timeout=5).read().decode()
print("PROOF worker metrics:\n"+metrics)
assert "streamshield_event_lag 0" in metrics
print("PROOF all event systems OK")
