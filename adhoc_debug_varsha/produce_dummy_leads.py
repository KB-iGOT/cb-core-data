import argparse, json, random, time
from confluent_kafka import Producer

ap = argparse.ArgumentParser()
ap.add_argument("--topic", default="prod.campaign_lead_loadtest")
ap.add_argument("--count", type=int, default=5000)
args = ap.parse_args()

BROKERS = "10.175.5.154:9092,10.175.5.155:9092,10.175.5.208:9092"
names = ["bharath", "asha", "ravi", "meena", "priya", "kiran", "divya", "arjun"]
sources = ["non-logged-in", "logged-in"]

failed = [0]
def on_delivery(err, m):
    if err is not None:
        failed[0] += 1

p = Producer({
    "bootstrap.servers": BROKERS, "compression.type": "lz4",
    "linger.ms": 50, "batch.size": 1048576, "acks": 1,
    "queue.buffering.max.messages": 500000,
})

no_email = 0
start = time.time()
for i in range(args.count):
    name = random.choice(names)
    msg = {
        "campaignId": "Seva Bhav",
        "phone": f"{random.randint(6, 9)}{random.randint(100000000, 999999999)}",
        "consentVersion": 1,
        "name": name,
        "consent": True,
        "source": random.choice(sources),
        "ets": int(time.time() * 1000),          # 13-digit epoch millis
    }
    if random.random() < 0.7:                    # email is optional: ~30% have no email key
        msg["email"] = f"{name}{random.randint(1, 999999)}@gmail.com"
    else:
        no_email += 1
    payload = json.dumps(msg).encode("utf-8")
    while True:
        try:
            p.produce(args.topic, value=payload, callback=on_delivery)
            break
        except BufferError:
            p.poll(0.5)
    if i % 10000 == 0:
        p.poll(0)

p.flush()
print(f"Produced {args.count - failed[0]} to {args.topic}, failed: {failed[0]}, "
      f"without email: {no_email}, took {time.time() - start:.0f}s")
