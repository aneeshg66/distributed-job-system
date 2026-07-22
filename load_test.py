import requests
import time
import concurrent.futures

API = "http://localhost:8000"

print("Starting 5 workers...")
for _ in range(5):
    requests.post(f"{API}/workers/start")

print("Submitting 100 jobs (10 steps each)...")
def create_job(i):
    requests.post(f"{API}/jobs", json={"total_steps": 10})

start_time = time.time()
with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
    executor.map(create_job, range(100))

print("Waiting for jobs to complete...")
while True:
    stats = requests.get(f"{API}/stats").json()
    if stats.get("completed_jobs", 0) == 100:
        break
    time.sleep(1)
    
duration = time.time() - start_time
print(f"Processed 100 jobs (1000 total steps) in {duration:.2f} seconds.")
print(f"Throughput: {100 / duration:.2f} jobs/sec, {1000 / duration:.2f} steps/sec")
