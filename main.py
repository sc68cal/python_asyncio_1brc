import asyncio
import argparse
import os

import aiofiles

async def main():
    parser = argparse.ArgumentParser(description="1 Billion Row Challenge, Python implementation")

    parser.add_argument(
        "path",
        type=str,
        help="Path to measurements.txt"
    )

    args = parser.parse_args()
    queue = asyncio.Queue()

    tasks = []
    city_data = {}
    city_data_lock = asyncio.Lock()

    tasks.append(asyncio.create_task(producer(args.path, queue, tasks)))
    print("Chunk producer created")
    for i in range(0, os.cpu_count()):
        tasks.append(asyncio.create_task(parse_worker(queue, city_data, city_data_lock, i)))
        print("Parser worker created")

    print("All tasks created, calling gather")
    await asyncio.gather(*tasks, return_exceptions=True)
    print("Results:")
    for k,v in city_data.items():
        print(f"{k}: {v}")

async def producer(filepath, queue, tasks):
    start = 0
    file_size = os.stat(filepath).st_size
    chunk_size = file_size // os.cpu_count()
    # Read in binary mode since we're seeking by bytes
    async with aiofiles.open(filepath, 'rb') as f:
        while start + chunk_size < file_size:
            print("Producer: Reading chunk")
            data = await f.read(chunk_size)
            print("Producer: Chunk Read")
            last_newline = data.rfind(b'\n')
            start += last_newline + 1
            print(f"Seeking to {start}")
            await f.seek(start)
            put = data[:last_newline]
            queue.put_nowait(put)
            print("Producer: Chunk submitted to queue")
        # final chunk
        data = await f.read()
        queue.put_nowait(data)
        print("Producer: Submitted last chunk")

    print("Producer: Waiting for queue to be completed")
    await queue.join()
    print("Producer: Queue Completed")
    for task in tasks:
        task.cancel()


async def parse_worker(queue, city_data, lock, worker_number):
    while True:
        print(f"Worker {worker_number}: reading from queue")
        data_bytes = await queue.get()
        print(f"Worker {worker_number}: Chunk recieved")
        for line in data_bytes.decode().splitlines():
            city_name, temp = line.split(';')
            async with lock:
                temp = float(temp)
                if city_name in city_data:
                    old_avg = city_data[city_name]["avg"]
                    city_data[city_name]["count"] += 1
                    city_data[city_name]["avg"] = old_avg + ((temp - old_avg) / float(city_data[city_name]["count"]))
                else:
                    city_data[city_name] = {"avg": float(temp),"count": 1}
        print(f"Worker {worker_number}: Chunk completed")
        queue.task_done()


if __name__ == "__main__":
    asyncio.run(main())
