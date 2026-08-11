# from a fourth terminal, or add to starter.py
from temporalio.client import Client
from main_workflow import MainWorkflow
import asyncio

async def check():
    client = await Client.connect("localhost:7233")
    handle = client.get_workflow_handle("batch-orchestration-demo")
    active = await handle.query(MainWorkflow.get_active_batch_ids)
    print("Active batches:", active)

asyncio.run(check())