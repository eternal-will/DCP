# server.py

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
import json
from typing import Any
from uuid import uuid4
from pydantic import BaseModel
import asyncio

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware


BASE_DIR = Path(__file__).resolve().parent
JOBS_FILE = BASE_DIR / "jobs_state.json"

jobs: dict[str, dict[str, Any]] = {}


class JobRequest(BaseModel):
    job_command: str


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_jobs_from_disk() -> None:
    global jobs

    if not JOBS_FILE.exists():
        jobs = {}
        return

    try:
        with JOBS_FILE.open("r", encoding="utf-8") as file_handle:
            loaded_jobs = json.load(file_handle)
        jobs = loaded_jobs if isinstance(loaded_jobs, dict) else {}
    except (OSError, json.JSONDecodeError):
        jobs = {}


def save_jobs_to_disk() -> None:
    with JOBS_FILE.open("w", encoding="utf-8") as file_handle:
        json.dump(jobs, file_handle, indent=2, sort_keys=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    load_jobs_from_disk()
    yield
    save_jobs_to_disk()


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def append_event(job: dict[str, Any], message: str) -> None:
    job.setdefault("event_log", []).append(
        {
            "timestamp": utc_now_iso(),
            "message": message,
        }
    )


@app.post("/submit-job")
async def submit_job(job_data: JobRequest):
    job_command = job_data.job_command
    if not isinstance(job_command, str) or not job_command.strip():
        raise HTTPException(status_code=400, detail="job_command is required")

    job_id = str(uuid4())
    submitted_at = utc_now_iso()
    job_record = {
        "job_command": job_command,
        "job_status": "submitted",
        "submitted_at": submitted_at,
        "event_log": [],
    }
    append_event(job_record, f"Job submitted: {job_command}")

    jobs[job_id] = job_record
    save_jobs_to_disk()
    asyncio.create_task(fake_worker(job_id))

    return {
        "job_id": job_id,
        "job_command": job_command,
        "submitted_at": submitted_at,
    }


@app.get("/job-status/{job_id}")
async def get_job_status(job_id: str):
    job_record = jobs.get(job_id)
    if job_record is None:
        raise HTTPException(status_code=404, detail="Job not found")

    return {
        "job_id": job_id,
        "job_command": job_record.get("job_command"),
        "job_status": job_record.get("job_status"),
        "submitted_at": job_record.get("submitted_at"),
        "event_log": job_record.get("event_log", []),
    }


@app.get("/job-result/{job_id}")
async def get_job_result(job_id: str):
    job_record = jobs.get(job_id)
    if job_record is None:
        raise HTTPException(status_code=404, detail="Job not found")

    if job_record.get("job_status") != "completed":
        if job_record.get("job_status") == "failed":
            return {"job_id": job_id, "error": job_record.get("event_log", [])[-1]}
        else:
            raise HTTPException(status_code=400, detail="Job not completed yet")

    return {
        "job_id": job_id,
        "result": job_record.get("result"),
    }


async def fake_worker(job_id: str):
    job = jobs.get(job_id)
    if not job:
        return
    try:
        job["job_status"] = "running"
        append_event(job, "Job started")

        await asyncio.sleep(2)

        job["job_status"] = "completed"
        job["result"] = f"Executed: {job['job_command']}"
        append_event(job, "Job completed")

    except Exception as e:
        job["job_status"] = "failed"
        append_event(job, f"Job failed: {str(e)}")

    save_jobs_to_disk()
