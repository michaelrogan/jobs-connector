# Job-Velocity MCP connector (Greenhouse/Lever/Ashby public APIs) — for hosting.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# No API key needed (public ATS job-board endpoints). Optional:
#   JOBS_USER_AGENT="your-app/1.0 (contact)"   JOBS_MAX_RPS="3"
# PORT is injected by the host; the server binds to it automatically.
CMD ["python", "server.py"]
