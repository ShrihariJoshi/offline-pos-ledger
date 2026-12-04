FROM python:3.12-slim

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . ./terminal_simulator

CMD ["python", "-m", "terminal_simulator.main", "--retry-rate", "0.1", "--late-rate", "0.05", "--shuffle-window", "4", "--dependents-first"]
