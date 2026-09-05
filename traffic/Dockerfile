FROM python:3.10
WORKDIR /app
COPY send_traffic.py .
RUN pip install requests
CMD ["python", "send_traffic.py"]
