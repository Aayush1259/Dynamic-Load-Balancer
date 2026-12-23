FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY config.yaml start.sh ./
RUN useradd --create-home runner && chown -R runner /srv
USER runner
ENV LB_HOST=0.0.0.0
EXPOSE 8000
CMD ["sh", "start.sh"]
